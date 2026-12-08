"""B0: what does a sync cost here.

Appends a block of 4 KiB, 64 KiB or 1 MiB to a file, then times only the sync call.
Plain fsync against F_FULLFSYNC (macOS only). Also tries F_FULLFSYNC on a directory.

    python bench/sync_bench.py [--runs 5] [--samples 1000] [--dir DIR]
    python bench/sync_bench.py --table bench/results/b0-DATE.json
"""

import argparse
import fcntl
import json
import os
import statistics
import tempfile
import time

from common import LABELS, machine, pct, save

SIZES = [4096, 65536, 1 << 20]
MAX_FILE = 64 << 20


def sync_fd(fd: int, mode: str) -> None:
    if mode == "full":
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
    else:
        os.fsync(fd)


def one_run(path: str, mode: str, size: int, samples: int) -> list[int]:
    block = os.urandom(size)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND, 0o644)
    times = []
    try:
        for _ in range(samples):
            if os.fstat(fd).st_size >= MAX_FILE:
                os.ftruncate(fd, 0)
                sync_fd(fd, mode)
            os.write(fd, block)
            began = time.perf_counter_ns()
            sync_fd(fd, mode)
            times.append(time.perf_counter_ns() - began)
    finally:
        os.close(fd)
    return times


def directory_full_fsync(root: str) -> str:
    if not hasattr(fcntl, "F_FULLFSYNC"):
        return "F_FULLFSYNC does not exist on this platform"
    fd = os.open(root, os.O_RDONLY)
    try:
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        return "ok"
    except OSError as e:
        return f"error: {e}"
    finally:
        os.close(fd)


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} of {result['samples']} samples each. "
             f"F_FULLFSYNC on a directory descriptor: {result['directory_full_fsync']}.", "",
             "| Sync call | Write size | p50 µs | p99 µs | max µs | p50 range over runs µs |",
             "|---|---|---|---|---|---|"]
    for c in result["configs"]:
        p50s = [pct(run, 0.5) for run in c["runs"]]
        run = c["runs"][p50s.index(statistics.median_low(p50s))]
        call = "F_FULLFSYNC" if c["mode"] == "full" else LABELS["fsync"]
        lines.append(f"| {call} | {c['size'] // 1024} KiB | {pct(run, 0.5) / 1000:.0f} | {pct(run, 0.99) / 1000:.0f} "
                     f"| {max(run) / 1000:.0f} | {min(p50s) / 1000:.0f} to {max(p50s) / 1000:.0f} |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--dir", default=None, help="directory on the drive to measure (default: a temp dir)")
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    modes = ["fsync", "full"] if hasattr(fcntl, "F_FULLFSYNC") else ["fsync"]
    result = {"meta": machine(), "runs": args.runs, "samples": args.samples, "configs": []}
    with tempfile.TemporaryDirectory(dir=args.dir) as root:
        result["directory_full_fsync"] = directory_full_fsync(root)
        for mode in modes:
            for size in SIZES:
                runs = [one_run(os.path.join(root, "f"), mode, size, args.samples) for _ in range(args.runs)]
                result["configs"].append({"mode": mode, "size": size, "runs": runs})
                print(f"{LABELS[mode]} {size} B: p50 {statistics.median(runs[0]) / 1000:.0f} µs", flush=True)
    print(f"wrote bench/results/{save('b0', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
