"""B4: recovery time against log size, with and without a snapshot, and log bytes by record type.

A workload of N jobs runs through the Engine on RealDisk in sync mode none (writing is not measured):
rounds of 256 jobs, each enqueued with a 16-byte key and a 100-byte payload, leased, and acked; one in
ten is nacked first and one in twenty expires first, then each is leased again and acked. N / 10 more jobs
are enqueued at the end and stay ready. The same workload runs twice: with one segment that is never rolled
(recovery replays every record), and with 16 MiB segments, so that rolls and compactions happen as in use
(recovery loads the snapshot and replays the records after it). Then open_engine on that directory is timed:
recovery plus rebuilding the heaps. The directory needs no repair, so recovery writes nothing.
The files were just written, so they are read from the page cache.

    python bench/recovery_bench.py [--runs 5] [--jobs 10000 100000 1000000] [--dir DIR]
    python bench/recovery_bench.py --table bench/results/b4-DATE.json
"""

import argparse
import json
import os
import statistics
import sys
import tempfile
import time

from common import machine, save

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from duraq.disk import RealDisk  # noqa: E402
from duraq.engine import Config, open_engine  # noqa: E402
from duraq.wal import BATCH_HEADER, RECORD_HEADER, SEG_HEADER, decode_header, scan_segment  # noqa: E402

ROUND = 256
NAMES = {1: "ENQUEUE", 2: "LEASE", 3: "ACK", 4: "RETRY", 5: "DEAD", 6: "DROP"}


def write_log(root: str, jobs: int, segment_bytes: int) -> int:
    """Run the workload. Returns the number of records written."""
    disk = RealDisk(root, sync="none")
    cfg = Config(max_jobs=jobs, max_bytes=10**12, max_leased=ROUND, segment_bytes=segment_bytes)
    engine = open_engine(disk, cfg)
    payload, now, n = os.urandom(100), 1_000_000, 0
    for _ in range(jobs // ROUND):
        for _ in range(ROUND):
            engine.enqueue(payload, b"key-%012d" % n, now)
            n += 1
        engine.commit()
        (_, taken), _ = engine.lease(ROUND, 1000, now)
        engine.commit()
        for i, (job_id, attempt, _, _) in enumerate(taken):
            if i % 10 == 0:
                engine.nack(job_id, attempt, now)
            elif i % 20 != 1:  # those expire below
                engine.ack(job_id, attempt)
        engine.commit()
        now += 1001
        engine.tick(now)
        engine.commit()
        now += 2000  # past the backoff of a first attempt
        (_, taken), _ = engine.lease(ROUND, 1000, now)
        for job_id, attempt, _, _ in taken:
            engine.ack(job_id, attempt)
        engine.commit()
    for i in range(jobs // 10):
        engine.enqueue(payload, b"key-%012d" % n, now)
        n += 1
        if i % ROUND == ROUND - 1:
            engine.commit()
    engine.commit()
    disk.close()
    return engine.wal.last_lsn


def by_type(root: str) -> dict:
    """Bytes of each record type in the segment files (record header + payload), and of batch headers."""
    out = {"segment headers": 0, "batch headers": 0} | {name: 0 for name in NAMES.values()}
    for name in sorted(os.listdir(root)):
        if name.startswith("seg-"):
            with open(os.path.join(root, name), "rb") as f:
                data = f.read()
            records, end, _ = scan_segment(data, decode_header(data))
            out["segment headers"] += SEG_HEADER.size
            for _, rtype, payload in records:
                out[NAMES[rtype]] += RECORD_HEADER.size + len(payload)
            out["batch headers"] += end - SEG_HEADER.size - sum(RECORD_HEADER.size + len(p) for _, _, p in records)
    assert out["batch headers"] % BATCH_HEADER.size == 0
    return out


def files(root: str) -> dict:
    return {name: os.path.getsize(os.path.join(root, name)) for name in sorted(os.listdir(root))}


def measure(root: str, jobs: int, segment_bytes: int, runs: int) -> dict:
    records = write_log(root, jobs, segment_bytes)
    open_ns = []
    for _ in range(runs):
        disk = RealDisk(root)  # sync mode full; a directory that needs no repair is not written to
        began = time.perf_counter_ns()
        engine = open_engine(disk, Config(segment_bytes=segment_bytes))
        open_ns.append(time.perf_counter_ns() - began)
        disk.close()
        assert engine.wal.last_lsn == records and len(engine.state.jobs) == jobs // 10
    snaps = [name for name in os.listdir(root) if name.startswith("snap-")]
    snap_lsn = int(snaps[0][5:25]) if snaps else 0
    return {"jobs": jobs, "segment_bytes": segment_bytes, "records": records, "files": files(root),
            "snapshot_bytes": engine.wal.snap_bytes, "replayed": records - snap_lsn,
            "open_ns": open_ns, "by_type": by_type(root)}


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} per row. open_engine on RealDisk (sync mode full; nothing is written), "
             "warm page cache. Values from the median run.", "",
             "| Jobs | Records | Snapshot | Segment files | Log bytes | Snapshot bytes | Records replayed "
             "| Open s (median) | Range s | Records replayed per second of open |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for c in result["configs"]:
        secs = statistics.median_low(c["open_ns"]) / 1e9
        log = sum(size for name, size in c["files"].items() if name.startswith("seg-"))
        segs = sum(name.startswith("seg-") for name in c["files"])
        lines.append(f"| {c['jobs']:,} | {c['records']:,} | {'yes' if c['snapshot_bytes'] else 'no'} | {segs} "
                     f"| {log:,} | {c['snapshot_bytes']:,} | {c['replayed']:,} | {secs:.3f} "
                     f"| {min(c['open_ns']) / 1e9:.3f} to {max(c['open_ns']) / 1e9:.3f} | {c['replayed'] / secs:,.0f} |")
    full = [c for c in result["configs"] if not c["snapshot_bytes"]][-1]
    total = sum(full["by_type"].values())
    lines += ["", f"Log bytes by record type, {full['jobs']:,} jobs, one segment ({total:,} bytes):", "",
              "| Part | Bytes | Share |", "|---|---|---|"]
    lines += [f"| {k} | {v:,} | {100 * v / total:.1f}% |" for k, v in full["by_type"].items() if v]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--jobs", type=int, nargs="+", default=[10_000, 100_000, 1_000_000])
    parser.add_argument("--dir", default=None, help="directory on the drive to use (default: a temp dir)")
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": args.runs, "configs": []}
    for jobs in args.jobs:
        for segment_bytes in (2**62, Config.segment_bytes):
            with tempfile.TemporaryDirectory(dir=args.dir) as root:
                result["configs"].append(measure(root, jobs, segment_bytes, args.runs))
            print(f"{jobs} jobs, segment_bytes {segment_bytes}: done", flush=True)
    print(f"wrote bench/results/{save('b4', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
