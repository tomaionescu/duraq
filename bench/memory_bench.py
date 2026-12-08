"""B6: memory per live job and per remembered key.

Each case runs in a new Python process. Jobs are enqueued through the Engine on RealDisk in sync mode
none, committed every 256 jobs. tracemalloc measures the memory Python allocated, from just before the
first enqueue to the end; divided by the count it gives bytes per job or per key. Peak RSS is the
process's maximum resident size (getrusage), so it includes the interpreter and tracemalloc's own
bookkeeping. Cases: N ready jobs with a 16-byte key and a 100-byte or 1 KiB payload; and 65,536 keyed
jobs, each leased and acked, so that only the window of remembered keys is left.

    python bench/memory_bench.py [--runs 5] [--jobs 100000]
    python bench/memory_bench.py --table bench/results/b6-DATE.json
"""

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import tracemalloc

from common import machine, save

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from duraq.disk import RealDisk  # noqa: E402
from duraq.engine import Config, open_engine  # noqa: E402
from duraq.state import WINDOW  # noqa: E402


def one_case(case: str, count: int, payload: int) -> dict:
    """Run in a new process: returns traced bytes and peak RSS in bytes."""
    with tempfile.TemporaryDirectory() as root:
        disk = RealDisk(root, sync="none")
        engine = open_engine(disk, Config(max_jobs=count, max_bytes=10**12, max_leased=count))
        data = os.urandom(payload)
        tracemalloc.start()
        before = tracemalloc.get_traced_memory()[0]
        for i in range(count):
            engine.enqueue(data, b"key-%012d" % i, 1_000_000)
            if i % 256 == 255:
                engine.commit()
        engine.commit()
        if case == "keys":
            (_, taken), _ = engine.lease(count, 1000, 1_000_000)
            for job_id, attempt, _, _ in taken:
                engine.ack(job_id, attempt)
            engine.commit()
            engine.tick(1_000_000)  # rebuilds the lease heap, which still holds the acked leases
            assert not engine.state.jobs and len(engine.state.keys) == count
        traced = tracemalloc.get_traced_memory()[0] - before
        disk.close()
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    return {"traced": traced, "peak_rss": rss}


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} per row, each in a new process. Values: median run, and the range.", "",
             "| Case | Count | Payload | Traced bytes | Bytes per item | Range per item | Peak RSS MiB |",
             "|---|---|---|---|---|---|---|"]
    for c in result["configs"]:
        per = [r["traced"] / c["count"] for r in c["runs"]] if c["count"] else [0]
        i = per.index(statistics.median_low(per))
        lines.append(f"| {c['case']} | {c['count']:,} | {c['payload']:,} B | {c['runs'][i]['traced']:,} "
                     f"| {per[i]:,.0f} | {min(per):,.0f} to {max(per):,.0f} "
                     f"| {c['runs'][i]['peak_rss'] / 2**20:,.1f} |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--jobs", type=int, default=100_000)
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    parser.add_argument("--one", nargs=3, help=argparse.SUPPRESS)  # case, count, payload: run one case and print it
    args = parser.parse_args()
    if args.one:
        print(json.dumps(one_case(args.one[0], int(args.one[1]), int(args.one[2]))))
        return
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": args.runs, "configs": []}
    for case, count, payload in [("baseline (no jobs)", 0, 100), ("jobs", args.jobs, 100), ("jobs", args.jobs, 1024),
                                 ("keys", WINDOW, 100)]:
        runs = [json.loads(subprocess.run([sys.executable, __file__, "--one", case, str(count), str(payload)],
                                          capture_output=True, text=True, check=True).stdout)
                for _ in range(args.runs)]
        result["configs"].append({"case": case, "count": count, "payload": payload, "runs": runs})
        print(f"{case}, {count} x {payload} B: done", flush=True)
    print(f"wrote bench/results/{save('b6', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
