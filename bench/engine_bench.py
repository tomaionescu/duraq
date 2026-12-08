"""B2: the CPU ceiling of the engine.

Enqueue -> lease -> ack in process on RealDisk with sync mode none (page cache only).
One cycle: k enqueues, commit, one lease of k jobs, commit, k acks, commit.
Then one more run of each k under cProfile, for the top functions.

    python bench/engine_bench.py [--runs 5] [--jobs 200000] [--dir DIR]
    python bench/engine_bench.py --table bench/results/b2-DATE.json
"""

import argparse
import cProfile
import io
import json
import os
import pstats
import statistics
import sys
import tempfile
import time

from common import machine, save

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from duraq.disk import RealDisk  # noqa: E402
from duraq.engine import Config, open_engine  # noqa: E402

BATCHES = [1, 16, 256]
PAYLOAD = 100


def one_run(root: str, k: int, jobs: int) -> int:
    """Returns the wall time in ns of moving `jobs` jobs through enqueue, lease and ack, k per commit."""
    disk = RealDisk(root, sync="none")
    engine = open_engine(disk, Config(max_jobs=jobs + k))
    data = os.urandom(PAYLOAD)
    now = 1_000_000
    began = time.perf_counter_ns()
    for _ in range(jobs // k):
        for _ in range(k):
            engine.enqueue(data, b"", now)
        engine.commit()
        (_, taken), _ = engine.lease(k, 30_000, now)
        engine.commit()
        for job_id, attempt, _, _ in taken:
            engine.ack(job_id, attempt)
        engine.commit()
        now += 1
    wall = time.perf_counter_ns() - began
    assert not engine.state.jobs
    disk.close()
    return wall


def profile(k: int, jobs: int) -> str:
    with tempfile.TemporaryDirectory() as root:
        prof = cProfile.Profile()
        prof.runcall(one_run, root, k, jobs)
    out = io.StringIO()
    pstats.Stats(prof, stream=out).strip_dirs().sort_stats("tottime").print_stats(12)
    return out.getvalue()


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} of {result['jobs']} jobs each, payload {PAYLOAD} B, sync mode none "
             "(page cache only). One job is 3 records (ENQUEUE, LEASE, ACK). Values from the median run.", "",
             "| Jobs per commit | Jobs/s | Jobs/s range | Engine calls/s | Records/s | Commits/s |",
             "|---|---|---|---|---|---|"]
    for c in result["configs"]:
        k = c["k"]
        rates = [result["jobs"] // k * k / (ns / 1e9) for ns in c["wall_ns"]]
        rate = statistics.median_low(rates)
        calls = rate * (2 * k + 1) / k  # k enqueues, one lease, k acks per cycle
        lines.append(f"| {k} | {rate:,.0f} | {min(rates):,.0f} to {max(rates):,.0f} | {calls:,.0f} "
                     f"| {3 * rate:,.0f} | {3 * rate / k:,.0f} |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--jobs", type=int, default=200_000)
    parser.add_argument("--dir", default=None, help="directory on the drive to use (default: a temp dir)")
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": args.runs, "jobs": args.jobs, "configs": []}
    for k in BATCHES:
        walls = []
        for _ in range(args.runs):
            with tempfile.TemporaryDirectory(dir=args.dir) as root:
                walls.append(one_run(root, k, args.jobs))
        result["configs"].append({"k": k, "wall_ns": walls, "profile": profile(k, args.jobs)})
        print(f"{k} jobs per commit: done", flush=True)
    print(f"wrote bench/results/{save('b2', result).name}")
    print(table(result))
    for c in result["configs"]:
        print(f"\ncProfile, {c['k']} jobs per commit:\n{c['profile']}")


if __name__ == "__main__":
    main()
