"""B1: does group commit work at the log level.

The Wal in process on RealDisk: 1 to 1,024 records per commit, payloads of 100 B and 1 KiB,
sync modes full, fsync and none. One commit is one batch, one append and one sync.

    python bench/wal_bench.py [--runs 5] [--commits 200] [--dir DIR]
    python bench/wal_bench.py --table bench/results/b1-DATE.json
"""

import argparse
import json
import os
import statistics
import sys
import tempfile
import time

from common import LABELS, machine, pct, save

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from duraq.disk import RealDisk  # noqa: E402
from duraq.recovery import recover  # noqa: E402

RECORDS = [2**i for i in range(11)]
PAYLOADS = [100, 1024]


def one_run(root: str, mode: str, records: int, payload: int, commits: int) -> dict:
    """Returns the latency of each commit call (ns) and the wall time of the whole loop (ns)."""
    disk = RealDisk(root, sync=mode)
    wal = recover(disk, lambda lsn, rtype, data: None)
    data = os.urandom(payload)
    latencies = []
    began = time.perf_counter_ns()
    for _ in range(commits):
        for _ in range(records):
            wal.append(1, data)
        t = time.perf_counter_ns()
        wal.commit()
        latencies.append(time.perf_counter_ns() - t)
    wall = time.perf_counter_ns() - began
    disk.close()
    return {"wall_ns": wall, "commit_ns": latencies}


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} of {result['commits']} commits each. One sync call per commit "
             "(mode none makes no call). Values from the median run by records/s.", "",
             "| Sync mode | Payload | Records per commit | Records/s | Records/s range | Commits/s "
             "| Commit p50 ms | p99 ms | max ms |",
             "|---|---|---|---|---|---|---|---|---|"]
    for c in result["configs"]:
        rates = [result["commits"] * c["records"] / (r["wall_ns"] / 1e9) for r in c["runs"]]
        i = rates.index(statistics.median_low(rates))
        lat = c["runs"][i]["commit_ns"]
        lines.append(f"| {LABELS[c['mode']]} | {c['payload']} B | {c['records']} | {rates[i]:,.0f} "
                     f"| {min(rates):,.0f} to {max(rates):,.0f} | {rates[i] / c['records']:,.0f} "
                     f"| {pct(lat, 0.5) / 1e6:.3f} | {pct(lat, 0.99) / 1e6:.3f} | {max(lat) / 1e6:.3f} |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--commits", type=int, default=200)
    parser.add_argument("--dir", default=None, help="directory on the drive to measure (default: a temp dir)")
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": args.runs, "commits": args.commits, "configs": []}
    for mode in ["full", "fsync", "none"]:
        for payload in PAYLOADS:
            for records in RECORDS:
                runs = []
                for _ in range(args.runs):
                    with tempfile.TemporaryDirectory(dir=args.dir) as root:
                        runs.append(one_run(root, mode, records, payload, args.commits))
                result["configs"].append({"mode": mode, "payload": payload, "records": records, "runs": runs})
                print(f"{LABELS[mode]} {payload} B x {records}: done", flush=True)
    print(f"wrote bench/results/{save('b1', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
