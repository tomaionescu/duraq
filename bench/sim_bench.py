"""B8, simulator part: simulated events per second with the real engine, and the cost of the checker.

Runs tests/sim.py on seeds 0 to 199, as the SIM test does, then checks each history (an assert fails on a broken rule).

    python bench/sim_bench.py [--runs 5] [--seeds 200]
    python bench/sim_bench.py --table bench/results/b8-DATE.json
"""

import argparse
import json
import os
import statistics
import sys
import time

from common import machine, save

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path[:0] = [ROOT, os.path.join(ROOT, "tests")]
from checker import check  # noqa: E402
from sim import run  # noqa: E402


def one_run(seeds: int) -> dict:
    sim_ns, check_ns, counts = [], [], []
    for seed in range(seeds):
        t = time.perf_counter_ns()
        sim = run(seed)
        sim_ns.append(time.perf_counter_ns() - t)
        t = time.perf_counter_ns()
        assert not check(sim.history, sim.cfg)
        check_ns.append(time.perf_counter_ns() - t)
        counts.append(sim.counts)
    return {"sim_ns": sim_ns, "check_ns": check_ns, "counts": counts}


def table(result: dict) -> str:
    runs = result["runs"]
    counts = runs[0]["counts"]  # the same in every run: the simulation is deterministic
    totals = {key: sum(c[key] for c in counts) for key in counts[0]}
    rates = [totals["events"] / (sum(r["sim_ns"]) / 1e9) for r in runs]
    i = rates.index(statistics.median_low(rates))
    sim_s, check_s = sum(runs[i]["sim_ns"]) / 1e9, sum(runs[i]["check_ns"]) / 1e9
    per_seed = sorted(c["events"] for c in counts)
    return "\n".join([
        f"Runs: {len(runs)} of seeds 0 to {len(counts) - 1}. Values from the median run by events/s.", "",
        "| Seeds | Events | Server crashes | With unsynced records | Jobs | Client ops | Simulated time s | Events/s | Events/s range "
        "| Simulation s | Checker s |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
        f"| {len(counts)} | {totals['events']:,} | {totals['crashes']:,} | {totals['crashes_unsynced']:,} | {totals['jobs']:,} | {totals['ops']:,} "
        f"| {totals['sim_ms'] / 1000:,.0f} | {rates[i]:,.0f} | {min(rates):,.0f} to {max(rates):,.0f} "
        f"| {sim_s:.2f} | {check_s:.2f} |", "",
        f"Events per seed: min {per_seed[0]:,}, median {per_seed[len(per_seed) // 2]:,}, max {per_seed[-1]:,}."])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seeds", type=int, default=200)
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": [one_run(args.seeds) for _ in range(args.runs)]}
    print(f"wrote bench/results/{save('b8', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
