"""B5: the snapshot pause. The loop is blocked while compact runs (DESIGN.md 7.5, D13).

The state holds N ready jobs with a 16-byte key each, built in memory. Two times are taken on RealDisk.
Compact alone, repeated at one LSN: encode the state, write it to a .tmp file, sync it, rename it over the
last snapshot, sync the directory, unlink what is left (after the first run, nothing), sync the directory
again. Then, as in use, the
commit that rolls and compacts: other jobs are enqueued, leased and acked (the live jobs do not change) until
the sealed segments reach max(segment_bytes, 2 * snapshot bytes); the timed commit writes its batch, syncs,
rolls, writes the snapshot and unlinks the old snapshot and every sealed segment. Sync mode full is
F_FULLFSYNC on macOS. The time of encode alone is reported too.
Cases: 1,000 to 100,000 jobs (max_jobs) of 100 bytes, and 1,023 jobs of 64 KiB, near max_bytes (64 MiB).

    python bench/snapshot_bench.py [--runs 5] [--dir DIR]
    python bench/snapshot_bench.py --table bench/results/b5-DATE.json
"""

import argparse
import json
import os
import statistics
import sys
import tempfile
import time

from common import LABELS, machine, save

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from duraq.disk import RealDisk  # noqa: E402
from duraq.engine import Config, open_engine  # noqa: E402
from duraq.recovery import compact  # noqa: E402
from duraq.wal import BATCH_HEADER  # noqa: E402

CASES = [(1_000, 100), (10_000, 100), (100_000, 100), (1_023, 64 * 1024)]  # (jobs, payload bytes)


def churn(engine, size: int) -> int:
    """Enqueue, lease and ack jobs that are ready before the live ones, so the live jobs stay as they are, until
    the next commit rolls and compacts. Returns the sealed bytes that commit unlinks."""
    wal, cfg, payload = engine.wal, engine.cfg, bytes(size)
    while True:
        for _ in range(max(1, 2**20 // size)):  # about 1 MiB per batch
            engine.enqueue(payload, b"", 0)
            (_, taken), _ = engine.lease(1, 1, 0)
            engine.ack(taken[0][0], taken[0][1])
            after = wal.size + BATCH_HEADER.size + wal.pending_bytes  # the active segment after the next commit
            if after >= cfg.segment_bytes and wal.sealed + after >= max(cfg.segment_bytes, 2 * wal.snap_bytes):
                return wal.sealed + after
        engine.commit()


def measure(root: str, jobs: int, size: int, mode: str, runs: int) -> dict:
    disk = RealDisk(root, sync="none")
    engine = open_engine(disk, Config(max_jobs=jobs + 1, max_bytes=jobs * (size + 16) + size))  # room for churn
    payload, per = os.urandom(size), max(1, 2**20 // size)  # about 1 MiB per batch; a batch body is at most 4 MiB
    for i in range(jobs):
        engine.enqueue(payload, b"key-%012d" % i, 1_000_000)
        if i % per == per - 1:
            engine.commit()
    engine.commit()
    disk.mode = mode
    encode_ns, compact_ns = [], []
    for _ in range(runs):
        began = time.perf_counter_ns()
        data = engine.state.encode(engine.wal.durable_lsn)
        encode_ns.append(time.perf_counter_ns() - began)
        began = time.perf_counter_ns()
        compact(disk, engine.state, engine.wal)  # the same LSN each run: the rename replaces the last snapshot
        compact_ns.append(time.perf_counter_ns() - began)
    commit_ns, unlinked = [], []
    for _ in range(runs):
        disk.mode = "none"
        unlinked.append(churn(engine, size))
        disk.mode = mode
        began = time.perf_counter_ns()
        engine.commit()
        commit_ns.append(time.perf_counter_ns() - began)
        assert engine.wal.sealed == 0 and engine.wal.snap_bytes == len(data), "the commit did not compact"
    disk.close()
    return {"jobs": jobs, "payload": size, "mode": mode, "snapshot_bytes": len(data), "encode_ns": encode_ns,
            "compact_ns": compact_ns, "commit_ns": commit_ns, "unlinked_bytes": unlinked}


def table(result: dict) -> str:
    lines = [f"Runs: {result['runs']} per row. Values: median run, and the range over the runs.", "",
             "| Sync mode | Live jobs | Payload | Snapshot bytes | Commit, roll and compact ms | Range ms "
             "| Sealed bytes unlinked | Compact alone ms | Range ms | Encode ms |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for c in result["configs"]:
        pause = [ns / 1e6 for ns in c["compact_ns"]]
        stall = [ns / 1e6 for ns in c["commit_ns"]]
        lines.append(f"| {LABELS[c['mode']]} | {c['jobs']:,} | {c['payload']:,} B | {c['snapshot_bytes']:,} "
                     f"| {statistics.median_low(stall):.1f} | {min(stall):.1f} to {max(stall):.1f} "
                     f"| {statistics.median_low(c['unlinked_bytes']):,} "
                     f"| {statistics.median_low(pause):.1f} | {min(pause):.1f} to {max(pause):.1f} "
                     f"| {statistics.median_low(c['encode_ns']) / 1e6:.1f} |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--dir", default=None, help="directory on the drive to use (default: a temp dir)")
    parser.add_argument("--table", help="print the table of an existing result file and exit")
    args = parser.parse_args()
    if args.table:
        print(table(json.loads(open(args.table).read())))
        return
    result = {"meta": machine(), "runs": args.runs, "configs": []}
    for mode in ("full", "none"):
        for jobs, size in CASES:
            with tempfile.TemporaryDirectory(dir=args.dir) as root:
                result["configs"].append(measure(root, jobs, size, mode, args.runs))
            print(f"{LABELS[mode]}, {jobs} jobs of {size} B: done", flush=True)
    print(f"wrote bench/results/{save('b5', result).name}")
    print(table(result))


if __name__ == "__main__":
    main()
