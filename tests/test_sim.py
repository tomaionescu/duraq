"""SIM + HC over 200 seeds (G1, G2, G5, G7 to G12), the full queue (G12), DET (G13), and the determinism rules of
DESIGN.md 4.1."""

import ast
import os
import pathlib
import subprocess
import sys
from collections import Counter

from checker import check, lost_enqueues
from duraq.state import DEAD
from duraq.wal import SEG_HEADER, decode_batch, decode_header, encode_batch
from sim import history_hash, run
from simdisk import SimDisk

ROOT = pathlib.Path(__file__).resolve().parent.parent
SEEDS = 200


def test_sim_seeds(request):
    """A failing seed is printed; `pytest --seed N tests/test_sim.py::test_sim_seeds` repeats it."""
    seed = request.config.getoption("--seed")
    seeds = range(SEEDS) if seed is None else [seed]
    totals = Counter()
    for case, seed in enumerate(seeds, 1):
        try:
            sim = run(seed)
        except AssertionError as e:
            raise AssertionError(f"case {case}: seed {seed}: {e}") from e
        bad = check(sim.history, sim.cfg)
        assert not bad, f"case {case}: seed {seed}: " + "; ".join(bad[:5])
        assert all(job.state == DEAD for job in sim.engine.state.jobs.values()), f"case {case}: seed {seed}: not drained"
        totals.update(sim.counts)
        totals["jobs_with_lost_reply"] += lost_enqueues(sim.history)  # the enqueue ran, its reply was lost
    print(f"\nSIM: {len(seeds)} seeds, {dict(totals)}")
    assert len(seeds) == 1 or all(totals.values()), f"a fault never happened in {len(seeds)} seeds: {dict(totals)}"


def test_full_queue_drains():
    """G12, D15: with room for 2 jobs and 20 bytes, enqueues are refused in every seed. Acks, nacks and expiry
    are never refused, so every run still drains, with no rule broken."""
    totals = Counter()
    for case, seed in enumerate(range(100), 1):
        sim = run(seed, full=True)
        bad = check(sim.history, sim.cfg)
        assert not bad, f"case {case}: seed {seed}: " + "; ".join(bad[:5])
        assert all(job.state == DEAD for job in sim.engine.state.jobs.values()), f"case {case}: seed {seed}: not drained"
        assert sim.counts["busy"] > 0, f"case {case}: seed {seed}: the queue was never full"
        totals.update(sim.counts)
    print(f"\nSIM full queue: 100 seeds, {dict(totals)}")


def test_same_seed_same_history_under_another_hash_seed():
    outputs = []
    for hash_seed in ("0", "987654"):
        env = dict(os.environ, PYTHONHASHSEED=hash_seed, PYTHONPATH=str(ROOT))
        result = subprocess.run([sys.executable, "tests/sim.py", "3", "11", "42"], cwd=ROOT, env=env,
                                capture_output=True, text=True, check=True)
        outputs.append(result.stdout)
    assert outputs[0] == outputs[1]
    # Pinned, so that DET also fails when every run changes the same way. Same on Python 3.10.4, 3.14.8 and 3.15.2.
    # Changed on purpose in M3 (small segments, DESIGN.md 11.3), in M4 (SIM runs through the protocol, 11.4) and in the
    # M4 review (the server rotates its connections, crashes are aimed into compactions, 11.4).
    assert [line.split()[0][:16] for line in outputs[0].splitlines()] == [
        "82f7697fa063c533", "9020c145e9536ee4", "9d904ef11b99701a"]
    assert outputs[0].split()[0] == history_hash(run(3).history)


def test_core_reads_no_clock_and_uses_no_randomness_or_io():
    """An allowlist: a clock, randomness or I/O can come in only through an import or a builtin call."""
    allowed = ("struct", "zlib", "heapq", "collections", "dataclasses", "typing", "duraq")
    for name in ("state.py", "engine.py", "wal.py", "recovery.py"):
        for node in ast.walk(ast.parse((ROOT / "duraq" / name).read_text())):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            else:
                modules = []
            for module in modules:
                assert module.split(".")[0] in allowed, f"{name}: import {module}"
            assert not isinstance(node, (ast.Set, ast.SetComp)), f"{name}: a set literal"
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in ("set", "frozenset", "id", "hash", "open", "__import__", "eval", "exec"), \
                    f"{name}: {node.func.id}()"


def test_restart_check_sees_a_lost_committed_record(monkeypatch):
    """The first check at each SIM restart must see a recovery that ends one record before the last commit that
    returned. A disk outside the model drops the last record of the log once per run, at its first crash."""
    crash_random = SimDisk.crash_random

    def lossy(disk, rng):
        after = crash_random(disk, rng)
        files = {name: after.read(name) for name in after.names()}
        name = max(name for name in files if name.startswith("seg-"))
        data, lsn = files[name], decode_header(files[name])
        batches, off = [], SEG_HEADER.size
        while lsn is not None and (got := decode_batch(data, off, lsn)):
            batches.append((off, lsn, got[0]))
            lsn, off = lsn + len(got[0]), got[1]
        if batches and not dropped:
            start, first, records = batches[-1]
            files[name] = data[:start] + (encode_batch(first, records[:-1]) if len(records) > 1 else b"")
            dropped.append(name)
        return SimDisk(files)

    monkeypatch.setattr(SimDisk, "crash_random", lossy)
    for seed in range(20):
        dropped = []
        try:
            run(seed)
        except AssertionError as e:
            assert "recovered to LSN" in str(e), e
            return
    raise AssertionError("no seed lost a committed record")
