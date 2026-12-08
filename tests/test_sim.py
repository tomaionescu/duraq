"""SIM + HC over 200 seeds (G1, G2, G7 to G11), DET (G13), and the determinism rules of DESIGN.md 4.1."""

import ast
import os
import pathlib
import subprocess
import sys
from collections import Counter

from checker import check
from duraq.state import DEAD
from sim import history_hash, run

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
    print(f"\nSIM: {len(seeds)} seeds, {dict(totals)}")
    assert len(seeds) == 1 or all(totals.values()), f"a fault never happened in {len(seeds)} seeds: {dict(totals)}"


def test_same_seed_same_history_under_another_hash_seed():
    outputs = []
    for hash_seed in ("0", "987654"):
        env = dict(os.environ, PYTHONHASHSEED=hash_seed, PYTHONPATH=str(ROOT))
        result = subprocess.run([sys.executable, "tests/sim.py", "3", "11", "42"], cwd=ROOT, env=env,
                                capture_output=True, text=True, check=True)
        outputs.append(result.stdout)
    assert outputs[0] == outputs[1]
    # Pinned, so that DET also fails when every run changes the same way. Same on Python 3.10.4 and 3.15.2.
    assert [line.split()[0][:16] for line in outputs[0].splitlines()] == [
        "b390c31c30da88d3", "22033c6c231f1df1", "4083f342ef8ff08e"]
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
