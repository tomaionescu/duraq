"""SIM2 + HC over 300 seeds (DESIGN.md 13, G14 with H1 to H9): two nodes, partitions, crashes of either node,
failover and promote. The long form: `python tests/sim2.py 0 10000`."""

from collections import Counter
from types import SimpleNamespace

import pytest

from checker import check
from duraq.engine import Config, open_engine
from duraq.replica import Follower
from duraq.state import DEAD
from sim2 import FAULTS, Node, Sim2, run2
from simdisk import SimDisk

SEEDS = 300


def test_sim2_seeds(request):
    """A failing seed is printed; `pytest --seed N tests/test_sim2.py` repeats it."""
    seed = request.config.getoption("--seed")
    seeds = range(SEEDS) if seed is None else [seed]
    totals = Counter()
    for case, seed in enumerate(seeds, 1):
        try:
            sim = run2(seed)
        except Exception as e:
            raise AssertionError(f"case {case}: seed {seed}: {e!r}") from e
        bad = check(sim.history, sim.cfg)
        assert not bad, f"case {case}: seed {seed}: " + "; ".join(bad[:5])
        assert all(job.state == DEAD for job in sim.engine.state.jobs.values()), f"case {case}: seed {seed}: not drained"
        totals.update(sim.counts)
    print(f"\nSIM2: {len(seeds)} seeds, {dict(totals)}")
    assert len(seeds) == 1 or all(totals[name] for name in FAULTS), f"a fault never happened: {dict(totals)}"


def test_the_g14_reply_check_sees_a_record_the_other_disk_lacks():
    """The first half of G14 in SIM2 must fail when the other node is one record short or holds another record."""
    sim = Sim2.__new__(Sim2)
    sim.counts, sim.covered = Counter(), ([], 0)
    leader, other = Node(0), Node(1)
    sim.nodes = [leader, other]
    leader.engine = SimpleNamespace(state=SimpleNamespace(paired=True))
    leader.log = [(1, b"a"), (1, b"b")]
    for log in ([(1, b"a")], [(1, b"a"), (1, b"c")]):
        other.log = log
        with pytest.raises(AssertionError, match="G14"):
            sim.released(leader, 2)
    other.log = [(1, b"a"), (1, b"b")]
    sim.released(leader, 2)


def test_the_end_check_sees_two_states_at_the_same_lsn():
    sim = Sim2.__new__(Sim2)
    sim.time, sim.limit = 0, 1
    a, b = Node(0), Node(1)
    sim.nodes, sim.leader = [a, b], a
    a.up = b.up = True
    b.role = "follower"
    a.engine = open_engine(SimDisk(), Config())
    b.follower = Follower(SimDisk(), Config(), lambda data: None)
    for engine, payload in ((a.engine, b"x"), (b.follower.engine, b"y")):
        engine.enqueue(payload, b"k", 0)
        engine.commit()
    with pytest.raises(AssertionError, match="canonical bytes"):
        sim.settle()
