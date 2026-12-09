"""KILL2, short: 12 SIGKILL cycles of a leader and a follower on loopback, with failover by promote, then HC and a
comparison of the two directories (process crash only). The long form: `python tests/kill2.py 10 50`."""

import os
from types import SimpleNamespace

import pytest

from duraq.disk import RealDisk
from duraq.engine import open_engine
from kill import CFG
from kill2 import Round2


def test_kill2_cycles(tmp_path):
    run = Round2(str(tmp_path), seed=0)
    bad = run.run(12)
    print(f"\nKILL2 (process crash only): 12 cycles, {dict(run.counts)}")
    assert not bad, bad[:5]
    assert run.counts["failovers"] and run.counts["follower_kills"] and run.counts["jobs"] > 50, dict(run.counts)


def test_the_end_check_compares_the_two_states(tmp_path):
    """Both directories at the same LSN with other records must fail KILL2's end check, not only other LSNs."""
    run = Round2.__new__(Round2)
    run.dirs, run.counts = [str(tmp_path / "a"), str(tmp_path / "b")], {}
    run.proc = run.follower = SimpleNamespace(terminate=lambda: None, wait=lambda timeout=None: 0)
    for d, payload in zip(run.dirs, (b"x", b"y")):
        os.mkdir(d)
        disk = RealDisk(d, sync="none")
        engine = open_engine(disk, CFG)
        engine.enqueue(payload, b"k", 0)
        engine.commit()
        disk.close()
    with pytest.raises(AssertionError, match="other bytes"):
        run.stop()
