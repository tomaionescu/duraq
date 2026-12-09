"""KILL, short: 20 SIGKILL cycles of the real server on the real disk, then HC (process crash only)."""

import os

from kill import Round


def test_kill_cycles(tmp_path):
    run = Round(str(tmp_path), seed=0)
    bad = run.run(20)
    print(f"\nKILL (process crash only): 20 cycles, {dict(run.counts)}")
    assert not bad, bad[:5]
    # The kills must hit a busy server: enqueues that ran but lost their reply to a kill, acks answered STALE after
    # their lease ended, jobs, and a compaction. The job count falls with load: 199 to 1,131 per round in runs of 50 rounds.
    assert run.counts["lost_replies"] and run.counts["stale_acks"] and run.counts["jobs"] > 50, dict(run.counts)
    assert any(name.startswith("snap-") for name in os.listdir(tmp_path)), "no compaction ran"
