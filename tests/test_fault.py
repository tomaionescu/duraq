"""FAULT: make each sync of a workload fail. The process must stop, and nothing
after the failed sync may have been acknowledged."""

import pytest

from crashenum import boundaries, expected, make_batches, read_log, run
from duraq.recovery import recover
from simdisk import SimDisk


def test_fault_every_sync():
    batches = make_batches(seed=3, commits=5)
    expect = expected(batches)
    disk = SimDisk()
    for _ in run(disk, batches):
        pass
    for s in range(disk.syncs):
        case = s + 1
        disk = SimDisk()
        disk.fail_sync_at = s
        acked = []
        try:
            for record in run(disk, batches):
                acked.append(record)
        except OSError:
            pass
        else:
            raise AssertionError(f"case {case}: sync {s} failed but the workload went on")
        # Sync 0 creates the segment; sync s >= 1 commits batch s - 1.
        assert acked == expect[:boundaries(batches)[max(s - 1, 0)]], f"case {case}: wrong records acknowledged"
        for label, state in disk.crash_states():
            log = read_log(state)
            assert log[:len(acked)] == acked, f"case {case}: {label}: an acknowledged record is lost"
            assert log == expect[:len(log)], f"case {case}: {label}: the log is not a prefix"


def test_commit_refuses_after_a_failed_sync():
    """On Linux a failed page can stay readable. A second commit would then write the batch again
    and acknowledge it, so the Wal refuses to go on (DESIGN.md 2.1)."""
    disk = SimDisk()
    wal = recover(disk, lambda lsn, rtype, payload: None)
    disk.fail_sync_at = disk.syncs
    wal.append(1, b"a")
    with pytest.raises(OSError):
        wal.commit()
    with pytest.raises(OSError):
        wal.commit()
    assert wal.durable_lsn == 0
