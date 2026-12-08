"""CE: crash the log after every disk operation, and recovery after every one of its own, and check I1 to I5."""

import random
import time

from hypothesis import given, settings
from hypothesis import strategies as st

from crashenum import boundaries, enumerate_crashes, expected, make_batches, read_log, run
from duraq.recovery import recover
from simdisk import Crash, SimDisk


def files(disk):
    return {name: disk.read(name) for name in disk.names()}


def check_state(disk, acked, batches):
    """I1 to I5 on one post-crash disk. I5 holds if read_log raises no Corruption."""
    expect = expected(batches)
    log = read_log(disk)
    assert log[:len(acked)] == acked, "I1: a record whose commit returned is missing or changed"
    assert log == expect[:len(log)], "I2: the log is not a prefix of the records appended"
    assert len(log) in boundaries(batches), "I2: the log is not cut at a batch boundary"
    before = files(disk)
    assert read_log(disk) == log and files(disk) == before, "I3: a second recovery changed something"
    for _ in run(disk, batches):
        pass
    assert read_log(disk) == expect, "I4: after continuing and restarting, the log is not complete"


def recovery_only(disk):
    recover(disk, lambda lsn, rtype, payload: None)
    return []


def make_check(batches, counts):
    """check_state, plus one level of crashes inside the recovery of that state."""
    def check(disk, acked):
        start = files(disk)
        check_state(disk, acked, batches)
        counts["inside recovery"] += enumerate_crashes(
            recovery_only, lambda state, _: check_state(state, acked, batches), start)
    return check


def test_ce_standard_workload():
    batches = make_batches(seed=1)
    counts = {"inside recovery": 0}
    began = time.perf_counter()
    counts["after workload ops"] = enumerate_crashes(lambda disk: run(disk, batches), make_check(batches, counts))
    seconds = time.perf_counter() - began
    total = counts["after workload ops"] + counts["inside recovery"]
    print(f"\nCE standard workload: {total} crash states checked {counts} in {seconds:.1f} s")
    # A smaller crash model must fail here. Update the numbers on purpose when the workload or model changes.
    assert counts == {"inside recovery": 2431, "after workload ops": 580}


@settings(max_examples=25, deadline=None)
@given(st.lists(st.lists(st.tuples(st.integers(1, 255), st.binary(max_size=1100)), min_size=1, max_size=3),
                min_size=1, max_size=3))
def test_ce_small_workloads(batches):
    enumerate_crashes(lambda disk: run(disk, batches), make_check(batches, {"inside recovery": 0}))


def test_random_crashes():
    """crash_random: a random subset of directory operations and a random variant per file."""
    batches = make_batches(seed=4, commits=5)
    disk = SimDisk()
    for _ in run(disk, batches):
        pass
    ops = disk.ops
    for seed in range(300):
        rng = random.Random(seed)
        disk = SimDisk()
        disk.crash_at = rng.randint(0, ops)
        acked = []
        try:
            for record in run(disk, batches):
                acked.append(record)
        except Crash:
            pass
        check_state(disk.crash_random(rng), acked, batches)
