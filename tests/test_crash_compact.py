"""CE over segment roll and compaction (G1, G2, G5, G6).

A queue workload with 120-byte segments rolls four times, compacts after two of the rolls, and once
in the middle of a segment, so that a snapshot falls on a record that is still in a segment. Crash after
every disk operation; every subset of the unsynced directory operations survives, not only prefixes.
For each crash state: every reply that was sent is in the recovered state; the snapshot plus the records
after it give the same canonical bytes as a full replay of the log to that LSN; a second recovery
changes nothing; the engine continues and a restart returns its state. Then crash inside the recovery
of that state after each of its own disk operations, and check the same.
"""

import time

from crashenum import enumerate_crashes
from duraq.engine import Config, open_engine
from duraq.recovery import compact, recover
from duraq.state import State
from duraq.wal import scan_segment, seg_name
from simdisk import SimDisk

CFG = Config(max_attempts=2, backoff_base_ms=100, segment_bytes=120)
OPS = [
    ("enqueue", b"a", b"ka", 1000), ("enqueue", b"b", b"", 1000), ("commit",),
    ("enqueue", b"a again", b"ka", 1001), ("lease", 2, 100, 1002), ("commit",),
    ("enqueue", b"c", b"kc", 1003), ("ack", 1, 1), ("nack", 2, 1, 1003), ("commit",),
    ("compact",),
    ("ack", 1, 1), ("lease", 2, 100, 1200), ("commit",),
    ("tick", 1400), ("commit",),
    ("dead_drop", 2), ("enqueue", b"c again", b"kc", 1500), ("lease", 1, 100, 1500), ("commit",),
    ("ack", 5, 2), ("enqueue", b"d", b"kd", 1600), ("enqueue", b"e", b"", 1601), ("commit",),
    ("lease", 2, 50, 1602), ("dead_list",), ("commit",),
    ("ack", 15, 1), ("nack", 16, 1, 1603), ("commit",),
]


def do(engine, op):
    """Run one op. Returns (reply, gate_lsn), or None for commit, tick and compact."""
    if op[0] == "commit":
        engine.commit()
    elif op[0] == "tick":
        engine.tick(op[1])
    elif op[0] == "compact":
        compact(engine.wal.disk, engine.state, engine.wal)
    else:
        return getattr(engine, op[0])(*op[1:])
    return None


def workload(disk):
    """Run OPS on a recovered engine. Yields (op index, reply) as soon as wal.durable_lsn reaches its gate."""
    engine = open_engine(disk, CFG)
    held = []
    for i, op in enumerate(OPS):
        out = do(engine, op)
        if out:
            held.append((out[1], i, out[0]))
        durable = engine.wal.durable_lsn
        yield from ((j, reply) for gate, j, reply in held if gate <= durable)
        held = [h for h in held if h[0] > durable]


def reference():
    """Without crashes and without roll: the last LSN after each op, the reply of each op, and the canonical
    bytes of a full replay of the log up to each committed LSN."""
    disk = SimDisk()
    engine = open_engine(disk, Config(max_attempts=2, backoff_base_ms=100))
    ends, replies, commits = [], [], [0]
    for op in OPS:
        out = do(engine, op)
        ends.append(engine.wal.last_lsn)
        replies.append(out and out[0])
        if op[0] == "commit":
            commits.append(engine.wal.durable_lsn)
    records, _, _ = scan_segment(disk.read(seg_name(1)), 1)  # the one segment holds every record
    full = {}
    for lsn in commits:
        state = State()
        for record in records[:lsn]:
            state.apply(*record)
        full[lsn] = state.encode(lsn)
    return ends, replies, full


ENDS, REPLIES, FULL = reference()


def files(disk):
    return {name: disk.read(name) for name in disk.names()}


def recovered(disk):
    state = State()
    return state, recover(disk, state.apply, state.decode).last_lsn


def check_state(disk, acked):
    state, lsn = recovered(disk)
    for i, reply in acked:
        assert reply == REPLIES[i], f"op {i} replied {reply}, not {REPLIES[i]}"
        assert lsn >= ENDS[i], f"G1/G2: op {i} {OPS[i][0]} was answered at LSN {ENDS[i]}, recovered only to {lsn}"
    assert state.encode(lsn) == FULL.get(lsn), f"G5: snapshot plus suffix at LSN {lsn} is not the full replay"
    before = files(disk)
    again, lsn_again = recovered(disk)
    assert (lsn_again, again.encode(lsn), files(disk)) == (lsn, state.encode(lsn), before), \
        "I3: a second recovery changed something"
    engine = open_engine(disk, CFG)
    for i in range(3):  # enough to roll a 120-byte segment
        engine.enqueue(b"more", b"", 5000 + i)
        engine.commit()
    restarted, lsn = recovered(SimDisk(files(disk)))
    assert restarted.encode(lsn) == engine.state.encode(engine.wal.last_lsn), \
        "I4: after continuing and restarting, the state differs"


def recovery_only(disk):
    recovered(disk)
    return []


def test_workload_rolls_and_compacts():
    """The workload reaches the cases the CE test is for."""
    disk = SimDisk()
    engine = open_engine(disk, CFG)
    layouts = []
    for op in OPS:
        do(engine, op)
        layouts.append(tuple(disk.names()))
    assert [n for n in layouts[-1]] == [seg_name(14), seg_name(19), "snap-00000000000000000013.snap"]
    seen = set().union(*layouts)
    assert {seg_name(b) for b in (1, 5, 10, 14, 19)} <= seen  # four rolls
    assert {f"snap-{lsn:020d}.snap" for lsn in (4, 7, 13)} <= seen  # three compactions, one mid-segment
    assert (seg_name(5), seg_name(10), "snap-00000000000000000007.snap") in layouts  # sealed segment behind a snapshot
    assert sorted(FULL) == [0, 2, 4, 7, 9, 11, 13, 16, 18, 20]


def test_ce_compaction_workload():
    counts = {"inside recovery": 0}

    def check(disk, acked):
        start = files(disk)
        check_state(disk, acked)
        counts["inside recovery"] += enumerate_crashes(
            recovery_only, lambda state, _: check_state(state, acked), start, subsets=True)

    began = time.perf_counter()
    counts["after workload ops"] = enumerate_crashes(workload, check, subsets=True)
    print(f"\nCE compaction workload: {sum(counts.values())} crash states checked {counts} "
          f"in {time.perf_counter() - began:.1f} s")
    # A smaller crash model must fail here. Update the numbers on purpose when the workload or model changes.
    assert counts == {"inside recovery": 2416, "after workload ops": 404}
