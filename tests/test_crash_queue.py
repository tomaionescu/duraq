"""CE over a queue workload: crash after every disk operation, recover with State.apply, and check
the queue-level rule of DESIGN.md 9.2: every operation whose reply was sent is in the recovered state
(G1, G2), and the recovered canonical bytes are the state after one of the committed batches."""

import time

from crashenum import enumerate_crashes
from duraq.engine import Config, open_engine
from duraq.recovery import recover
from duraq.state import State
from simdisk import SimDisk

CFG = Config(max_attempts=2, backoff_base_ms=100)
OPS = [
    ("enqueue", b"a", b"ka", 1000), ("enqueue", b"b", b"", 1000), ("commit",),
    ("enqueue", b"a again", b"ka", 1001), ("lease", 2, 100, 1002), ("commit",),
    ("ack", 1, 1), ("nack", 2, 1, 1003), ("enqueue", b"c", b"kc", 1004), ("commit",),
    ("ack", 1, 1), ("lease", 2, 100, 1200), ("commit",),
    ("tick", 1400), ("commit",),
    ("dead_drop", 2), ("enqueue", b"c again", b"kc", 1500), ("lease", 1, 100, 1500), ("commit",),
    ("ack", 7, 2), ("dead_list",), ("commit",),
]


def do(engine, op):
    """Run one op. Returns (reply, gate_lsn), or None for commit and tick."""
    if op[0] == "commit":
        engine.commit()
    elif op[0] == "tick":
        engine.tick(op[1])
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
    """Without crashes: the last LSN after each op, the reply of each op, the state after each commit."""
    engine = open_engine(SimDisk(), CFG)
    ends, replies, states = [], [], {0: State().encode(0)}
    for op in OPS:
        out = do(engine, op)
        ends.append(engine.wal.last_lsn)
        replies.append(out and out[0])
        if op[0] == "commit":
            states[engine.wal.durable_lsn] = engine.state.encode(engine.wal.durable_lsn)
    return ends, replies, states


ENDS, REPLIES, STATES = reference()


def check(disk, acked):
    state = State()
    lsn = recover(disk, state.apply).last_lsn
    for i, reply in acked:
        assert reply == REPLIES[i], f"op {i} replied {reply}, not {REPLIES[i]}"
        assert lsn >= ENDS[i], f"G1/G2: op {i} {OPS[i][0]} was answered at LSN {ENDS[i]}, recovered only to {lsn}"
    assert state.encode(lsn) == STATES.get(lsn), f"the state recovered at LSN {lsn} is not a committed state"


def test_workload_covers_every_record_type_and_reply():
    assert [r for r in REPLIES if r] == [
        ("OK", 1), ("OK", 2), ("DUP", 1), ("OK", [(1, 1, 1102, b"a"), (2, 1, 1102, b"b")]),
        ("OK", None), ("OK", "retry"), ("OK", 7), ("GONE", None),
        ("OK", [(7, 1, 1300, b"c"), (2, 2, 1300, b"b")]),
        ("OK", None), ("DUP", 7), ("OK", [(7, 2, 1600, b"c")]), ("OK", None), ("OK", []),
    ]
    assert sorted(STATES) == [0, 2, 4, 7, 9, 11, 13, 14]


def test_ce_queue_workload():
    began = time.perf_counter()
    checked = enumerate_crashes(workload, check)
    print(f"\nCE queue workload: {checked} crash states checked in {time.perf_counter() - began:.1f} s")
    assert checked > 0
