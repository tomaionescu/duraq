"""Engine unit tests (DESIGN.md 7.3, 7.7) and PROP: random command sequences on a SimDisk."""

import struct

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from duraq.engine import MAX_KEY, MAX_PAYLOAD, NACK, TIMEOUT, Config, Engine, open_engine
from duraq.recovery import compact, recover
from duraq.state import DEAD, LEASED, R_DEAD, R_LEASE, R_RETRY, READY, State
from duraq.wal import seg_name
from simdisk import SimDisk


def engine(**cfg) -> Engine:
    return open_engine(SimDisk(), Config(**cfg))


def test_backoff():
    e = engine(backoff_base_ms=1000, backoff_cap_ms=5000)
    assert [e.backoff(k) for k in range(1, 6)] == [1000, 2000, 4000, 5000, 5000]


def test_reply_is_gated_on_its_records():
    e = engine()
    reply, gate = e.enqueue(b"a", b"k", 100)
    assert reply == ("OK", 1) and gate == 1 and e.wal.durable_lsn == 0
    assert e.commit() == 1
    assert e.enqueue(b"b", b"k", 101) == (("DUP", 1), 1)  # writes nothing, but waits for what it read
    assert e.wal.last_lsn == 1
    e.enqueue(b"c", b"", 102)
    assert e.ack(1, 1) == (("STALE", None), 2)  # an error reply waits for pending records too


def test_bad_request_and_busy_write_nothing():
    e = engine(max_jobs=2, max_bytes=10)
    assert e.enqueue(bytes(MAX_PAYLOAD + 1), b"", 1)[0] == ("BAD_REQUEST", None)
    assert e.enqueue(b"", bytes(MAX_KEY + 1), 1)[0] == ("BAD_REQUEST", None)
    assert e.enqueue(bytes(MAX_PAYLOAD), bytes(MAX_KEY), 1)[0] == ("BUSY", None)  # by bytes
    assert e.enqueue(b"12345", b"k", 1)[0] == ("OK", 1)
    assert e.enqueue(b"123", b"kk", 1)[0] == ("BUSY", None)  # 6 + 3 + 2 bytes: the key counts
    assert e.enqueue(b"1234", b"", 1)[0] == ("OK", 2)  # exactly max_bytes
    assert e.enqueue(b"", b"", 1)[0] == ("BUSY", None)  # by jobs
    assert e.wal.last_lsn == 2


def test_segment_bytes_must_exceed_the_segment_header():
    """A segment of header size or less would roll on every commit, onto the name of the active segment."""
    with pytest.raises(ValueError):
        engine(segment_bytes=24)
    e = engine(segment_bytes=25)
    e.enqueue(b"a", b"", 1)
    e.commit()
    e.commit()
    assert e.wal.segment == seg_name(2)


def test_lease_ack_nack_expiry_and_dead():
    e = engine(max_attempts=2, backoff_base_ms=100)
    e.enqueue(b"a", b"", 1000)
    assert e.state.jobs[1].time_ms == 1000  # ready from its enqueue time
    assert e.lease(5, 50, 999)[0] == ("OK", [])  # not ready yet
    assert e.lease(5, 50, 1000)[0] == ("OK", [(1, 1, 1050, b"a")])
    assert e.ack(1, 2)[0] == ("STALE", None)
    assert e.nack(1, 1, 1010)[0] == ("OK", "retry")
    assert e.nack(1, 1, 1010)[0] == ("STALE", None)
    assert e.state.jobs[1].time_ms == 1110  # nack time + backoff(1)
    assert e.lease(1, 50, 1109)[0] == ("OK", [])
    assert e.lease(1, 50, 1110)[0] == ("OK", [(1, 2, 1160, b"a")])
    assert e.tick(1159) == 1160
    assert e.state.jobs[1].state == LEASED
    assert e.tick(1160) is None
    assert e.state.jobs[1].state == DEAD  # attempt 2 of max 2 expired
    assert e.dead_list()[0] == ("OK", [(1, b"a")])
    assert e.ack(1, 2)[0] == ("STALE", None)
    assert e.dead_drop(1)[0] == ("OK", None)
    assert e.dead_drop(1)[0] == ("GONE", None)
    assert e.ack(1, 2)[0] == ("GONE", None)


def test_retry_and_dead_records_carry_the_reason():
    disk = SimDisk()
    e = open_engine(disk, Config(max_attempts=2))
    e.enqueue(b"a", b"", 0)
    e.lease(1, 10, 0)
    e.nack(1, 1, 5)  # RETRY, reason nack
    e.lease(1, 10, 2000)
    e.tick(3000)  # DEAD, reason timeout
    e.commit()
    log = []
    recover(disk, lambda lsn, rtype, payload: log.append((rtype, payload[-1])))
    assert log[2:] == [(R_RETRY, NACK), (R_LEASE, 0), (R_DEAD, TIMEOUT)]


def test_expiry_retries_after_backoff_and_late_ack_wins_before_expiry():
    e = engine(backoff_base_ms=100)
    e.enqueue(b"a", b"", 0)
    e.enqueue(b"b", b"", 0)
    e.lease(2, 10, 0)
    assert e.ack(1, 1)[0] == ("OK", None)  # its deadline passed, but no expiry was processed yet (D10)
    e.tick(30)
    assert (e.state.jobs[2].state, e.state.jobs[2].time_ms) == (READY, 130)
    assert e.nack(2, 1, 40)[0] == ("STALE", None)


def test_a_write_that_raises_strands_no_job():
    """lease and tick take a heap entry only after its record is written, so the job is not lost (G9)."""
    e = engine(max_attempts=2)
    e.enqueue(b"a", b"", 0)
    assert e.lease(1, 0, 0)[0] == ("BAD_REQUEST", None)
    with pytest.raises(struct.error):
        e.lease(1, 2**64, 0)  # the deadline does not fit in u64
    assert e.lease(1, 10, 0)[0] == ("OK", [(1, 1, 10, b"a")])
    append = e.wal.append

    def refuse(rtype, payload):
        raise ValueError("batch body over 4 MiB")
    e.wal.append = refuse
    with pytest.raises(ValueError):
        e.tick(10)
    e.wal.append = append
    e.tick(10)
    assert e.state.jobs[1].state == READY


def test_dup_after_the_job_is_done_and_nack_on_the_last_attempt():
    e = engine(max_attempts=1, max_jobs=1)
    e.enqueue(b"a", b"k", 0)
    e.lease(1, 10, 0)
    assert e.enqueue(b"a", b"k", 0)[0] == ("DUP", 1)  # DUP before BUSY when full (7.3)
    assert e.nack(1, 1, 5)[0] == ("OK", "dead")
    e.dead_drop(1)
    assert e.enqueue(b"a", b"k", 0)[0] == ("DUP", 1)  # the key of a dropped job is remembered
    assert e.enqueue(b"b", b"j", 0)[0] == ("OK", 5)
    e.lease(1, 10, 0)
    e.ack(5, 1)
    assert e.enqueue(b"b", b"j", 0)[0] == ("DUP", 5)  # and of an acked job


def test_dead_drop_of_a_live_job_is_stale():
    e = engine()
    e.enqueue(b"a", b"", 0)
    assert e.dead_drop(1)[0] == ("STALE", None)


def test_max_leased():
    e = engine(max_leased=2)
    for _ in range(3):
        e.enqueue(b"a", b"", 0)
    assert [j[0] for j in e.lease(5, 10, 0)[0][1]] == [1, 2]
    assert e.lease(5, 10, 0)[0] == ("OK", [])
    e.ack(1, 1)
    assert [j[0] for j in e.lease(5, 10, 0)[0][1]] == [3]
    assert e.stats()[0] == ("OK", {"jobs": 2, "leased": 2, "bytes": 2})


def test_lease_heap_is_rebuilt_when_mostly_stale():
    e = engine()
    for _ in range(3000):
        e.enqueue(b"", b"", 0)
    for job_id, attempt, _, _ in e.lease(3000, 10**9, 0)[0][1][:2500]:
        e.ack(job_id, attempt)
    assert len(e.leases) == 3000
    e.tick(1)
    assert len(e.leases) == 500


def test_recovery_rebuilds_ready_and_leases():
    disk = SimDisk()
    e = open_engine(disk, Config(backoff_base_ms=100))
    for _ in range(3):
        e.enqueue(b"x", b"", 0)
    e.lease(2, 50, 0)
    e.nack(1, 1, 10)
    e.commit()
    e = open_engine(disk, Config(backoff_base_ms=100))
    assert e.tick(49) == 50
    e.tick(50)  # job 2 expires
    assert [j[:2] for j in e.lease(5, 50, 150)[0][1]] == [(3, 1), (1, 2), (2, 2)]  # by ready_at: 0, 110, 150


def test_commit_rolls_and_compacts():
    """A commit that fills the segment rolls it (7.4). After the roll it compacts when the sealed segments hold
    max(segment_bytes, 2 * snapshot bytes) or more (7.5). Each enqueue below is a 68-byte batch."""
    disk = SimDisk()
    e = open_engine(disk, Config(segment_bytes=100))
    layouts = []
    for key in (b"", b"k", b"", b"", b"", b"", b"", b""):
        e.enqueue(bytes(30), key, 0)
        e.commit()
        layouts.append((disk.names(), e.wal.size, e.wal.sealed, e.wal.snap_bytes))
    snap2, snap8 = "snap-00000000000000000002.snap", "snap-00000000000000000008.snap"
    assert layouts == [
        ([seg_name(1)], 92, 0, 0),
        ([seg_name(3), snap2], 24, 0, 161),  # 160 bytes: roll, and compact, as there is no snapshot yet
        ([seg_name(3), snap2], 92, 0, 161),
        ([seg_name(3), seg_name(5), snap2], 24, 160, 161),  # roll; 160 sealed bytes < 2 * 161: no compaction
        ([seg_name(3), seg_name(5), snap2], 92, 160, 161),
        ([seg_name(3), seg_name(5), seg_name(7), snap2], 24, 320, 161),  # 320 < 322
        ([seg_name(3), seg_name(5), seg_name(7), snap2], 92, 320, 161),
        ([seg_name(9), snap8], 24, 0, len(disk.read(snap8))),  # 480 >= 322: compaction
    ]
    state = State()
    recover(disk, state.apply, state.decode)
    assert state.encode(8) == e.state.encode(8)


def test_a_segment_of_exactly_segment_bytes_rolls():
    disk = SimDisk()
    e = open_engine(disk, Config(segment_bytes=92))
    e.enqueue(bytes(30), b"", 0)
    e.commit()  # 24 + 68 = 92 bytes
    assert disk.names() == [seg_name(2), "snap-00000000000000000001.snap"]


def test_a_failed_roll_stops_every_later_commit():
    """The new segment may exist on disk, and records written to the old one after it would leave a gap."""
    disk = SimDisk()
    e = open_engine(disk, Config(segment_bytes=50))
    e.enqueue(b"a" * 30, b"", 0)
    disk.fail_sync_at = disk.syncs + 1  # the commit's sync passes, the roll's sync fails
    with pytest.raises(OSError):
        e.commit()
    assert e.wal.durable_lsn == 1
    e.enqueue(b"b", b"", 0)
    with pytest.raises(OSError):
        e.commit()


def test_compact_refuses_pending_records():
    e = engine()
    e.enqueue(b"a", b"", 0)
    with pytest.raises(ValueError):
        compact(e.wal.disk, e.state, e.wal)


class EngineMachine(RuleBasedStateMachine):
    """PROP: after every command the limits of 7.7 hold, and recovering the files and then applying the records
    not yet committed gives the live canonical bytes, as does a full replay of every record. Only the commit rule
    commits, so a restart can lose records."""

    SEGMENT = Config.segment_bytes  # never reached here: one segment, no snapshot

    def __init__(self) -> None:
        super().__init__()
        self.cfg = Config(max_attempts=3, backoff_base_ms=10, backoff_cap_ms=40, max_jobs=6, max_bytes=60,
                          max_leased=3, segment_bytes=self.SEGMENT)
        self.disk = SimDisk()
        self.engine = open_engine(self.disk, self.cfg)
        self.now = 1000
        self.seen = [(1, 1)]  # (job_id, attempt) pairs to ack or nack
        self.log = []  # every committed record, (lsn, rtype, payload), for the full replay

    @rule(payload=st.binary(max_size=20), key=st.sampled_from([b"", b"a", b"b", b"c"]))
    def enqueue(self, payload, key):
        before, lsn = self.engine.state.encode(0), self.engine.wal.last_lsn
        (status, _), gate = self.engine.enqueue(payload, key, self.now)
        if status in ("BUSY", "DUP"):
            assert self.engine.state.encode(0) == before and self.engine.wal.last_lsn == lsn, f"{status} changed state"
        assert gate == self.engine.wal.last_lsn

    @rule(n=st.integers(1, 4), lease_ms=st.integers(1, 100))
    def lease(self, n, lease_ms):
        for job_id, attempt, _, _ in self.engine.lease(n, lease_ms, self.now)[0][1]:
            self.seen.append((job_id, attempt))

    @rule(i=st.integers(0, 50), delta=st.integers(-1, 1), nack=st.booleans())
    def finish(self, i, delta, nack):
        job_id, attempt = self.seen[i % len(self.seen)]
        if nack:
            self.engine.nack(job_id, attempt + delta, self.now)
        else:
            self.engine.ack(job_id, attempt + delta)

    @rule(ms=st.integers(0, 120))
    def tick(self, ms):
        self.now += ms
        self.engine.tick(self.now)

    @rule(job_id=st.integers(1, 30))
    def dead_drop(self, job_id):
        self.engine.dead_drop(job_id)

    @rule()
    def commit(self):
        wal = self.engine.wal
        self.log += [(lsn, *record) for lsn, record in enumerate(wal.pending, wal.durable_lsn + 1)]
        self.engine.commit()

    @rule()
    def restart(self):
        """Lose the records not committed, and rebuild the engine from the log."""
        self.engine = open_engine(self.disk, self.cfg)

    @invariant()
    def replay_matches_and_limits_hold(self):
        state, cfg, wal = self.engine.state, self.cfg, self.engine.wal
        replay, full = State(), State()
        recover(SimDisk({name: self.disk.read(name) for name in self.disk.names()}), replay.apply, replay.decode)
        for record in self.log:
            full.apply(*record)
        for lsn, (rtype, payload) in enumerate(wal.pending, wal.durable_lsn + 1):
            replay.apply(lsn, rtype, payload)
            full.apply(lsn, rtype, payload)
        assert replay.encode(wal.last_lsn) == state.encode(wal.last_lsn), "replay bytes differ from live bytes"
        assert replay.keys == state.keys, "replay keys differ from live keys"
        assert full.encode(wal.last_lsn) == state.encode(wal.last_lsn), "full replay bytes differ from live bytes"
        assert full.keys == state.keys, "full replay keys differ from live keys"
        sizes = {name: len(self.disk.read(name)) for name in self.disk.names()}
        logged = sum(size for name, size in sizes.items() if name.startswith("seg-"))
        assert logged == wal.sealed + wal.size and sum(sizes.values()) == logged + wal.snap_bytes
        # Compaction bounds the log: under max(segment_bytes, 2 * snapshot) in sealed segments, plus the active one.
        assert logged < max(cfg.segment_bytes, 2 * wal.snap_bytes) + cfg.segment_bytes, "the log is not bounded"
        assert len(state.jobs) <= cfg.max_jobs and state.bytes <= cfg.max_bytes and state.leased <= cfg.max_leased
        assert state.bytes == sum(len(j.payload) + len(j.key) for j in state.jobs.values())
        assert state.leased == sum(j.state == LEASED for j in state.jobs.values())


TestEngineMachine = EngineMachine.TestCase
TestEngineMachine.settings = settings(max_examples=300, stateful_step_count=40, deadline=None)


class CompactingMachine(EngineMachine):
    """The same with 60-byte segments, so that commits roll and compact often."""
    SEGMENT = 60


TestCompactingMachine = CompactingMachine.TestCase
TestCompactingMachine.settings = settings(max_examples=300, stateful_step_count=40, deadline=None)
