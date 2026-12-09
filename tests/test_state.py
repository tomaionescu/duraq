"""State.apply: each record type, each requirement of DESIGN.md 5.4, the key window, the canonical bytes.
State.decode: round trip, and every damaged snapshot is refused."""

import struct
import zlib

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import duraq.state
from duraq.state import (DEAD, DEAD_RECORD, DONE_ENTRY, ENQUEUE, JOB_ID, JOB_ENTRY, LEASE, LEASED, READY, RETRY, R_ACK,
                         R_DEAD, R_DROP, R_ENQUEUE, R_LEASE, R_RETRY, SNAP_HEADER, Job, State)
from duraq.wal import Corruption


def enq(key=b"", body=b"job", now=100):
    return (R_ENQUEUE, ENQUEUE.pack(now, len(key)) + key + body)


def lease(job_id=1, attempt=1, deadline=500):
    return (R_LEASE, LEASE.pack(job_id, attempt, deadline))


def retry(job_id=1, ready_at=900):
    return (R_RETRY, RETRY.pack(job_id, ready_at, 0))


ACK = (R_ACK, JOB_ID.pack(1))
BURY = (R_DEAD, DEAD_RECORD.pack(1, 1))
DROP = (R_DROP, JOB_ID.pack(1))


def fold(records):
    state = State()
    for lsn, (rtype, payload) in enumerate(records, 1):
        state.apply(lsn, rtype, payload)
    return state


def test_each_record_type():
    state = fold([enq(b"k"), lease(), retry()])
    job = state.jobs[1]
    assert (job.payload, job.key, job.state, job.attempts, job.time_ms) == (b"job", b"k", READY, 1, 900)
    assert (state.keys, state.bytes, state.leased) == ({b"k": 1}, 4, 0)
    state = fold([enq(b"k"), lease(), ACK])
    assert (state.jobs, state.keys, list(state.done), state.bytes, state.leased) == ({}, {b"k": 1}, [(1, b"k")], 0, 0)
    state = fold([enq(), lease(), BURY])
    assert (state.jobs[1].state, state.leased) == (DEAD, 0)
    state = fold([enq(), lease(), BURY, DROP])
    assert (state.jobs, list(state.done)) == ({}, [])
    assert fold([enq(), lease(deadline=777)]).jobs[1].time_ms == 777
    assert fold([enq(), lease()]).jobs[1].state == LEASED


@pytest.mark.parametrize("records", [
    [lease()],  # no such job
    [enq(), lease(attempt=2)],  # attempt must be attempts + 1
    [enq(), lease(), retry(), lease(attempt=1)],
    [enq(), lease(), lease(attempt=2)],  # not READY
    [enq(), ACK],  # not LEASED
    [enq(), retry()],
    [enq(), BURY],
    [enq(), lease(), DROP],  # not DEAD
    [enq(), lease(), ACK, ACK],
    [(7, b"")],  # unknown record type
])
def test_contradicting_record_is_corruption(records):
    with pytest.raises(Corruption):
        fold(records)


def test_key_window_forgets_the_oldest_completed_key(monkeypatch):
    monkeypatch.setattr(duraq.state, "WINDOW", 2)
    records = []
    for i, key in enumerate([b"a", b"b", b"c"]):
        records += [enq(key), lease(job_id=3 * i + 1), (R_ACK, JOB_ID.pack(3 * i + 1))]
    state = fold(records)
    assert state.keys == {b"b": 4, b"c": 7}
    assert list(state.done) == [(4, b"b"), (7, b"c")]


def test_window_keeps_a_key_that_maps_to_a_newer_job(monkeypatch):
    monkeypatch.setattr(duraq.state, "WINDOW", 1)
    # Job 1 with key a is done, job 4 reuses key a (the engine never does this; apply allows it).
    state = fold([enq(b"a"), lease(), ACK, enq(b"a"), lease(job_id=4), (R_ACK, JOB_ID.pack(4))])
    assert state.keys == {b"a": 4}


def test_encode_layout():
    state = fold([enq(b"k", b"body", now=5), enq(b"", b"x"), lease(job_id=2, deadline=9), (R_ACK, JOB_ID.pack(2))])
    data = state.encode(4)
    magic, version, reserved, body_crc, last_lsn, epoch, jobs, done, body_len = SNAP_HEADER.unpack_from(data)
    assert (magic, version, reserved, last_lsn, epoch, jobs, done) == (b"DURAQSNP", 1, 0, 4, 0, 1, 0)
    assert struct.unpack_from("<I", data, 44)[0] == zlib.crc32(data[:44])
    body = data[48:]
    assert (len(body), zlib.crc32(body)) == (body_len, body_crc)
    assert JOB_ENTRY.unpack_from(body) == (1, READY, 0, 5, 1, 4) and body[26:] == b"kbody"
    leased = fold([enq(), lease(), retry(), lease(attempt=2, deadline=950)]).encode(4)
    assert JOB_ENTRY.unpack_from(leased, 48) == (1, LEASED, 2, 950, 0, 3)
    assert JOB_ENTRY.size == 26 and SNAP_HEADER.size == 44


def test_encode_lists_jobs_by_id_and_done_in_order():
    a = fold([enq(b"a"), enq(b"b"), lease(job_id=2), (R_ACK, JOB_ID.pack(2)), lease(job_id=1), ACK])
    data = a.encode(6)
    assert data.endswith(struct.pack("<QB", 2, 1) + b"b" + struct.pack("<QB", 1, 1) + b"a")
    state = fold([enq(b"", b"x"), enq(b"", b"y")])
    state.jobs = {2: state.jobs[2], 1: state.jobs[1]}  # insertion order is not id order
    assert state.encode(2) == fold([enq(b"", b"x"), enq(b"", b"y")]).encode(2)


# decode (DESIGN.md 5.5): round trip, and every damaged snapshot is refused.

jobs_st = st.dictionaries(
    st.integers(1, 2**64 - 1),
    st.tuples(st.sampled_from([READY, LEASED, DEAD]), st.integers(0, 2**32 - 1), st.integers(0, 2**64 - 1),
              st.binary(max_size=64), st.binary(max_size=300)),
    max_size=8)
done_st = st.lists(st.tuples(st.integers(1, 2**64 - 1), st.binary(min_size=1, max_size=64)), max_size=8)


def build(jobs, done):
    state = State()
    for job_id, (s, attempts, time_ms, key, payload) in jobs.items():
        state.jobs[job_id] = Job(job_id, payload, key, s, attempts, time_ms)
        state.bytes += len(payload) + len(key)
        state.leased += s == LEASED
    state.done.extend(done)
    return state


def decoded(data):
    state = State()
    return state, state.decode(data, "snap")


@settings(max_examples=300, deadline=None)
@given(jobs_st, done_st, st.integers(0, 2**64 - 1))
def test_decode_round_trip(jobs, done, extra):
    state = build(jobs, done)
    last_lsn = min(max([*jobs, 0]) + extra % 1000, 2**64 - 1)
    data = state.encode(last_lsn)
    got, lsn = decoded(data)
    assert lsn == last_lsn and got.encode(lsn) == data
    assert (got.jobs, list(got.done), got.bytes, got.leased) == (state.jobs, list(state.done), state.bytes, state.leased)
    want = {}
    for job_id, key in sorted([(j, v[3]) for j, v in jobs.items() if v[3]] + done):
        want[key] = job_id  # the highest job id with that key
    assert got.keys == want


def test_decode_keys_match_apply():
    """Through apply, a key maps to the job of its last enqueue while that job is live or in the window."""
    state = fold([enq(b"a"), lease(), ACK, enq(b"b"), enq(b"", b"x")])
    got, _ = decoded(state.encode(5))
    assert got.keys == state.keys == {b"a": 1, b"b": 4}


def snapshot():
    return fold([enq(b"k", b"body"), enq(b"", b"x"), lease(job_id=2), (R_ACK, JOB_ID.pack(2)), enq(b"j")]).encode(5)


def test_every_bit_flip_and_cut_is_refused():
    data = snapshot()
    for off in range(len(data)):
        for bit in range(8):
            damaged = data[:off] + bytes([data[off] ^ 1 << bit]) + data[off + 1:]
            with pytest.raises(Corruption) as e:
                decoded(damaged)
            assert (e.value.name, e.value.offset) == ("snap", 0 if off < 48 else 48), (off, bit)
    for size in range(len(data)):
        with pytest.raises(Corruption):
            decoded(data[:size])
    with pytest.raises(Corruption):
        decoded(data + b"\0")


def with_body(body, jobs=2, done=0, last_lsn=5, epoch=0, version=1, extra_len=0, paired=0):
    """A snapshot with valid CRCs around a body encode would not write."""
    head = SNAP_HEADER.pack(b"DURAQSNP", version, paired, zlib.crc32(body), last_lsn, epoch, jobs, done,
                            len(body) + extra_len)
    return head + struct.pack("<I", zlib.crc32(head)) + body


def entry(job_id, state=READY, key=b"", payload=b"p"):
    return JOB_ENTRY.pack(job_id, state, 0, 0, len(key), len(payload)) + key + payload


@pytest.mark.parametrize("data", [
    with_body(entry(1) + entry(3), version=2),
    with_body(entry(1) + entry(3), paired=2),  # paired is 0 or 1; until M6 this case was epoch=1 (DESIGN.md 11.6)
    with_body(entry(1) + entry(3), extra_len=1),  # body_len is not the length of the body
    with_body(entry(3) + entry(1)),  # job ids out of order
    with_body(entry(1) + entry(1)),  # a repeated job id
    with_body(entry(1) + entry(6)),  # a job id above last_lsn
    with_body(entry(1) + entry(3, state=3)),  # no such job state
    with_body(entry(1) + entry(3)[:-1]),  # an entry cut short
    with_body(entry(1) + entry(3, key=b"k")[:27], done=0),  # cut inside the key
    with_body(entry(1) + entry(3) + b"\0"),  # bytes after the last entry
    with_body(entry(1) + entry(3), jobs=3),
    with_body(entry(1) + entry(3) + DONE_ENTRY.pack(4, 0), done=1),  # a done entry without a key
    with_body(entry(1) + entry(3) + DONE_ENTRY.pack(4, 2) + b"k", done=1),
    b"",
    b"DURAQSNP",
])
def test_decode_refuses_what_encode_cannot_write(data):
    with pytest.raises(Corruption):
        decoded(data)


def test_decode_refuses_more_done_entries_than_the_window(monkeypatch):
    """apply never keeps more than WINDOW done entries; a longer list would never shrink back to the window."""
    monkeypatch.setattr(duraq.state, "WINDOW", 1)
    done = DONE_ENTRY.pack(1, 1) + b"a" + DONE_ENTRY.pack(2, 1) + b"b"
    assert list(decoded(with_body(done[:10], jobs=0, done=1))[0].done) == [(1, b"a")]
    with pytest.raises(Corruption) as e:
        decoded(with_body(done, jobs=0, done=2))
    assert e.value.offset == 0


@settings(max_examples=500, deadline=None)
@given(st.binary(max_size=200))
def test_decode_raises_only_corruption(data):
    try:
        decoded(data)
    except Corruption:
        pass
