"""State.apply: each record type, each requirement of DESIGN.md 5.4, the key window, the canonical bytes."""

import struct
import zlib

import pytest

import duraq.state
from duraq.state import (DEAD, DEAD_RECORD, ENQUEUE, JOB_ID, JOB_ENTRY, LEASE, LEASED, READY, RETRY, R_ACK, R_DEAD,
                         R_DROP, R_ENQUEUE, R_LEASE, R_RETRY, SNAP_HEADER, State)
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
