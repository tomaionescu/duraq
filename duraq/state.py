"""Queue state: jobs, idempotency keys and the window of completed keys.

apply() folds one log record into the state. It has no clock, no configuration and no policy,
so replaying the log gives the state the engine built (G5). Record payloads are in DESIGN.md 5.4,
the canonical encoding in 5.5.
"""

import struct
import zlib
from collections import deque
from dataclasses import dataclass

from duraq.wal import Corruption

READY, LEASED, DEAD = 0, 1, 2  # job states
R_ENQUEUE, R_LEASE, R_ACK, R_RETRY, R_DEAD, R_DROP = 1, 2, 3, 4, 5, 6  # record types
WINDOW = 65536  # completed keyed jobs whose keys are remembered (format constant)

ENQUEUE = struct.Struct("<QB")  # now_ms, key_len; then the key, then the job payload
LEASE = struct.Struct("<QIQ")  # job_id, attempt, deadline_ms
JOB_ID = struct.Struct("<Q")  # ACK and DROP
RETRY = struct.Struct("<QQB")  # job_id, ready_at_ms, reason
DEAD_RECORD = struct.Struct("<QB")  # job_id, reason
SNAP_MAGIC = b"DURAQSNP"
SNAP_HEADER = struct.Struct("<8sHHIQIIIQ")  # without the trailing header_crc
JOB_ENTRY = struct.Struct("<QBIQBI")  # job_id, state, attempts, time_ms, key_len, payload_len
DONE_ENTRY = struct.Struct("<QB")  # job_id, key_len


@dataclass(slots=True)
class Job:
    id: int
    payload: bytes
    key: bytes
    state: int
    attempts: int
    time_ms: int  # ready_at for READY, the deadline for LEASED


class State:
    def __init__(self) -> None:
        self.jobs: dict[int, Job] = {}
        self.keys: dict[bytes, int] = {}  # live and recently completed keys -> job_id
        self.done: deque[tuple[int, bytes]] = deque()  # completed (job_id, key), oldest first
        self.bytes = 0  # payload and key bytes of live jobs
        self.leased = 0  # jobs in state LEASED

    def apply(self, lsn: int, rtype: int, payload: bytes) -> None:
        """Apply one record. Raises Corruption if the record contradicts the state."""
        if rtype == R_ENQUEUE:
            now_ms, key_len = ENQUEUE.unpack_from(payload)
            key = payload[ENQUEUE.size:ENQUEUE.size + key_len]
            body = payload[ENQUEUE.size + key_len:]
            self.jobs[lsn] = Job(lsn, body, key, READY, 0, now_ms)
            self.bytes += len(body) + len(key)
            if key:
                self.keys[key] = lsn
        elif rtype == R_LEASE:
            job_id, attempt, deadline = LEASE.unpack(payload)
            job = self._job(lsn, job_id, READY)
            if attempt != job.attempts + 1:
                raise Corruption(f"record {lsn}", 0, f"lease of job {job_id} on attempt {attempt} "
                                                     f"after attempt {job.attempts}")
            job.state, job.attempts, job.time_ms = LEASED, attempt, deadline
            self.leased += 1
        elif rtype == R_ACK:
            self._remove(self._job(lsn, JOB_ID.unpack(payload)[0], LEASED))
            self.leased -= 1
        elif rtype == R_RETRY:
            job_id, ready_at, _reason = RETRY.unpack(payload)
            job = self._job(lsn, job_id, LEASED)
            job.state, job.time_ms = READY, ready_at
            self.leased -= 1
        elif rtype == R_DEAD:
            self._job(lsn, DEAD_RECORD.unpack(payload)[0], LEASED).state = DEAD
            self.leased -= 1
        elif rtype == R_DROP:
            self._remove(self._job(lsn, JOB_ID.unpack(payload)[0], DEAD))
        else:
            raise Corruption(f"record {lsn}", 0, f"unknown record type {rtype}")

    def _job(self, lsn: int, job_id: int, state: int) -> Job:
        job = self.jobs.get(job_id)
        if job is None or job.state != state:
            raise Corruption(f"record {lsn}", 0, f"job {job_id} is not in state {state}")
        return job

    def _remove(self, job: Job) -> None:
        del self.jobs[job.id]
        self.bytes -= len(job.payload) + len(job.key)
        if job.key:
            self.done.append((job.id, job.key))
            if len(self.done) > WINDOW:
                old_id, old_key = self.done.popleft()
                if self.keys.get(old_key) == old_id:
                    del self.keys[old_key]

    def encode(self, last_lsn: int) -> bytes:
        """Canonical bytes in the snapshot format of DESIGN.md 5.5: equal states give equal bytes.
        keys is not stored: it is the keys of the live jobs and of done."""
        jobs = [self.jobs[i] for i in sorted(self.jobs)]
        body = b"".join([JOB_ENTRY.pack(j.id, j.state, j.attempts, j.time_ms, len(j.key), len(j.payload))
                         + j.key + j.payload for j in jobs]
                        + [DONE_ENTRY.pack(job_id, len(key)) + key for job_id, key in self.done])
        head = SNAP_HEADER.pack(SNAP_MAGIC, 1, 0, zlib.crc32(body), last_lsn, 0, len(jobs), len(self.done),
                                len(body))
        return head + struct.pack("<I", zlib.crc32(head)) + body
