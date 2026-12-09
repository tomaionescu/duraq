"""Queue state: jobs, idempotency keys and the window of completed keys.

apply() folds one log record into the state. It has no clock, no configuration and no policy,
so replaying the log gives the state the engine built (G5). Record payloads are in DESIGN.md 5.4,
the canonical encoding and the snapshot format in 5.5.
"""

import struct
import zlib
from collections import deque
from dataclasses import dataclass

from duraq.wal import Corruption

READY, LEASED, DEAD = 0, 1, 2  # job states
R_ENQUEUE, R_LEASE, R_ACK, R_RETRY, R_DEAD, R_DROP, R_EPOCH = 1, 2, 3, 4, 5, 6, 7  # record types
WINDOW = 65536  # completed keyed jobs whose keys are remembered (format constant)

ENQUEUE = struct.Struct("<QB")  # now_ms, key_len; then the key, then the job payload
LEASE = struct.Struct("<QIQ")  # job_id, attempt, deadline_ms
JOB_ID = struct.Struct("<Q")  # ACK and DROP
RETRY = struct.Struct("<QQB")  # job_id, ready_at_ms, reason
DEAD_RECORD = struct.Struct("<QB")  # job_id, reason
EPOCH = struct.Struct("<IB")  # epoch, paired (DESIGN.md 13)
SNAP_MAGIC = b"DURAQSNP"
SNAP_HEADER = struct.Struct("<8sHHIQIIIQ")  # without the trailing header_crc
SNAP_BODY = SNAP_HEADER.size + 4  # offset of the body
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
        self.epoch = 0  # raised by each promote
        self.paired = False  # a reply waits for the follower's sync too
        self.epoch_lsn = 0  # the LSN of the record that began this epoch; 0 if it is in the snapshot (not stored)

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
                raise Corruption(f"record {lsn}", None, f"lease of job {job_id} on attempt {attempt} "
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
        elif rtype == R_EPOCH:
            epoch, paired = EPOCH.unpack(payload) if len(payload) == EPOCH.size else (-1, 0)
            if epoch < self.epoch or paired > 1:
                raise Corruption(f"record {lsn}", None, f"epoch {epoch} after epoch {self.epoch}, or paired {paired}")
            self.epoch_lsn = lsn if epoch > self.epoch else self.epoch_lsn
            self.epoch, self.paired = epoch, bool(paired)
        else:
            raise Corruption(f"record {lsn}", None, f"unknown record type {rtype}")

    def _job(self, lsn: int, job_id: int, state: int) -> Job:
        job = self.jobs.get(job_id)
        if job is None or job.state != state:
            raise Corruption(f"record {lsn}", None, f"job {job_id} is not {('READY', 'LEASED', 'DEAD')[state]}")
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
        head = SNAP_HEADER.pack(SNAP_MAGIC, 1, self.paired, zlib.crc32(body), last_lsn, self.epoch, len(jobs),
                                len(self.done), len(body))
        return head + struct.pack("<I", zlib.crc32(head)) + body

    def decode(self, data: bytes, name: str) -> int:
        """Fill this new State from snapshot bytes made by encode. Returns last_lsn.

        Raises Corruption, with the file name and an offset, for any damage: a CRC or a header field
        that does not match, or a body that encode could not have written. So bytes that decode accepts
        encode back to themselves. keys is rebuilt: each key maps to the highest job id that has it.
        """
        if len(data) < SNAP_BODY or struct.unpack_from("<I", data, SNAP_HEADER.size)[0] != zlib.crc32(data[:44]):
            raise Corruption(name, 0, "bad snapshot header")
        magic, version, paired, body_crc, last_lsn, epoch, jobs, done, body_len = SNAP_HEADER.unpack_from(data)
        if magic != SNAP_MAGIC or version != 1 or paired > 1 or done > WINDOW:
            raise Corruption(name, 0, "bad snapshot header")
        self.epoch, self.paired = epoch, bool(paired)
        if body_len != len(data) - SNAP_BODY or zlib.crc32(data[SNAP_BODY:]) != body_crc:
            raise Corruption(name, SNAP_BODY, "bad snapshot body")
        pos, prev = SNAP_BODY, 0
        try:
            for _ in range(jobs):
                job_id, state, attempts, time_ms, key_len, size = JOB_ENTRY.unpack_from(data, pos)
                key = data[pos + JOB_ENTRY.size:pos + JOB_ENTRY.size + key_len]
                payload = data[pos + JOB_ENTRY.size + key_len:pos + JOB_ENTRY.size + key_len + size]
                if not prev < job_id <= last_lsn or state > DEAD:
                    raise Corruption(name, pos, "bad job entry")
                self.jobs[job_id] = Job(job_id, payload, key, state, attempts, time_ms)
                self.bytes += size + key_len
                self.leased += state == LEASED
                pos, prev = pos + JOB_ENTRY.size + key_len + size, job_id
            for _ in range(done):
                job_id, key_len = DONE_ENTRY.unpack_from(data, pos)
                key = data[pos + DONE_ENTRY.size:pos + DONE_ENTRY.size + key_len]
                if not key:  # only keyed jobs enter done
                    raise Corruption(name, pos, "bad done entry")
                self.done.append((job_id, key))
                pos += DONE_ENTRY.size + key_len
        except struct.error:
            raise Corruption(name, pos, "snapshot body ends inside an entry") from None
        if pos != len(data):  # also catches a key or payload cut short by the end of the body
            raise Corruption(name, pos, "the entries do not end where the body ends")
        ids = sorted([(job.id, job.key) for job in self.jobs.values() if job.key] + list(self.done))
        self.keys = {key: job_id for job_id, key in ids}
        return last_lsn
