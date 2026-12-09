"""Engine: the queue's policy over State and Wal. DESIGN.md 4.1, 7.3 and 7.7.

Each command decides, appends records to the Wal, applies them to the State, and returns
(reply, gate_lsn). The caller may send the reply only once wal.durable_lsn >= gate_lsn.
Time is an argument: the engine reads no clock.
"""

import heapq
from dataclasses import dataclass

from duraq.disk import Disk
from duraq.recovery import compact, recover
from duraq.state import (DEAD, DEAD_RECORD, ENQUEUE, EPOCH, JOB_ID, LEASE, LEASED, READY, RETRY, R_ACK, R_DEAD,
                         R_DROP, R_ENQUEUE, R_EPOCH, R_LEASE, R_RETRY, Job, State)
from duraq.wal import SEG_HEADER, Wal

MAX_PAYLOAD = 64 * 1024
MAX_KEY = 64
NACK, TIMEOUT = 0, 1  # reason in RETRY and DEAD records

Reply = tuple[str, object]  # (status, value)


@dataclass
class Config:
    max_attempts: int = 5
    backoff_base_ms: int = 1000
    backoff_cap_ms: int = 300_000
    max_jobs: int = 100_000
    max_bytes: int = 64 * 1024 * 1024
    max_leased: int = 10_000
    segment_bytes: int = 16 * 1024 * 1024


class Engine:
    def __init__(self, state: State, wal: Wal, cfg: Config) -> None:
        if cfg.segment_bytes <= SEG_HEADER.size:
            raise ValueError("segment_bytes must exceed the 24-byte segment header")
        self.state, self.wal, self.cfg = state, wal, cfg
        # ready holds (ready_at, job_id), one entry per READY job. leases holds (deadline, job_id, attempt)
        # and keeps entries of leases that ended by ack or nack until their deadline passes.
        self.ready = [(job.time_ms, job.id) for job in state.jobs.values() if job.state == READY]
        heapq.heapify(self.ready)
        self.leases = self._lease_heap()

    def _lease_heap(self) -> list[tuple[int, int, int]]:
        heap = [(job.time_ms, job.id, job.attempts) for job in self.state.jobs.values() if job.state == LEASED]
        heapq.heapify(heap)
        return heap

    def _write(self, rtype: int, payload: bytes) -> int:
        lsn = self.wal.append(rtype, payload)
        self.state.apply(lsn, rtype, payload)
        return lsn

    def _reply(self, status: str, value: object = None) -> tuple[Reply, int]:
        return (status, value), self.wal.last_lsn

    def backoff(self, attempts: int) -> int:
        return min(self.cfg.backoff_base_ms * 2 ** (attempts - 1), self.cfg.backoff_cap_ms)

    def enqueue(self, payload: bytes, key: bytes, now: int) -> tuple[Reply, int]:
        if len(payload) > MAX_PAYLOAD or len(key) > MAX_KEY:
            return self._reply("BAD_REQUEST")
        if key in self.state.keys:
            return self._reply("DUP", self.state.keys[key])
        if (len(self.state.jobs) >= self.cfg.max_jobs
                or self.state.bytes + len(payload) + len(key) > self.cfg.max_bytes):
            return self._reply("BUSY")
        job_id = self._write(R_ENQUEUE, ENQUEUE.pack(now, len(key)) + key + payload)
        heapq.heappush(self.ready, (now, job_id))
        return self._reply("OK", job_id)

    def lease(self, n: int, lease_ms: int, now: int) -> tuple[Reply, int]:
        """Reply value: a list of (job_id, attempt, deadline_ms, payload)."""
        if lease_ms < 1:
            return self._reply("BAD_REQUEST")
        taken = []
        while (len(taken) < n and self.state.leased < self.cfg.max_leased
               and self.ready and self.ready[0][0] <= now):
            job = self.state.jobs[self.ready[0][1]]
            deadline = now + lease_ms
            self._write(R_LEASE, LEASE.pack(job.id, job.attempts + 1, deadline))
            heapq.heappop(self.ready)  # after the write, so an error keeps the job; only this pop leaves READY
            heapq.heappush(self.leases, (deadline, job.id, job.attempts))
            taken.append((job.id, job.attempts, deadline, job.payload))
        return self._reply("OK", taken)

    def _current(self, job_id: int, attempt: int) -> tuple[Job | None, str]:
        """The job if it is leased on this attempt, and the status to reply."""
        job = self.state.jobs.get(job_id)
        if job is None:
            return None, "GONE"
        if job.state != LEASED or job.attempts != attempt:
            return None, "STALE"
        return job, "OK"

    def ack(self, job_id: int, attempt: int) -> tuple[Reply, int]:
        job, status = self._current(job_id, attempt)
        if job:
            self._write(R_ACK, JOB_ID.pack(job_id))
        return self._reply(status)

    def nack(self, job_id: int, attempt: int, now: int) -> tuple[Reply, int]:
        """Reply value: "retry" or "dead"."""
        job, status = self._current(job_id, attempt)
        return self._reply(status, self._end(job, now, NACK) if job else None)

    def _end(self, job: Job, now: int, reason: int) -> str:
        """End the job's current lease: dead after max_attempts, otherwise ready again after the backoff."""
        if job.attempts >= self.cfg.max_attempts:
            self._write(R_DEAD, DEAD_RECORD.pack(job.id, reason))
            return "dead"
        ready_at = now + self.backoff(job.attempts)
        self._write(R_RETRY, RETRY.pack(job.id, ready_at, reason))
        heapq.heappush(self.ready, (ready_at, job.id))
        return "retry"

    def tick(self, now: int) -> int | None:
        """Expire the leases whose deadline is at or before now. Returns the next deadline, or None."""
        while self.leases and self.leases[0][0] <= now:
            _, job_id, attempt = self.leases[0]
            job = self.state.jobs.get(job_id)
            if job and job.state == LEASED and job.attempts == attempt:
                self._end(job, now, TIMEOUT)
            heapq.heappop(self.leases)  # after _end, so an error keeps the entry; _end pushes only to ready
        if len(self.leases) > 2 * self.state.leased + 1024:
            self.leases = self._lease_heap()
        return self.leases[0][0] if self.leases else None

    def dead_list(self) -> tuple[Reply, int]:
        """Reply value: a list of (job_id, payload)."""
        return self._reply("OK", [(job.id, job.payload) for job in self.state.jobs.values() if job.state == DEAD])

    def dead_drop(self, job_id: int) -> tuple[Reply, int]:
        job = self.state.jobs.get(job_id)
        if job is None:
            return self._reply("GONE")
        if job.state != DEAD:
            return self._reply("STALE")
        self._write(R_DROP, JOB_ID.pack(job_id))
        return self._reply("OK")

    def stats(self) -> tuple[Reply, int]:
        return self._reply("OK", {"jobs": len(self.state.jobs), "leased": self.state.leased,
                                  "bytes": self.state.bytes})

    def promote(self) -> None:
        """Start a new epoch in which a reply waits for this node's sync alone (DESIGN.md 13)."""
        self._write(R_EPOCH, EPOCH.pack(self.state.epoch + 1, 0))

    def pair(self) -> None:
        """From this record on, a reply also waits for the follower's sync."""
        self._write(R_EPOCH, EPOCH.pack(self.state.epoch, 1))

    def commit(self) -> int:
        """One batch, one append, one sync, then maintain(). Returns durable_lsn. Any OSError must end the process."""
        durable = self.wal.commit()
        self.maintain()
        return durable

    def maintain(self) -> None:
        """Roll the segment if it is full (DESIGN.md 7.4), and after a roll compact if the sealed segments hold
        max(segment_bytes, 2 * snapshot bytes) or more (7.5). The state must hold exactly the durable records."""
        if self.wal.size >= self.cfg.segment_bytes:
            self.wal.roll()
            if self.wal.sealed >= max(self.cfg.segment_bytes, 2 * self.wal.snap_bytes):
                compact(self.wal.disk, self.state, self.wal)


def open_engine(disk: Disk, cfg: Config) -> Engine:
    """Recover the snapshot and the log into a new State and return an Engine at the end of the log."""
    state = State()
    return Engine(state, recover(disk, state.apply, state.decode), cfg)
