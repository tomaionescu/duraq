#!/usr/bin/env python3
"""queue-chaos adapter for duraq (DESIGN.md 12 and 11.5). The contract is queue-chaos's README.md and chaos.py.

    adapter.py enqueue START END WORK_MS   enqueue jobs START..END-1, key = job id; exit 0 once each is OK or DUP
    adapter.py work WORKER_ID              lease, run, print START and END, ack; until killed

CHAOS_URL is tcp://HOST:PORT. A worker leases with lease_ms = CHAOS_STUCK_MS and runs up to CHAOS_CONCURRENCY jobs
at once, each in a thread that sleeps WORK_MS. It acks a job only after its END line. On SIGTERM it stops leasing,
lets its jobs finish for up to CHAOS_GRACE_MS, then prints CANCEL for the rest and nacks them. A job's payload is
"JOB_ID WORK_MS". duraq must be importable (PYTHONPATH).
"""

import os
import signal
import sys
import threading
import time
from urllib.parse import urlsplit

from duraq.client import Client, Unknown

URL = urlsplit(os.environ["CHAOS_URL"])
client = Client(URL.hostname, URL.port, timeout=1.0)


def emit(kind: str, name: int, wid: str) -> None:
    os.write(1, f"{kind} {name} {wid} {time.time_ns() // 1_000_000}\n".encode())


def enqueue(start: int, end: int, work_ms: int) -> None:
    calls = [("enqueue", (f"{i} {work_ms}".encode(), str(i).encode())) for i in range(start, end)]
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:  # a retry after an unknown outcome gets DUP for the jobs that were made
        try:
            replies = client.pipeline(calls)
        except (OSError, Unknown):
            time.sleep(0.1)
            continue
        bad = [reply for reply in replies if reply[0] not in ("OK", "DUP")]
        sys.exit(f"enqueue refused: {bad[:3]}" if bad else 0)
    sys.exit("enqueue: no reply from the server for 30 s")


def work(wid: str) -> None:
    slots, lease_ms = int(os.environ["CHAOS_CONCURRENCY"]), int(os.environ["CHAOS_STUCK_MS"])
    grace = int(os.environ["CHAOS_GRACE_MS"]) / 1000
    lock = threading.Lock()
    running: dict[tuple[int, int], int] = {}  # (duraq job id, attempt) -> harness job id, START printed, no END
    done: list[tuple[int, int]] = []  # (job id, attempt) with END printed, not yet acked
    stop: list[float] = []  # the monotonic time when the grace period ends
    signal.signal(signal.SIGTERM, lambda *_: stop.append(time.monotonic() + grace))

    def run(job_id: int, attempt: int, work_ms: int) -> None:  # the same worker may lease the job again
        time.sleep(work_ms / 1000)
        with lock:
            if (job_id, attempt) in running:  # else it was cancelled
                emit("END", running.pop((job_id, attempt)), wid)
                done.append((job_id, attempt))

    while not stop or ((running or done) and time.monotonic() < stop[0]):
        try:
            while done:
                client.ack(*done[0])  # any reply ends it: OK, STALE (the lease ended first) or GONE
                done.pop(0)
            if not stop and len(running) < slots:
                status, jobs = client.lease(slots - len(running), lease_ms)
                for job_id, attempt, _, payload in (jobs if status == "OK" else []):
                    name, work_ms = map(int, payload.split())
                    with lock:
                        running[job_id, attempt] = name
                        emit("START", name, wid)
                    threading.Thread(target=run, args=(job_id, attempt, work_ms), daemon=True).start()
        except (OSError, Unknown):  # the server restarts or is cut off. A lost lease reply uses up one attempt
            pass
        time.sleep(0.02)
    with lock:  # the grace period is over: no END may follow a CANCEL
        cancelled = list(running.items())
        running.clear()
        for _, name in cancelled:
            emit("CANCEL", name, wid)
    for (job_id, attempt), _ in cancelled:  # after CANCEL: the job may run elsewhere only once this one stopped
        try:
            client.nack(job_id, attempt)
        except (OSError, Unknown):  # its lease expires instead
            pass


if __name__ == "__main__":
    if sys.argv[1:2] == ["enqueue"] and len(sys.argv) == 5:
        enqueue(*map(int, sys.argv[2:]))
    elif sys.argv[1:2] == ["work"] and len(sys.argv) == 3:
        work(sys.argv[2])
    else:
        sys.exit("usage: adapter.py enqueue START END WORK_MS | adapter.py work WORKER_ID")
