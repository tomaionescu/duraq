"""MODEL: a plain reference model of the queue, compared with the Engine reply by reply.

The model is a dict of jobs written from DESIGN.md 5.4, 7.3 and 7.7. It shares no code with sim.py or
checker.py. Each seed runs random commands with a clock that also jumps back, commits, and crashes
through SimDisk.crash_random. After a crash the model returns to its copy at the recovered LSN.

    python tests/test_model.py FIRST COUNT    runs COUNT seeds from FIRST
"""

import copy
import random
import sys
from collections import deque

import duraq.state
from duraq.engine import Config, open_engine
from simdisk import Crash, SimDisk

WINDOW = 3  # small, so that keys are forgotten; patched into duraq.state
NAMES = {duraq.state.READY: "ready", duraq.state.LEASED: "leased", duraq.state.DEAD: "dead"}


class Model:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.lsn = 0  # one per record; a job's id is the LSN of its ENQUEUE
        self.jobs: dict[int, list] = {}  # id -> [payload, key, state, attempts, time_ms]
        self.keys: dict[bytes, int] = {}
        self.done: deque = deque()

    def _remove(self, job_id: int) -> None:
        self.lsn += 1
        key = self.jobs.pop(job_id)[1]
        if key:
            self.done.append((job_id, key))
            if len(self.done) > WINDOW:
                old_id, old_key = self.done.popleft()
                if self.keys.get(old_key) == old_id:
                    del self.keys[old_key]

    def _end(self, job: list, now: int) -> str:
        self.lsn += 1
        if job[3] >= self.cfg.max_attempts:
            job[2] = "dead"
            return "dead"
        job[2], job[4] = "ready", now + min(self.cfg.backoff_base_ms * 2 ** (job[3] - 1), self.cfg.backoff_cap_ms)
        return "retry"

    def enqueue(self, payload: bytes, key: bytes, now: int):
        if len(payload) > 65536 or len(key) > 64:
            return "BAD_REQUEST", None
        if key in self.keys:
            return "DUP", self.keys[key]
        used = sum(len(j[0]) + len(j[1]) for j in self.jobs.values())
        if len(self.jobs) >= self.cfg.max_jobs or used + len(payload) + len(key) > self.cfg.max_bytes:
            return "BUSY", None
        self.lsn += 1
        self.jobs[self.lsn] = [payload, key, "ready", 0, now]
        if key:
            self.keys[key] = self.lsn
        return "OK", self.lsn

    def lease(self, n: int, lease_ms: int, now: int):
        if lease_ms < 1:
            return "BAD_REQUEST", None
        room = self.cfg.max_leased - sum(j[2] == "leased" for j in self.jobs.values())
        ready = sorted((j[4], i) for i, j in self.jobs.items() if j[2] == "ready" and j[4] <= now)
        taken = []
        for _, i in ready[:max(0, min(n, room))]:
            job = self.jobs[i]
            self.lsn += 1
            job[2], job[3], job[4] = "leased", job[3] + 1, now + lease_ms
            taken.append((i, job[3], job[4], job[0]))
        return "OK", taken

    def ack(self, job_id: int, attempt: int):
        job = self.jobs.get(job_id)
        if job is None:
            return "GONE", None
        if job[2] != "leased" or job[3] != attempt:
            return "STALE", None
        self._remove(job_id)
        return "OK", None

    def nack(self, job_id: int, attempt: int, now: int):
        job = self.jobs.get(job_id)
        if job is None:
            return "GONE", None
        if job[2] != "leased" or job[3] != attempt:
            return "STALE", None
        return "OK", self._end(job, now)

    def tick(self, now: int) -> None:
        for _, i in sorted((j[4], i) for i, j in self.jobs.items() if j[2] == "leased" and j[4] <= now):
            self._end(self.jobs[i], now)

    def dead_list(self):
        return "OK", [(i, self.jobs[i][0]) for i in sorted(self.jobs) if self.jobs[i][2] == "dead"]

    def dead_drop(self, job_id: int):
        job = self.jobs.get(job_id)
        if job is None:
            return "GONE", None
        if job[2] != "dead":
            return "STALE", None
        self._remove(job_id)
        return "OK", None

    def stats(self):
        return "OK", {"jobs": len(self.jobs), "leased": sum(j[2] == "leased" for j in self.jobs.values()),
                      "bytes": sum(len(j[0]) + len(j[1]) for j in self.jobs.values())}


def same(engine, model: Model) -> None:
    jobs = {i: [j.payload, j.key, NAMES[j.state], j.attempts, j.time_ms] for i, j in engine.state.jobs.items()}
    assert jobs == model.jobs, f"jobs {jobs} != model {model.jobs}"
    assert engine.state.keys == model.keys and list(engine.state.done) == list(model.done)
    assert engine.wal.last_lsn == model.lsn


def run(seed: int, steps: int = 150) -> list:
    """Run one seed. Returns the commands it ran; an AssertionError names the step that differed."""
    rng = random.Random(seed)
    cfg = Config(max_attempts=rng.randint(1, 4), backoff_base_ms=rng.choice([1, 10, 100]),
                 backoff_cap_ms=rng.choice([10, 300]), max_jobs=rng.choice([3, 8, 100]),
                 max_bytes=rng.choice([20, 60, 10**6]), max_leased=rng.choice([1, 3, 100]),
                 segment_bytes=rng.choice([100, 300, 16 * 2**20]))  # small segments roll and compact
    disk = SimDisk()
    engine, model = open_engine(disk, cfg), Model(cfg)
    durable = copy.deepcopy(model)
    now, seen, done = 10**6, [(1, 1)], [("config", cfg)]
    for step in range(steps):
        now += rng.randint(-100, 200)  # the engine does not clamp; the caller does (DESIGN.md 11.2 item 10)
        r = rng.random()
        if r < 0.25:
            key = rng.choice([b"", b"", b"k1", b"k2", b"k3", b"k4", bytes(65)])
            cmd = ("enqueue", rng.randbytes(rng.choice([0, 3, 9, 65537 if rng.random() < 0.02 else 1])), key, now)
        elif r < 0.45:
            cmd = ("lease", rng.randint(0, 4), rng.choice([0, 1, 50, 300]), now)
        elif r < 0.65:
            job_id, attempt = rng.choice(seen)
            cmd = (rng.choice(["ack", "nack"]), job_id, attempt + rng.choice([-1, 0, 0, 0, 1]))
            cmd += (now,) if cmd[0] == "nack" else ()
        elif r < 0.72:
            cmd = ("dead_drop", rng.choice(seen)[0])
        elif r < 0.76:
            cmd = (rng.choice(["dead_list", "stats"]),)
        elif r < 0.85:
            cmd = ("tick", now)
        elif r < 0.95:
            cmd = ("commit",)
        else:
            cmd = ("crash", rng.randint(0, 2))
        done.append(cmd)
        where = f"seed {seed} step {step} {repr(cmd)[:100]}"
        if cmd[0] == "commit":
            assert engine.commit() == model.lsn, where
            durable = copy.deepcopy(model)
        elif cmd[0] == "crash":
            disk.crash_at = disk.ops + cmd[1]  # before, inside or after a commit
            try:
                engine.commit()
            except Crash:
                pass
            disk = disk.crash_random(rng)
            engine = open_engine(disk, cfg)
            assert engine.wal.last_lsn in (durable.lsn, model.lsn), f"{where}: recovered to {engine.wal.last_lsn}"
            if engine.wal.last_lsn == durable.lsn:
                model = durable
            durable = copy.deepcopy(model)
        elif cmd[0] == "tick":
            nxt = engine.tick(now)
            model.tick(now)
            live = [j[4] for j in model.jobs.values() if j[2] == "leased"]
            # The heap may still hold a deadline of a lease that ended, so the answer can be earlier.
            assert nxt is None or nxt > now, where
            assert not live or (nxt is not None and nxt <= min(live)), where
        else:
            reply, gate = getattr(engine, cmd[0])(*cmd[1:])
            want = getattr(model, cmd[0])(*cmd[1:])
            assert reply == want, f"{where}: engine {reply}, model {want}"
            assert gate == model.lsn, where
            if cmd[0] == "lease" and reply[1]:
                seen += [item[:2] for item in reply[1]]
        same(engine, model)
    return done


def test_engine_matches_model(monkeypatch):
    monkeypatch.setattr(duraq.state, "WINDOW", WINDOW)
    for seed in range(300):
        run(seed)


if __name__ == "__main__":
    duraq.state.WINDOW = WINDOW
    first, count = int(sys.argv[1]), int(sys.argv[2])
    failed = []
    for seed in range(first, first + count):
        try:
            run(seed)
        except AssertionError as e:
            failed.append(seed)
            print(e)
    print(f"MODEL: seeds {first} to {first + count - 1}, {len(failed)} failed: {failed[:20]}")
