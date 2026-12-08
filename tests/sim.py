"""SIM: a seeded simulation that drives the real Engine on a SimDisk (DESIGN.md 9.2).

One random.Random(seed) makes every choice. Events run in (time, seq) order on a simulated clock.
Actors: producers that retry with keys and send duplicates; workers that ack, nack, crash, or pause
past their lease; an operator that lists and drops dead jobs. Faults: server crashes (also inside a
commit, a segment roll, a compaction and recovery) through SimDisk.crash_random, lost replies,
wall-clock jumps. Segments are small, so rolls and compactions happen many times per seed.
The server runs a request when it arrives, at max(wall clock, last now), holds the reply until
wal.durable_lsn >= gate_lsn, and commits on its own steps. A crash loses every held reply.
After each restart the recovered state must equal a full replay of the log (G5).
The run ends with a phase without faults, in which the queue must drain.
With full=True the queue holds at most 2 jobs and 20 bytes, so enqueues are refused often (G12).

    python tests/sim.py SEED...    prints the history hash and the counts of each run
"""

import hashlib
import heapq
import random
import sys

from duraq.engine import Config, open_engine
from duraq.state import DEAD, State
from simdisk import Crash, SimDisk

START = 1_000_000_000  # wall clock at time 0, in ms
TAKES_NOW = ("enqueue", "lease", "nack")  # engine methods whose last argument is now


class Sim:
    def __init__(self, seed: int, full: bool = False) -> None:
        rng = self.rng = random.Random(seed)
        self.cfg = Config(max_attempts=rng.randint(1, 4), backoff_base_ms=rng.choice([10, 50, 200]),
                          backoff_cap_ms=1000, max_jobs=rng.choice([5, 1000]), max_leased=rng.choice([2, 1000]),
                          segment_bytes=rng.choice([150, 400, 1500]))
        if full:
            self.cfg.max_jobs, self.cfg.max_bytes = 2, 20
        self.events: list = []  # (time, seq, function, args)
        self.seq = 0
        self.time = 0  # simulated time in ms
        self.skew = 0  # the wall clock is START + time + skew
        self.faults = True  # False in the drain phase
        self.history: list[tuple] = []
        self.ops = 0  # op ids handed out
        self.waiting = 0  # calls, finishes and drops not yet answered with a definite reply
        self.producing = 0
        self.finished = False
        self.limit = 0  # the drain must end before this time
        # Each fault is counted where it happens; test_sim_seeds requires every count above zero.
        self.counts = dict.fromkeys(("events", "crashes", "crashes_unsynced", "jobs", "ops", "sim_ms", "lost",
                                     "pauses", "nacks", "worker_crashes", "dup_enqueues", "dup_finishes",
                                     "jumps_back", "recovery_crashes", "recovery_repairs", "busy", "rolls", "compactions",
                                     "maintenance_crashes", "compaction_crashes", "snapshot_restarts"), 0)
        self.disk = SimDisk()
        self.engine = open_engine(self.disk, self.cfg)
        self.up = True
        self.last_now = 0
        self.held: list = []  # (gate_lsn, op_id, reply, done)
        self.log: list = []  # (rtype, payload) of every committed record; record i has LSN i + 1
        self.unsure: list = []  # the records of a commit that a crash interrupted

    def at(self, delay: int, fn, *args) -> None:
        self.seq += 1
        heapq.heappush(self.events, (self.time + delay, self.seq, fn, args))

    def wall(self) -> int:
        return START + self.time + self.skew

    def now(self) -> int:
        self.last_now = max(self.wall(), self.last_now)
        return self.last_now

    # The server.

    def call(self, op: str, args: tuple, done) -> None:
        """Invoke op. done(reply) runs with the reply, or with None if it was refused or lost."""
        op_id, self.ops = self.ops, self.ops + 1
        self.history.append(("invoke", self.wall(), op_id, op, args))
        if not self.up:
            self.history.append(("error", self.wall(), op_id))
            self.at(1, done, None)
            return
        method = getattr(self.engine, op)
        reply, gate = method(*args, self.now()) if op in TAKES_NOW else method(*args)
        self.counts["busy"] += reply[0] == "BUSY"
        self.held.append((gate, op_id, reply, done))
        self.release()

    def release(self) -> None:
        durable = self.engine.wal.durable_lsn
        out = [h for h in self.held if h[0] <= durable]
        self.held = [h for h in self.held if h[0] > durable]
        for _, op_id, reply, done in out:
            if self.faults and self.rng.random() < 0.03:  # lost on the way to the client
                self.history.append(("unknown", self.wall(), op_id))
                self.counts["lost"] += 1
                reply = None
            else:
                self.history.append(("ok", self.wall(), op_id, reply))
            self.at(1, done, reply)

    def step(self) -> None:
        """One server loop iteration: expire leases, commit, send the replies that are durable."""
        self.engine.tick(self.now())
        wal = self.engine.wal
        batch, segment = list(wal.pending), wal.segment
        if self.faults and self.rng.random() < 0.02:
            # Before, inside or after the commit, or inside a roll or a compaction if one runs.
            self.disk.crash_at = self.disk.ops + self.rng.choice([0, 1, 2, self.rng.randint(3, 12)])
            try:
                self.engine.commit()
            except Crash:
                self.counts["maintenance_crashes"] += wal.durable_lsn == wal.last_lsn  # the batch was synced
                self.counts["compaction_crashes"] += wal.segment != segment  # the roll finished
            self.unsure = batch
            self.crash()
            return
        self.engine.commit()
        self.log += batch
        self.counts["rolls"] += wal.segment != segment
        self.counts["compactions"] += wal.segment != segment and wal.sealed == 0
        self.release()
        self.at(self.rng.randint(1, 5), self.step)

    def crash(self) -> None:
        self.counts["crashes"] += 1
        self.counts["crashes_unsynced"] += self.engine.wal.last_lsn > self.engine.wal.durable_lsn
        self.history.append(("crash", self.wall()))
        for _, op_id, _, done in self.held:
            self.history.append(("unknown", self.wall(), op_id))
            self.at(1, done, None)
        self.held = []
        self.up = False
        self.disk = self.disk.crash_random(self.rng)
        self.at(self.rng.randint(1, 100), self.restart)

    def restart(self) -> None:
        if self.faults and self.rng.random() < 0.3:  # crash inside recovery
            self.disk.crash_at = self.disk.ops + self.rng.randint(0, 3)
            try:
                open_engine(self.disk, self.cfg)
            except Crash:
                self.counts["recovery_crashes"] += 1
            self.disk = self.disk.crash_random(self.rng)
        self.counts["snapshot_restarts"] += any(name.endswith(".snap") for name in self.disk.names())
        self.engine = open_engine(self.disk, self.cfg)
        self.counts["recovery_repairs"] += self.disk.ops > 0  # a torn tail, a .tmp, covered files, a torn header
        lsn = self.engine.wal.last_lsn
        assert len(self.log) <= lsn <= len(self.log) + len(self.unsure), f"recovered to LSN {lsn}"
        self.log += self.unsure[:lsn - len(self.log)]
        full = State()
        for i, (rtype, payload) in enumerate(self.log, 1):
            full.apply(i, rtype, payload)
        assert full.encode(lsn) == self.engine.state.encode(lsn), f"G5: the state recovered at LSN {lsn} is not the full replay"
        self.last_now = 0  # not persisted (DESIGN.md 7.6)
        self.up = True
        self.at(1, self.step)

    def jump(self) -> None:
        if self.faults:
            jump = self.rng.randint(-2000, 2000)
            self.skew += jump
            self.counts["jumps_back"] += jump < 0
            self.at(self.rng.randint(100, 2000), self.jump)

    # The clients.

    def produce(self, p: int, i: int, n: int) -> None:
        """Enqueue job i of producer p, retrying with the same key until OK or DUP."""
        if i == n:
            self.producing -= 1
            return
        key = f"{p}.{i}".encode()

        def done(reply):
            if reply and reply[0] in ("OK", "DUP"):
                if self.faults and self.rng.random() < 0.05:
                    self.counts["dup_enqueues"] += 1
                    self.call("enqueue", (b"job " + key, key), lambda reply: None)  # a duplicate request
                self.at(self.rng.randint(1, 50), self.produce, p, i + 1, n)
            else:  # BUSY, refused or lost
                self.at(self.rng.randint(10, 200), self.produce, p, i, n)
        self.call("enqueue", (b"job " + key, key), done)

    def work(self, w: int) -> None:
        lease_ms = self.rng.choice([100, 300, 1000])
        self.call("lease", (self.rng.randint(1, 3), lease_ms), lambda reply: self.leased(w, reply, lease_ms))

    def leased(self, w: int, reply, lease_ms: int) -> None:
        jobs = reply[1] if reply else []
        if self.faults and jobs and self.rng.random() < 0.05:  # the worker crashes and loses its jobs
            self.counts["worker_crashes"] += 1
            self.at(self.rng.randint(100, 2000), self.work, w)
            return
        busy = 0
        for job_id, attempt, _, _ in jobs:
            r = self.rng.random()
            took = lease_ms + self.rng.randint(1, 1000) if self.faults and r < 0.1 else self.rng.randint(1, lease_ms // 2)
            op = "nack" if r > 0.9 else "ack"
            self.counts["pauses"] += took > lease_ms
            self.counts["nacks"] += op == "nack"
            self.waiting += 1
            self.at(took, self.finish, op, job_id, attempt)
            busy = max(busy, took)
        self.at(busy + self.rng.randint(1, 50), self.work, w)

    def finish(self, op: str, job_id: int, attempt: int) -> None:
        """ack or nack, retried until a definite reply (safe, DESIGN.md 6)."""
        def done(reply):
            if reply is None:
                self.at(self.rng.randint(10, 200), self.finish, op, job_id, attempt)
                return
            self.waiting -= 1
            if self.faults and self.rng.random() < 0.05:
                self.counts["dup_finishes"] += 1
                self.call(op, (job_id, attempt), lambda reply: None)  # a duplicate request
        self.call(op, (job_id, attempt), done)

    def operate(self) -> None:
        """List the dead jobs and drop about half of them, so dead jobs cannot fill max_jobs for good."""
        def listed(reply):
            for job_id, _ in reply[1] if reply else []:
                if self.rng.random() < 0.5:
                    self.waiting += 1
                    self.drop(job_id)
            self.at(self.rng.randint(100, 1000), self.operate)
        self.call("dead_list", (), listed)

    def drop(self, job_id: int) -> None:
        def done(reply):
            if reply is None:
                self.at(self.rng.randint(10, 200), self.drop, job_id)
            else:
                self.waiting -= 1
        self.call("dead_drop", (job_id,), done)

    # The run.

    def drain(self) -> None:
        self.faults = False
        self.limit = self.time + 600_000
        self.at(100, self.check_drained)

    def check_drained(self) -> None:
        """Once every job is acked, dropped or dead and every client has its answer, list the dead jobs last."""
        assert self.time < self.limit, f"the queue did not drain in {self.limit} ms"
        if (self.up and not self.producing and not self.waiting and not self.held
                and all(job.state == DEAD for job in self.engine.state.jobs.values())):
            self.call("dead_list", (), self.end)
        else:
            self.at(100, self.check_drained)

    def end(self, reply) -> None:
        self.finished = True


def run(seed: int, full: bool = False) -> Sim:
    sim = Sim(seed, full)
    rng = sim.rng
    for p in range(rng.randint(1, 3)):
        n = rng.randint(5, 30)
        sim.producing += 1
        sim.counts["jobs"] += n
        sim.at(rng.randint(0, 100), sim.produce, p, 0, n)
    for w in range(rng.randint(1, 4)):
        sim.at(rng.randint(0, 100), sim.work, w)
    sim.at(rng.randint(100, 1000), sim.operate)
    sim.at(1, sim.step)
    sim.at(rng.randint(100, 2000), sim.jump)
    sim.at(rng.randint(1000, 5000), sim.drain)
    while not sim.finished:
        sim.time, _, fn, args = heapq.heappop(sim.events)
        sim.counts["events"] += 1
        fn(*args)
    sim.counts["ops"] = sim.ops
    sim.counts["sim_ms"] = sim.time
    return sim


def history_hash(history: list[tuple]) -> str:
    return hashlib.sha256(repr(history).encode()).hexdigest()


if __name__ == "__main__":
    for seed in sys.argv[1:]:
        sim = run(int(seed))
        print(history_hash(sim.history), sim.counts)
