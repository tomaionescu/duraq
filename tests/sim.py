"""SIM: a seeded simulation of clients, a network and the real server loop on a SimDisk (DESIGN.md 9.2).

One random.Random(seed) makes every choice. Events run in (time, seq) order on a simulated clock.
Actors: producers that retry with keys and send duplicates; workers that ack, nack, crash, or pause
past their lease; an operator that lists and drops dead jobs. Each actor talks to duraq.server.Server
through its own simulated connection, in the frames of duraq.protocol. The network keeps each
connection in order (TCP) but delays every frame, sometimes by up to 2 s, so frames on different
connections overtake each other. It cuts connections, also in the middle of a frame. A client that gets no
reply within TIMEOUT closes its connection and counts the outcome as unknown; requests still on the way
are delivered and run. Server faults: crashes (also inside a commit, a segment roll, a compaction and
recovery) through SimDisk.crash_random, and wall-clock jumps. The server iterates every 1 to 5 ms;
a crash loses every connection and every reply not yet delivered. After each restart the recovered state
must equal a full replay of the log (G5). The run ends with a phase without faults, in which the queue
must drain. With full=True the queue holds at most 2 jobs and 20 bytes, so enqueues are refused often (G12).

    python tests/sim.py SEED...    prints the history hash and the counts of each run
"""

import hashlib
import heapq
import random
import sys

from duraq import protocol
from duraq.engine import Config, Engine, open_engine
from duraq.server import Server
from duraq.state import DEAD, State
from duraq.wal import BATCH_HEADER
from simdisk import Crash, SimDisk

START = 1_000_000_000  # wall clock at time 0, in ms
TIMEOUT = 1000  # ms a simulated client waits for a reply


class Link:
    """One client connection: the client's end, and the server's Conn while the server has it."""

    def __init__(self, server: Server, actor) -> None:
        self.server, self.actor, self.conn = server, actor, server.connect()
        self.waiting: dict[int, tuple] = {}  # op_id -> (op, done), in request order
        self.open = True  # the client's end
        self.inbuf = bytearray()
        self.up_at = self.down_at = 0  # time of the last delivery scheduled each way; TCP keeps the order


class Sim:
    def __init__(self, seed: int, full: bool = False) -> None:
        rng = self.rng = random.Random(seed)
        self.cfg = Config(max_attempts=rng.randint(1, 4), backoff_base_ms=rng.choice([10, 50, 200]),
                          backoff_cap_ms=1000, max_jobs=rng.choice([5, 1000]), max_leased=rng.choice([2, 1000]),
                          segment_bytes=rng.choice([150, 400, 1500]))
        self.batch = (rng.choice([1, 3, 4096]), rng.choice([100, 1 << 20]))  # max_batch_records, max_batch_bytes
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
                                     "jumps_back", "recovery_crashes", "recovery_repairs", "busy", "rolls",
                                     "compactions", "maintenance_crashes", "compaction_crashes", "snapshot_restarts",
                                     "timeouts", "late_requests", "cut_requests", "cut_replies", "partial_requests",
                                     "partial_replies",
                                     "reordered", "jumps_deferred", "batch_limited"), 0)
        self.links: dict = {}  # actor -> its open Link
        self.sent = self.arrived = 0  # request frames sent, and the highest sent number that arrived
        self.flying_nacks = 0  # nack frames on the way to the server
        self.disk = SimDisk()
        self.log: list = []  # (rtype, payload) of every committed record; record i has LSN i + 1
        self.unsure: list = []  # the records of a commit that a crash interrupted
        self.start_server()

    def at(self, delay: int, fn, *args) -> None:
        self.seq += 1
        heapq.heappush(self.events, (self.time + delay, self.seq, fn, args))

    def wall(self) -> int:
        return START + self.time + self.skew

    # The server.

    def start_server(self) -> None:
        self.engine = open_engine(self.disk, self.cfg)
        self.engine.commit = self.commit  # records each batch, to check recovery against it
        self.server = Server(self.engine, *self.batch)
        self.up = True

    def commit(self) -> int:
        wal = self.engine.wal
        self.unsure, segment = list(wal.pending), wal.segment
        size = wal.size + (BATCH_HEADER.size + wal.pending_bytes if wal.pending else 0)  # the segment after this batch
        compacts = size >= self.cfg.segment_bytes and wal.sealed + size >= max(self.cfg.segment_bytes, 2 * wal.snap_bytes)
        if self.disk.crash_at is not None and compacts:  # a crash is due in this step: put it inside the compaction
            self.disk.crash_at = self.disk.ops + self.rng.randint(6, 12)
        try:
            durable = Engine.commit(self.engine)
        except Crash:
            self.counts["maintenance_crashes"] += wal.durable_lsn == wal.last_lsn  # the batch was synced
            self.counts["compaction_crashes"] += wal.segment != segment  # the roll finished
            raise
        self.log += self.unsure
        self.unsure = []
        self.counts["rolls"] += wal.segment != segment
        self.counts["compactions"] += wal.segment != segment and wal.sealed == 0
        return durable

    def step(self) -> None:
        """One server loop iteration, then the replies it released go out on the network."""
        crash = self.faults and self.rng.random() < 0.02
        if crash:  # before, inside or after the commit, or inside a roll or a compaction if one runs
            self.disk.crash_at = self.disk.ops + self.rng.choice([0, 1, 2, self.rng.randint(3, 12)])
        try:
            self.server.iterate(self.wall())
        except Crash:
            pass
        if crash:
            return self.crash()
        self.counts["batch_limited"] += self.server.full
        for link in list(self.links.values()):
            if link.server is self.server and link.conn.out:
                self.to_client(link, bytes(link.conn.out))
                link.conn.out.clear()
        self.at(self.rng.randint(1, 5), self.step)

    def crash(self) -> None:
        self.counts["crashes"] += 1
        self.counts["crashes_unsynced"] += self.engine.wal.last_lsn > self.engine.wal.durable_lsn
        self.history.append(("crash", self.wall()))
        for link in list(self.links.values()):
            self.lose(link)
        self.up = False
        self.server = None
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
        self.start_server()
        self.counts["recovery_repairs"] += self.disk.ops > 2  # more than its two syncs (7.1): it repaired
        lsn = self.engine.wal.last_lsn
        assert len(self.log) <= lsn <= len(self.log) + len(self.unsure), f"recovered to LSN {lsn}"
        self.log += self.unsure[:lsn - len(self.log)]
        full = State()
        for i, (rtype, payload) in enumerate(self.log, 1):
            full.apply(i, rtype, payload)
        assert full.encode(lsn) == self.engine.state.encode(lsn), f"G5: the state recovered at LSN {lsn} is not the full replay"
        self.at(1, self.step)

    def jump(self) -> None:
        if not self.faults:
            return
        # H8 bounds the server's time at a nack by the nack's invoke time, so the clock must not go back while a
        # nack is on its way. This keeps the checker sound; the server does not need it.
        if self.flying_nacks or self.server and any(conn.inbuf for conn in self.server.conns):
            self.counts["jumps_deferred"] += 1
            return self.at(self.rng.randint(1, 20), self.jump)
        jump = self.rng.randint(-2000, 2000)
        self.skew += jump
        self.counts["jumps_back"] += jump < 0
        self.at(self.rng.randint(100, 2000), self.jump)

    # The network.

    def delay(self) -> int:
        return self.rng.randint(50, 2000) if self.faults and self.rng.random() < 0.03 else self.rng.randint(0, 5)

    def call(self, actor, op: str, args: tuple, done) -> None:
        """Send op on the actor's connection. done(reply) runs with the reply, or with None if it was refused or lost."""
        op_id, self.ops = self.ops, self.ops + 1
        self.history.append(("invoke", self.wall(), op_id, op, args))
        if not self.up:  # connection refused: nothing was sent
            self.history.append(("error", self.wall(), op_id))
            return self.at(1, done, None)
        link = self.links.get(actor)
        if link is None:
            link = self.links[actor] = Link(self.server, actor)
        link.waiting[op_id] = (op, done)
        data = protocol.request(op_id, op, args)
        cut = self.faults and self.rng.random() < 0.02
        if cut:
            data = data[:self.rng.randrange(len(data))]
            self.counts["cut_requests"] += 1
        link.up_at = max(link.up_at, self.time + self.delay())
        self.sent += 1
        self.flying_nacks += op == "nack"
        self.at(link.up_at - self.time, self.arrive, link, data, cut, self.sent, op == "nack")
        self.at(TIMEOUT, self.timeout, link, op_id)

    def arrive(self, link: Link, data: bytes, cut: bool, number: int, nack: bool) -> None:
        self.flying_nacks -= nack
        if link.server is not self.server or link.conn not in self.server.conns:
            return
        if number < self.arrived:
            self.counts["reordered"] += 1
        self.arrived = max(self.arrived, number)
        self.counts["late_requests"] += not link.open
        link.conn.inbuf += data
        if cut:
            self.counts["partial_requests"] += len(data) > 0
            self.server.close(link.conn)
            self.lose(link)

    def to_client(self, link: Link, data: bytes) -> None:
        cut = self.faults and self.rng.random() < 0.02
        if cut:
            data = data[:self.rng.randrange(len(data))]
            self.counts["cut_replies"] += 1
            self.server.close(link.conn)
        link.down_at = max(link.down_at, self.time + self.delay())
        self.at(link.down_at - self.time, self.receive, link, data, cut)

    def receive(self, link: Link, data: bytes, cut: bool) -> None:
        if not link.open:
            return
        link.inbuf += data
        while got := protocol.parse(link.inbuf, protocol.MAX_REPLY):
            header, payload, size = got
            del link.inbuf[:size]
            op_id = header["id"]
            assert op_id == next(iter(link.waiting)), f"reply {op_id} out of request order"
            op, done = link.waiting.pop(op_id)
            reply = protocol.reply_value(op, header, payload)
            self.counts["busy"] += reply[0] == "BUSY"
            self.history.append(("ok", self.wall(), op_id, reply))
            self.at(1, done, reply)
        if cut:
            self.counts["partial_replies"] += len(link.inbuf) > 0
            self.lose(link)

    def timeout(self, link: Link, op_id: int) -> None:
        """No reply in TIMEOUT: close the connection. The server sees the close after the requests on the way."""
        if link.open and op_id in link.waiting:
            self.counts["timeouts"] += 1
            self.lose(link)
            # After the requests on the way, and after the server's next iteration ran them, as a real server reads
            # the bytes before it sees the close.
            self.at(max(link.up_at - self.time, 0) + 6, self.server_close, link)

    def server_close(self, link: Link) -> None:
        if link.server is self.server and link.conn in self.server.conns:
            self.server.close(link.conn)

    def lose(self, link: Link) -> None:
        """The client's end is closed: every request without a reply has an unknown outcome."""
        link.open = False
        if self.links.get(link.actor) is link:
            del self.links[link.actor]
        for op_id, (_, done) in link.waiting.items():
            self.history.append(("unknown", self.wall(), op_id))
            self.counts["lost"] += 1
            self.at(1, done, None)
        link.waiting = {}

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
                    self.call(("producer", p), "enqueue", (b"job " + key, key), lambda reply: None)
                self.at(self.rng.randint(1, 50), self.produce, p, i + 1, n)
            else:  # BUSY, refused or lost
                self.at(self.rng.randint(10, 200), self.produce, p, i, n)
        self.call(("producer", p), "enqueue", (b"job " + key, key), done)

    def work(self, w: int) -> None:
        lease_ms = self.rng.choice([100, 300, 1000])
        self.call(("worker", w), "lease", (self.rng.randint(1, 3), lease_ms),
                  lambda reply: self.leased(w, reply, lease_ms))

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
            self.at(took, self.finish, w, op, job_id, attempt)
            busy = max(busy, took)
        self.at(busy + self.rng.randint(1, 50), self.work, w)

    def finish(self, w: int, op: str, job_id: int, attempt: int) -> None:
        """ack or nack, retried until a definite reply (safe, DESIGN.md 6)."""
        def done(reply):
            if reply is None:
                self.at(self.rng.randint(10, 200), self.finish, w, op, job_id, attempt)
                return
            self.waiting -= 1
            if self.faults and self.rng.random() < 0.05:
                self.counts["dup_finishes"] += 1
                self.call(("worker", w), op, (job_id, attempt), lambda reply: None)
        self.call(("worker", w), op, (job_id, attempt), done)

    def operate(self) -> None:
        """List the dead jobs and drop about half of them, so dead jobs cannot fill max_jobs for good."""
        def listed(reply):
            for job_id, _ in reply[1] if reply else []:
                if self.rng.random() < 0.5:
                    self.waiting += 1
                    self.drop(job_id)
            self.at(self.rng.randint(100, 1000), self.operate)
        self.call("operator", "dead_list", (), listed)

    def drop(self, job_id: int) -> None:
        def done(reply):
            if reply is None:
                self.at(self.rng.randint(10, 200), self.drop, job_id)
            else:
                self.waiting -= 1
        self.call("operator", "dead_drop", (job_id,), done)

    # The run.

    def drain(self) -> None:
        self.faults = False
        self.limit = self.time + 600_000
        self.at(100, self.check_drained)

    def check_drained(self) -> None:
        """Once every job is acked, dropped or dead, every client has its answer and the server holds no connection
        whose client end is closed, list the dead jobs last. A leaked connection never drains."""
        assert self.time < self.limit, f"the queue did not drain in {self.limit} ms"
        if (self.up and not self.producing and not self.waiting
                and all(job.state == DEAD for job in self.engine.state.jobs.values())
                and {conn for conn in self.server.conns if not conn.replica}
                <= {link.conn for link in self.links.values() if link.server is self.server}):
            self.call("operator", "dead_list", (), self.end)
        else:
            self.at(100, self.check_drained)

    def end(self, reply) -> None:
        if reply is None:  # lost behind a request sent before the drain, which timed out
            return self.at(100, self.check_drained)
        self.finished = True


def run(seed: int, full: bool = False, cls=Sim) -> Sim:
    sim = cls(seed, full)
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
