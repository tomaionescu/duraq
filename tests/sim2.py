"""SIM2: the simulation of sim.py with two nodes, a leader and a follower (DESIGN.md 13 and 11.6, G14).

The clients, their network and the faults of sim.py stay. Each node has its own SimDisk. The follower runs
duraq.replica.Follower; its connection to the leader goes through the simulated network with the same delays, and
partitions cut it and refuse new connections for 0.1 to 3 s. Either node crashes, also inside a write, a snapshot
install, a promote and recovery. The operator: when the leader crashes, and the follower's directory has no UNSYNCED
and its epoch is the one the last promote printed (the README's rule), in half the cases it fails over: it stops the
follower, runs promote on its disk, starts it as the leader, and starts the old leader as its follower. When the
leader waits for a follower that is away, it sometimes promotes the leader, which then replies alone. It never
promotes both nodes. Clients reach only the node the operator names as the leader.

Checks, besides H1 to H9 on the history and G5 at each start of either node:
G14   a paired leader releases a reply only if its records are on the other node's disk, and a promoted node holds
      every record that a released reply covered;
end   both nodes hold the same canonical state at the same LSN.

    python tests/sim2.py FIRST END    runs seeds FIRST to END - 1 with the checker, prints failures and totals
"""

import sys
from collections import Counter, deque

from duraq import replica
from duraq.engine import Engine, open_engine
from duraq.server import Server
from duraq.state import State
from checker import check
from sim import Sim, run
from simdisk import Crash, SimDisk

READS = Counter()  # batches read from segments for a follower that lags, over all runs
_read_from = replica.read_from


def _counted(disk, lsn, limit, cursor=None):
    found = _read_from(disk, lsn, limit, cursor)
    READS["catchups"] += limit > 1 and found is not None
    return found


replica.read_from = _counted


class Node:
    def __init__(self, i: int) -> None:
        self.i, self.disk = i, SimDisk()
        self.log: list = []  # (rtype, payload) of each record whose sync returned; record i has LSN i + 1
        self.unsure: list = []  # the records of a write that a crash interrupted
        self.install: list | None = None  # the log a snapshot install would give, until a start succeeds
        self.up, self.role, self.leads = False, "", 0  # leads: the node a follower connects to
        self.engine = self.server = self.follower = self.pipe = None


class Pipe:
    """A follower's connection to its leader."""

    def __init__(self, follower: Node, leader: Node) -> None:
        self.follower, self.leader, self.conn = follower, leader, leader.server.connect()
        self.open, self.up_at, self.down_at = True, 0, 0


class Held(deque):
    """conn.held of a leader's connection: each released reply passes its gate to the simulation's check."""

    def __init__(self, sim, node: Node) -> None:
        super().__init__()
        self.sim, self.node = sim, node

    def popleft(self):
        item = super().popleft()
        self.sim.released(self.node, item[0])
        return item


class Sim2(Sim):
    def __init__(self, seed: int, full: bool = False) -> None:
        self.nodes, self.pipes = [Node(0), Node(1)], []
        self.covered: tuple[list, int] = ([], 0)  # (a log, n): its first n records are covered by released replies
        self.epoch = self.healed_at = 0  # the epoch the operator knows; partitions refuse connections until then
        super().__init__(seed, full)

    def start_server(self) -> None:  # called once, by Sim.__init__
        self.counts.update(dict.fromkeys(("failovers", "alone_promotes", "promote_crashes", "partitions",
                                          "follower_crashes", "receive_crashes", "installs", "paired_releases"), 0))
        self.nodes[1].leads = 0
        self.start(self.nodes[0], "leader")
        self.start(self.nodes[1], "follower")
        self.at(self.rng.randint(500, 5000), self.partition)
        self.at(self.rng.randint(200, 3000), self.crash_follower)
        self.at(self.rng.randint(200, 1000), self.operate_nodes)

    def step(self) -> None:  # sim.run schedules it; each leader has its own loop, step_node
        pass

    # The nodes.

    def start(self, node: Node, role: str) -> None:
        if self.faults and self.rng.random() < 0.3:  # crash inside recovery
            node.disk.crash_at = node.disk.ops + self.rng.randint(0, 3)
            try:
                replica.Follower(node.disk, self.cfg, print) if role == "follower" else open_engine(node.disk, self.cfg)
            except Crash:
                self.counts["recovery_crashes"] += 1
            node.disk = node.disk.crash_random(self.rng)
        node.role, node.up, ops = role, True, node.disk.ops
        if role == "follower":
            node.follower = replica.Follower(node.disk, self.cfg, lambda data: self.send_up(node, data))
            self.recovered(node, node.follower.engine)
            self.counts["recovery_repairs"] += node.disk.ops > ops + 2
            write, install = node.follower.write, node.follower.install

            def logged_write(raw):
                node.unsure = [record for _, records in raw for record in records]
                write(raw)
                node.log += node.unsure  # in place: self.covered may hold this list, and its prefix stays
                node.unsure = []

            def logged_install(data, lsn):
                node.install = node.pipe.leader.log[:lsn]
                self.counts["installs"] += 1
                install(data, lsn)
                node.log, node.install = node.install, None
            node.follower.write, node.follower.install = logged_write, logged_install
            return self.at(1, self.connect, node)
        node.engine = open_engine(node.disk, self.cfg)
        self.recovered(node, node.engine)
        self.counts["recovery_repairs"] += node.disk.ops > ops + 2
        node.engine.commit = lambda: self.commit(node)
        node.server = Server(node.engine, *self.batch)
        connect = node.server.connect

        def held():
            conn = connect()
            conn.held = Held(self, node)
            return conn
        node.server.connect = held
        self.leader, self.server, self.engine, self.up = node, node.server, node.engine, True
        self.at(1, self.step_node, node, node.server)

    def recovered(self, node: Node, engine: Engine) -> None:
        """G5 at each start: the recovered state is a full replay of the node's synced records. A follower whose
        snapshot install a crash interrupted may also come back empty, with a prefix, or with the new snapshot."""
        lsn, full = engine.wal.last_lsn, node.log + node.unsure
        assert node.install is not None or len(node.log) <= lsn <= len(full), f"node {node.i} recovered to LSN {lsn}"
        for log in [full[:lsn]] + ([node.install] if node.install and len(node.install) == lsn else []):
            state = State()
            for i, (rtype, payload) in enumerate(log, 1):
                state.apply(i, rtype, payload)
            if state.encode(lsn) == engine.state.encode(lsn):
                break
        else:
            raise AssertionError(f"G5: the state node {node.i} recovered at LSN {lsn} is not the full replay")
        node.log, node.unsure, node.install = log, [], None

    def commit(self, node: Node) -> int:
        wal = node.engine.wal
        node.unsure, segment = list(wal.pending), wal.segment
        durable = Engine.commit(node.engine)
        node.log += node.unsure
        node.unsure = []
        self.counts["rolls"] += wal.segment != segment
        self.counts["compactions"] += wal.segment != segment and wal.sealed == 0
        return durable

    def released(self, node: Node, gate: int) -> None:
        """G14, first half: a paired leader's reply covers records that are on the other node's disk too."""
        if node.engine.state.paired and gate:
            other = self.nodes[1 - node.i]
            self.counts["paired_releases"] += 1
            assert len(other.log) >= gate and other.log[gate - 1] == node.log[gate - 1], \
                f"G14: node {node.i} released a reply at LSN {gate}; node {other.i} holds {len(other.log)} records"
        if gate > self.covered[1]:
            self.covered = (node.log, gate)

    def step_node(self, node: Node, server: Server) -> None:
        """One loop iteration of a leader, as Sim.step does it, then its output to clients and to the follower."""
        if not node.up or node.server is not server:
            return
        crash = self.faults and self.rng.random() < 0.02
        if crash:
            node.disk.crash_at = node.disk.ops + self.rng.choice([0, 1, 2, self.rng.randint(3, 12)])
        try:
            server.iterate(self.wall(), self.time)
        except Crash:
            pass
        if crash:
            return self.crash(node)
        self.counts["batch_limited"] += server.full
        for link in list(self.links.values()):
            if link.server is server and link.conn.out:
                self.to_client(link, bytes(link.conn.out))
                link.conn.out.clear()
        for pipe in self.pipes:
            if pipe.leader is node and pipe.open and pipe.conn in server.conns and (pipe.conn.out or pipe.conn.closing):
                self.send_down(pipe)
        self.at(self.rng.randint(1, 5), self.step_node, node, server)

    def crash(self, node: Node) -> None:
        if node.role == "leader":
            self.counts["crashes"] += 1
            self.counts["crashes_unsynced"] += node.engine.wal.last_lsn > node.engine.wal.durable_lsn
            self.history.append(("crash", self.wall()))
            self.stop(node)
            self.at(self.rng.randint(1, 100), self.restart_leader, node)
        else:
            self.counts["follower_crashes"] += 1
            self.stop(node)
            self.at(self.rng.randint(1, 100), self.start, node, "follower")
        node.disk = node.disk.crash_random(self.rng)

    def stop(self, node: Node) -> None:
        """The process ends: every connection to it is lost."""
        node.up = False
        for link in list(self.links.values()):
            if node.server and link.server is node.server:
                self.lose(link)
        for pipe in self.pipes:
            if node in (pipe.leader, pipe.follower):
                self.cut(pipe, linger=node is pipe.follower)
        if node is self.leader:
            self.up, self.server = False, None

    def restart_leader(self, node: Node) -> None:
        other = self.nodes[1 - node.i]
        if (self.faults and self.rng.random() < 0.5 and other.up and other.role == "follower"
                and replica.UNSYNCED not in other.disk.names() and other.follower.engine.state.epoch == self.epoch):
            self.counts["failovers"] += 1
            self.stop(other)
            node.leads = other.i
            self.promote(other)
            self.start(node, "follower")
        else:
            self.start(node, "leader")

    def promote(self, node: Node) -> None:
        """The operator runs promote on a stopped node's disk (which may crash), then starts it as the leader."""
        if self.faults and self.rng.random() < 0.2:
            node.disk.crash_at = node.disk.ops + self.rng.randint(0, 8)
        try:
            assert replica.UNSYNCED not in node.disk.names(), f"node {node.i} is not in sync"
            node.engine = open_engine(node.disk, self.cfg)
            self.recovered(node, node.engine)
            node.engine.commit = lambda: self.commit(node)
            node.engine.promote()
            node.engine.commit()
        except Crash:
            self.counts["promote_crashes"] += 1
            node.disk = node.disk.crash_random(self.rng)
            return self.at(self.rng.randint(1, 100), self.promote, node)
        node.disk.crash_at = None
        log, n = self.covered
        assert node.log[:n] == log[:n], f"G14: promoted node {node.i} lacks records that replies covered"
        self.epoch = node.engine.state.epoch
        self.start(node, "leader")

    def operate_nodes(self) -> None:
        """The leader waits for a follower that is away: sometimes promote it, so that it replies alone."""
        node = self.leader
        if self.faults and node.up and node.role == "leader" and node.engine.state.paired and not node.server.follower \
                and self.rng.random() < 0.3:
            self.counts["alone_promotes"] += 1
            self.stop(node)
            self.promote(node)
        if self.faults:
            self.at(self.rng.randint(200, 1000), self.operate_nodes)

    def crash_follower(self) -> None:
        node = self.nodes[1 - self.leader.i]
        if self.faults and node.up and node.role == "follower" and self.rng.random() < 0.5:
            self.crash(node)
        if self.faults:
            self.at(self.rng.randint(200, 3000), self.crash_follower)

    # The replication network.

    def connect(self, node: Node) -> None:
        if not node.up or node.role != "follower" or node.pipe:
            return
        leader = self.nodes[node.leads]
        if self.time < self.healed_at or not leader.up or leader.role != "leader":
            return self.at(100, self.connect, node)
        self.pipes = [pipe for pipe in self.pipes if pipe.open]
        node.pipe = Pipe(node, leader)
        self.pipes.append(node.pipe)
        self.send_up(node, node.follower.hello())

    def send_up(self, node: Node, data: bytes) -> None:
        """The Follower's send: the bytes go on the network at once."""
        pipe = node.pipe
        if pipe and pipe.open:
            pipe.up_at = max(pipe.up_at, self.time + self.delay())
            self.at(pipe.up_at - self.time, self.arrive_up, pipe, data)

    def arrive_up(self, pipe: Pipe, data: bytes) -> None:
        if pipe.leader.up and pipe.conn in pipe.leader.server.conns:
            pipe.conn.inbuf += data

    def send_down(self, pipe: Pipe) -> None:
        data, closing = bytes(pipe.conn.out), pipe.conn.closing
        pipe.conn.out.clear()
        if closing:
            pipe.leader.server.close(pipe.conn)
        pipe.down_at = max(pipe.down_at, self.time + self.delay())
        self.at(pipe.down_at - self.time, self.arrive_down, pipe, data, closing)

    def arrive_down(self, pipe: Pipe, data: bytes, closing: bool) -> None:
        node = pipe.follower
        if not pipe.open:
            return
        crash = self.faults and self.rng.random() < 0.02
        if crash:
            node.disk.crash_at = node.disk.ops + self.rng.choice([0, 1, 2, self.rng.randint(3, 12)])
        try:
            node.follower.receive(data)
        except Crash:
            crash = True
            self.counts["receive_crashes"] += 1
        if crash:
            return self.crash(node)
        if closing:
            self.cut(pipe)

    def cut(self, pipe: Pipe, linger: bool = False) -> None:
        """Close both ends. linger: the follower's process ended, and the bytes it sent still reach the leader."""
        if not pipe.open:
            return
        pipe.open = False
        if linger:
            self.at(max(pipe.up_at - self.time, 0) + 1, self.close_up, pipe)
        else:
            self.close_up(pipe)
        node = pipe.follower
        if node.pipe is pipe:
            node.pipe = None
            if node.up:
                self.at(self.rng.randint(1, 100), self.connect, node)

    def close_up(self, pipe: Pipe) -> None:
        if pipe.conn in pipe.leader.server.conns:
            pipe.leader.server.close(pipe.conn)

    def partition(self) -> None:
        if self.faults:
            self.counts["partitions"] += 1
            self.healed_at = self.time + self.rng.randint(100, 3000)
            for pipe in list(self.pipes):
                self.cut(pipe)
            self.at(self.rng.randint(500, 5000), self.partition)

    # The end.

    def end(self, reply) -> None:
        if reply is None:
            return self.at(100, self.check_drained)
        self.at(1, self.settle)

    def settle(self) -> None:
        """Once the follower has caught up, both nodes hold the same canonical state at the same LSN."""
        assert self.time < self.limit, "the follower did not catch up"
        node, other = self.leader, self.nodes[1 - self.leader.i]
        wal = node.engine.wal
        if node.up and other.up and other.role == "follower" and not wal.pending \
                and other.follower.engine.wal.durable_lsn == wal.durable_lsn:
            lsn = wal.durable_lsn
            assert other.follower.engine.state.encode(lsn) == node.engine.state.encode(lsn), \
                f"the canonical bytes of the two nodes differ at LSN {lsn}"
            self.finished = True
        else:
            self.at(100, self.settle)


# Each must happen in the seeds of test_sim2_seeds.
FAULTS = ("crashes", "crashes_unsynced", "follower_crashes", "receive_crashes", "recovery_crashes", "recovery_repairs",
          "failovers", "alone_promotes", "promote_crashes", "partitions", "installs", "catchups", "paired_releases",
          "compactions", "timeouts", "jumps_back")


def run2(seed: int) -> Sim2:
    reads = READS["catchups"]
    sim = run(seed, cls=Sim2)
    sim.counts["catchups"] = READS["catchups"] - reads
    return sim


def main(first: int, end: int) -> int:
    """Run seeds first..end-1 with the checker; print each failure and the totals."""
    totals, failed = Counter(), 0
    for seed in range(first, end):
        try:
            sim = run2(seed)
            bad = check(sim.history, sim.cfg)
            totals.update(sim.counts)
        except Exception as e:
            bad = [repr(e)]
        if bad:
            failed += 1
            print(f"seed {seed}: {bad[:3]}", flush=True)
    print(f"SIM2: seeds {first} to {end - 1}, {failed} failed, {dict(totals)}")
    return 1 if failed or not all(totals[name] for name in FAULTS) else 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), int(sys.argv[2])))
