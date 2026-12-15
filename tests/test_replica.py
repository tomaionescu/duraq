"""Replication (DESIGN.md 13 and 11.6): frames, the follower's apply path, the gate, epochs, promote, DIVERGED,
catch-up. A leader's Server and a Follower run in one process on SimDisks, joined by a pipe without delay."""

import contextlib
import pathlib
import selectors
import socket
import struct
import subprocess
import sys
import time

import pytest

from duraq import protocol, replica
from duraq import server as server_mod
from duraq.__main__ import main
from duraq.engine import Config, open_engine
from duraq.recovery import compact
from duraq.replica import UNSYNCED, Diverged, Follower, Stale
from duraq.server import Server
from duraq.state import R_EPOCH, State
from duraq.wal import Corruption, encode_batch
from simdisk import Crash, SimDisk

CFG = Config(segment_bytes=400)
ROOT = pathlib.Path(__file__).resolve().parent.parent


class Pair:
    def __init__(self, leader: SimDisk, follower: SimDisk, cfg: Config = CFG) -> None:
        self.server = Server(open_engine(leader, cfg))
        self.client, self.pipe = self.server.connect(), self.server.connect()
        self.follower = Follower(follower, cfg, self.pipe.inbuf.extend)
        self.pipe.inbuf += self.follower.hello()
        self.now = 1000

    def spin(self, rounds: int = 4) -> None:
        for _ in range(rounds):
            self.server.iterate(self.now)
            if self.pipe.out:
                data = bytes(self.pipe.out)
                self.pipe.out.clear()
                self.follower.receive(data)

    def call(self, op: str, *args):
        """The reply, or None if the leader holds it."""
        self.client.inbuf += protocol.request(0, op, args)
        self.spin()
        got = protocol.parse(self.client.out, protocol.MAX_REPLY)
        if got:
            del self.client.out[:got[2]]
            return protocol.reply_value(op, got[0], got[1])


def alone(disk: SimDisk, *keys: bytes) -> None:
    """Run promote on a stopped node, start it as a leader without a follower, and enqueue one job per key."""
    engine = open_engine(disk, CFG)
    engine.promote()
    engine.commit()
    server = Server(engine)
    conn = server.connect()
    for key in keys:
        conn.inbuf += protocol.request(0, "enqueue", (b"job " + key, key))
        server.iterate(1000)
        assert protocol.reply_value("enqueue", *protocol.parse(conn.out, 1 << 20)[:2])[0] == "OK"
        conn.out.clear()


def recovered(disk: SimDisk) -> State:
    return open_engine(disk, CFG).state


def test_epoch_record_and_snapshot():
    state = State()
    state.apply(1, R_EPOCH, b"\x01\0\0\0\x01")
    assert (state.epoch, state.paired, state.epoch_lsn) == (1, True, 1)
    decoded = State()
    assert decoded.decode(state.encode(1), "s") == 1 and (decoded.epoch, decoded.paired) == (1, True)
    with pytest.raises(Exception, match="epoch 0 after epoch 1"):
        state.apply(2, R_EPOCH, b"\0\0\0\0\0")
    with pytest.raises(Exception, match="unknown record type 8"):
        state.apply(2, 8, b"")


def test_the_follower_holds_the_leaders_batches_byte_for_byte_and_the_same_state():
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    for i in range(40):
        assert p.call("enqueue", b"x" * 30, str(i).encode())[0] == "OK"
    lsn = p.server.engine.wal.durable_lsn
    assert p.follower.engine.wal.durable_lsn == lsn and p.follower.synced and UNSYNCED not in b.names()
    assert list(replica.batches(b, 0)) == list(replica.batches(a, 0))
    assert recovered(b).encode(lsn) == p.server.engine.state.encode(lsn)


def test_a_paired_leader_replies_only_once_the_follower_has_synced():
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK" and p.server.engine.state.paired
    p.server.close(p.pipe)  # the follower is away
    assert p.call("enqueue", b"two", b"2") is None
    p.pipe = p.server.connect()
    p.follower.send = p.pipe.inbuf.extend
    p.pipe.inbuf += p.follower.hello()
    p.spin()
    assert protocol.reply_value("enqueue", *protocol.parse(p.client.out, 1 << 20)[:2]) == ("OK", 2 + 1)


def test_the_follower_applies_and_acks_nothing_before_its_sync():
    b = SimDisk()
    p = Pair(SimDisk(), b)
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    b.fail_sync_at = b.syncs
    with pytest.raises(OSError):
        p.call("enqueue", b"two", b"2")
    assert b"2" not in p.follower.engine.state.keys and not p.pipe.inbuf


def test_the_follower_refuses_bytes_a_leader_does_not_send():
    follower = Follower(SimDisk(), CFG, lambda data: None)
    with pytest.raises(ValueError, match="not the batch at LSN 1"):
        follower.receive(protocol.frame({"op": "batch"}, encode_batch(2, [(1, b"x")])))
    with pytest.raises(ValueError, match="not the batch at LSN 1"):  # a batch with trailing bytes
        follower.receive(protocol.frame({"op": "batch"}, encode_batch(1, [(1, b"x")]) + b"\0"))
    with pytest.raises(ValueError, match="unexpected frame"):
        follower.receive(protocol.frame({"op": "enqueue"}))
    assert follower.engine.wal.durable_lsn == 0


def test_a_follower_answers_not_leader_and_runs_nothing():
    disk = SimDisk()
    server = Server(Follower(disk, CFG, print).engine, leader="10.0.0.1:7711")
    conn = server.connect()
    conn.inbuf += protocol.request(5, "enqueue", (b"job", b"k"))
    server.iterate(1000)
    assert protocol.parse(conn.out, 1 << 20)[0] == {"id": 5, "status": "NOT_LEADER", "value": "10.0.0.1:7711"}
    assert server.engine.wal.last_lsn == 0


def test_catch_up_from_segments_then_from_a_snapshot(monkeypatch):
    installs = []
    monkeypatch.setattr(Follower, "install", lambda self, data, lsn, install=Follower.install: (
        installs.append(lsn), install(self, data, lsn)))
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b, Config(segment_bytes=100_000))
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    p.server.close(p.pipe)
    for i in range(30):  # written but held: the follower is away
        p.client.inbuf += protocol.request(0, "enqueue", (b"job", str(i).encode()))
        p.spin(1)
    lsn = p.server.engine.wal.durable_lsn
    p = Pair(a, b, Config(segment_bytes=100_000))  # both restart; the follower catches up from the segments
    p.spin()
    assert p.follower.engine.wal.durable_lsn == lsn and not installs
    p.server.close(p.pipe)
    for i in range(30, 60):
        p.client.inbuf += protocol.request(0, "enqueue", (b"job", str(i).encode()))
        p.spin(1)
    p.server.engine.cfg.segment_bytes = 100  # the leader rolls and compacts past the follower
    p.client.inbuf += protocol.request(0, "enqueue", (b"job", b"last"))
    p.spin(1)
    lsn = p.server.engine.wal.durable_lsn
    p = Pair(a, b)
    p.spin()
    assert installs == [lsn] and recovered(b).encode(lsn) == recovered(a).encode(lsn)


def test_a_follower_leaves_sync_when_its_leader_is_promoted():
    """The follower stays up while its leader restarts after a promote and acknowledges a job alone. Once the
    follower has the new epoch's first record, and before it has that job, promote must refuse it."""
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    assert p.call("enqueue", b"one", b"1")[0] == "OK" and p.follower.synced
    alone(a, b"2")
    server = Server(open_engine(a, CFG))
    pipe = server.connect()
    p.follower.send = pipe.inbuf.extend
    pipe.inbuf += p.follower.hello()
    server.iterate(1000)
    welcome, size = protocol.parse(pipe.out, 1 << 20)[0], protocol.parse(pipe.out, 1 << 20)[2]
    first = protocol.parse(pipe.out[size:], 1 << 20)  # the batch of the new epoch's EPOCH record, without job 2
    p.follower.receive(bytes(pipe.out[:size + first[2]]))
    assert welcome["op"] == "welcome" and p.follower.engine.state.epoch == 1 and b"2" not in p.follower.engine.state.keys
    assert UNSYNCED in b.names(), "G14: promote would accept a follower that lacks a job its leader acknowledged"


def test_promote_on_both_nodes_is_reported_as_diverged(capsys):
    """The one rule the operator must keep (DESIGN.md 13). Broken, it is found at the next contact."""
    a, b = SimDisk(), SimDisk()
    assert Pair(a, b).call("enqueue", b"one", b"1")[0] == "OK"
    alone(a, b"a")
    alone(b, b"b")
    p = Pair(a, b)  # b follows a again
    with pytest.raises(Diverged):
        p.spin()
    assert "DIVERGED" in capsys.readouterr().err  # stderr, like every diagnostic: stdout may be a closed pipe
    assert b"b" in recovered(b).keys  # nothing was wiped: the operator decides


def test_a_promoted_node_refuses_to_follow_an_older_leader():
    """Failover to b, which acknowledges a job alone. Then the operator starts a again as a leader without a promote,
    and b as its follower. a must stop (it is stale), and b must keep its log."""
    a, b = SimDisk(), SimDisk()
    assert Pair(a, b).call("enqueue", b"one", b"1")[0] == "OK"
    alone(b, b"2")
    with contextlib.suppress(Stale):
        Pair(a, b).spin()
    assert b"2" in recovered(b).keys, "G14: the promoted node lost a job it acknowledged"
    with pytest.raises(Stale, match="restart this node with --follow"):
        Pair(a, b).spin()


def test_promote_refuses_a_follower_out_of_sync(tmp_path, capsys):
    (tmp_path / UNSYNCED).touch()
    assert main(["promote", "--dir", str(tmp_path)]) == 1
    # In a subprocess with a timeout: if the refusal breaks, the server would serve inside pytest and never return.
    served = subprocess.run([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--port", "0"],
                            capture_output=True, text=True, timeout=10, cwd=ROOT)
    assert served.returncode == 2 and "start it with --follow" in served.stderr
    with pytest.raises(SystemExit, match="2"):
        main(["serve", "--dir", str(tmp_path), "--port", "0", "--follow", "nohost"])
    assert "--follow must be HOST:PORT" in capsys.readouterr().err
    (tmp_path / UNSYNCED).unlink()
    assert main(["promote", "--dir", str(tmp_path)]) == 0
    assert main(["promote", "--dir", str(tmp_path)]) == 0
    assert "promoted to epoch 2 at LSN 2" in capsys.readouterr().out


def test_two_hellos_in_one_iteration_send_no_unsynced_pairing():
    """The same follower connects twice before the leader runs. A snapshot for the second hello must not carry the
    EPOCH(paired=1) record of the first, which is not synced yet: if the leader then crashes and replies alone, the
    follower must still refuse promote."""
    a, b = SimDisk(), SimDisk()
    server = Server(open_engine(a, Config(segment_bytes=200)))
    client = server.connect()
    for i in range(12):  # rolls and compacts: a new follower gets a snapshot
        client.inbuf += protocol.request(i, "enqueue", (b"x" * 40, str(i).encode()))
        server.iterate(1000)
    follower = Follower(b, CFG, lambda data: None)
    c1, c2 = server.connect(), server.connect()
    c1.inbuf += follower.hello()
    c1.closing = True  # it reconnected: the first connection's end came with the second hello
    c2.inbuf += follower.hello()
    server.iterate(1000)
    follower.receive(bytes(c2.out))
    assert not open_engine(a.crash_random(__import__("random").Random(0)), CFG).state.paired  # the crash
    assert UNSYNCED in b.names(), "G14: promote would accept a follower whose leader replies alone"


def test_the_follower_leaves_sync_before_it_writes_a_newer_epoch():
    """The welcome of a leader in a newer epoch creates UNSYNCED before the first batch is written, so no crash
    leaves a directory at the new epoch, without UNSYNCED, that lacks a job the leader acknowledged alone."""
    def setup():
        a, b = SimDisk(), SimDisk()
        p = Pair(a, b)
        assert p.call("enqueue", b"one", b"1")[0] == "OK" and p.follower.synced
        alone(a, b"2")
        server = Server(open_engine(a, CFG))
        pipe = server.connect()
        p.follower.send = pipe.inbuf.extend
        pipe.inbuf += p.follower.hello()
        server.iterate(1000)
        size = protocol.parse(pipe.out, 1 << 20)[2]
        return p.follower, b, bytes(pipe.out[:size + protocol.parse(pipe.out[size:], 1 << 20)[2]])
    follower, b, data = setup()
    ops = b.ops
    follower.receive(data)
    for k in range(b.ops - ops):
        follower, b, data = setup()
        b.crash_at = b.ops + k
        with contextlib.suppress(Crash):
            follower.receive(data)
        for label, state in b.crash_states(subsets=True):  # at epoch 0 the operator rule refuses it (README)
            got = recovered(state)
            assert UNSYNCED in state.names() or got.epoch == 0 or b"2" in got.keys, f"crash at op {k}: {label}"


def test_inspect_and_promote_print_the_epoch(tmp_path, capsys):
    """The operator compares the follower's epoch with the one the last promote printed (README, failover)."""
    assert main(["promote", "--dir", str(tmp_path)]) == 0
    assert "promoted to epoch 1 at LSN 1 (from epoch 0)" in capsys.readouterr().out
    assert main(["inspect", "--dir", str(tmp_path)]) == 0
    assert "epoch 1, paired 0" in capsys.readouterr().out


def double_promote(compacted_at_follower: bool) -> tuple[SimDisk, SimDisk]:
    """Both nodes promoted from epoch 0; b's last batch is one a cannot compare: a compacted at it, or b's log ends
    with its snapshot."""
    a, b = SimDisk(), SimDisk()
    assert Pair(a, b).call("enqueue", b"one", b"1")[0] == "OK"
    alone(b, b"b")
    if compacted_at_follower:
        alone(a, b"a1", b"a2", b"a3")
        engine = open_engine(b, CFG)
        engine.wal.roll()
        compact(b, engine.state, engine.wal)
    else:
        alone(a, b"a")
        engine = open_engine(a, CFG)
        engine.wal.roll()
        compact(a, engine.state, engine.wal)
        server = Server(engine)
        conn = server.connect()
        for i in range(3):
            conn.inbuf += protocol.request(i, "enqueue", (b"more", f"m{i}".encode()))
            server.iterate(1000)
    return a, b


@pytest.mark.parametrize("compacted_at_follower", [False, True])
def test_a_follower_whose_last_batch_cannot_be_compared_gets_a_snapshot(compacted_at_follower):
    a, b = double_promote(compacted_at_follower)
    p = Pair(a, b)
    with contextlib.suppress(Diverged):
        p.spin(8)
    lsn = p.follower.engine.wal.durable_lsn
    assert recovered(b).encode(lsn) == recovered(a).encode(lsn), "the follower mixes two histories"


def test_the_leader_sends_a_heartbeat_on_an_idle_link():
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK" and not p.pipe.out
    p.server.iterate(1000 + replica.BEAT_MS)
    assert protocol.parse(p.pipe.out, 1 << 20)[0] == {"op": "welcome", "epoch": 0, "target": 2}
    p.follower.receive(bytes(p.pipe.out))
    p.pipe.out.clear()
    p.server.iterate(1001 + replica.BEAT_MS)
    assert not p.pipe.out


def test_a_follower_reconnects_after_silence_and_drops_bad_frames():
    """A half-open link (the leader's host lost power) sends nothing; nor does a leader that sends bad bytes."""
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(5)
    up = server_mod._Upstream(f"127.0.0.1:{listener.getsockname()[1]}", SimDisk(), CFG, selectors.DefaultSelector())
    try:
        now = time.monotonic_ns() // 1_000_000
        up.connect(now)
        first = listener.accept()[0]
        up.connect(now + 3 * replica.BEAT_MS)
        assert up.sock, "still within the silence allowed"
        up.connect(now + 3 * replica.BEAT_MS + 1)
        second = listener.accept()[0]
        second.sendall(struct.pack("<IH", 4, 2) + b"{]")  # a header that is not JSON
        for _ in range(100):
            if not up.sock:
                break
            up.read()
            time.sleep(0.01)
        assert up.sock is None
        first.close()
        second.close()
    finally:
        up.close()
        listener.close()


def test_a_closed_connection_with_held_replies_is_dropped_after_the_stall_time():
    """Its replies wait for a follower that may be gone; keeping it would hold a descriptor per retry."""
    srv = Server(open_engine(SimDisk(), CFG))
    sock, peer = socket.socketpair()
    sock.setblocking(False)
    conn = srv.connect()
    conn.closing = True
    conn.held.append((5, b"reply"))
    socks = {conn: [sock, 0]}
    server_mod._send(conn, srv, selectors.DefaultSelector(), socks, 0)
    server_mod._send(conn, srv, selectors.DefaultSelector(), socks, server_mod.STALL_MS + 1)
    peer.close()
    assert conn not in srv.conns and not socks


def test_a_synced_follower_writes_each_batch_alone():
    """Garbage in an earlier batch of one append, before an intact later one, is corruption to recovery. A follower
    in sync must never refuse to start after a legal crash, so it syncs each batch of a catch-up on its own."""
    def setup():
        a, b = SimDisk(), SimDisk()
        p = Pair(a, b, Config(segment_bytes=1 << 20))
        assert p.call("enqueue", b"first", b"first")[0] == "OK" and p.follower.synced
        p.server.close(p.pipe)  # cut; the follower stays up and in sync
        for i in range(5):
            p.client.inbuf += protocol.request(i, "enqueue", (b"p" * 300, str(i).encode()))
            p.server.iterate(1000)
        pipe = p.server.connect()
        pipe.inbuf += p.follower.hello()
        p.follower.send = pipe.inbuf.extend
        p.server.iterate(1000)
        return p.follower, b, bytes(pipe.out)
    follower, b, data = setup()
    ops = b.ops
    follower.receive(data)
    for k in range(b.ops - ops):
        follower, b, data = setup()
        b.crash_at = b.ops + k
        with contextlib.suppress(Crash):
            follower.receive(data)
        for label, state in b.crash_states():
            Follower(state, CFG, lambda data: None)  # must not raise Corruption


def test_a_paired_leader_without_its_follower_leases_nothing():
    """Its lease reply would wait for the follower, and each lease would use up an attempt that no worker sees."""
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    p.server.close(p.pipe)
    lsn = p.server.engine.wal.last_lsn
    assert p.call("lease", 1, 1000) == ("OK", [])
    assert p.server.engine.wal.last_lsn == lsn


def test_a_snapshot_install_acks_nothing_before_its_sync():
    sent, b, state = [], SimDisk(), State()
    follower = Follower(b, CFG, sent.append)
    state.apply(1, 1, b"\0" * 8 + b"\0" + b"job")
    follower.receive(protocol.frame({"op": "welcome", "epoch": 0, "target": 1}))
    b.fail_sync_at = b.syncs  # the next sync, of the snapshot, fails
    with pytest.raises(OSError):
        follower.receive(protocol.frame({"op": "snapshot", "lsn": 1}, state.encode(1)))
    assert not sent, "G14: the follower acked a snapshot it had not synced"


def test_a_follower_ahead_in_the_same_epoch_is_diverged_not_wiped():
    a, b = SimDisk(), SimDisk()
    assert Pair(a, b).call("enqueue", b"one", b"1")[0] == "OK"
    alone(a, b"a")
    alone(b, b"b", b"c")  # b is ahead of a in the same epoch
    with pytest.raises(Diverged):
        Pair(a, b).spin()
    assert b"c" in recovered(b).keys


def test_a_follower_in_sync_that_does_not_recover_refuses_to_start():
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    for i in range(3):
        assert p.call("enqueue", b"x" * 30, str(i).encode())[0] == "OK"
    seg = [n for n in b.names() if n.startswith("seg-")][0]
    b.flip(seg, 30, 1)  # damage the first batch; later batches are intact
    files = {name: b.read(name) for name in b.names()}
    for _ in range(2):  # a second start (a restart policy) must refuse too, not wipe the only copy
        with pytest.raises(Corruption):
            Follower(b, CFG, lambda data: None)
        assert {name: b.read(name) for name in b.names()} == files


def test_a_follower_two_epochs_behind_gets_a_snapshot():
    """a wrote a record b never got, then b was promoted twice. a's log is not a prefix of b's: no DIVERGED."""
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    p.server.close(p.pipe)
    assert p.call("enqueue", b"x", b"x") is None  # synced on a only, never acknowledged
    alone(b, b"b1")
    alone(b, b"b2")
    q = Pair(b, a)
    q.spin()
    lsn = q.server.engine.wal.durable_lsn
    assert q.follower.engine.wal.durable_lsn == lsn and recovered(a).encode(lsn) == recovered(b).encode(lsn)


def test_a_follower_whose_last_batch_ends_a_sealed_segment_streams(monkeypatch):
    """The follower stops right after a roll that did not compact: its last batch ends a sealed segment."""
    installs = []
    monkeypatch.setattr(Follower, "install", lambda self, data, lsn, install=Follower.install: (
        installs.append(lsn), install(self, data, lsn)))
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    for i in range(40):  # live jobs make the snapshot large, so a later roll does not compact
        assert p.call("enqueue", b"x" * 60, str(i).encode())[0] == "OK"
        segs = [n for n in b.names() if n.startswith("seg-")]
        if len(segs) == 2 and len(b.read(segs[-1])) == 24:
            break
    else:
        raise AssertionError("no roll without a compaction")
    installs.clear()
    p = Pair(a, b)
    assert p.call("enqueue", b"y", b"y")[0] == "OK" and not installs


def test_a_synced_follower_leaves_sync_before_it_installs_a_snapshot():
    """A follower in sync whose leader compacted past it gets a snapshot. A crash inside the install, after the wipe,
    must not leave a directory without UNSYNCED that lacks a job the leader acknowledged: promote would accept it."""
    def setup():
        a, b = SimDisk(), SimDisk()
        p = Pair(a, b, Config(segment_bytes=1 << 20))
        assert p.call("enqueue", b"first", b"first")[0] == "OK" and p.follower.synced
        p.server.close(p.pipe)  # cut; the follower stays up and in sync
        p.server.engine.cfg.segment_bytes = 100  # the leader rolls and compacts past the follower
        for i in range(20):
            p.client.inbuf += protocol.request(i, "enqueue", (b"p", str(i).encode()))
            p.server.iterate(1000)
        pipe = p.server.connect()
        pipe.inbuf += p.follower.hello()
        p.follower.send = pipe.inbuf.extend
        p.server.iterate(1000)
        assert b'"snapshot"' in pipe.out
        return p.follower, b, bytes(pipe.out)
    follower, b, data = setup()
    ops = b.ops
    follower.receive(data)
    for k in range(b.ops - ops):
        follower, b, data = setup()
        b.crash_at = b.ops + k
        with contextlib.suppress(Crash):
            follower.receive(data)
        for label, state in b.crash_states(subsets=True):
            assert UNSYNCED in state.names() or b"first" in recovered(state).keys, f"crash at op {k}: {label}"


def test_a_follower_that_hears_its_leader_keeps_the_link():
    """Bytes from the leader renew the silence timer, so a live link is not closed every 3 s."""
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(5)
    up = server_mod._Upstream(f"127.0.0.1:{listener.getsockname()[1]}", SimDisk(), CFG, selectors.DefaultSelector())
    try:
        now = time.monotonic_ns() // 1_000_000
        up.connect(now - 3 * replica.BEAT_MS)  # the link was opened 3 s ago
        peer, sock = listener.accept()[0], up.sock
        peer.sendall(protocol.frame({"op": "welcome", "epoch": 0, "target": 0}))
        for _ in range(100):  # the leader's welcome arrives now
            up.read()
            if up.follower.target == 0:
                break
            time.sleep(0.01)
        up.connect(now + replica.BEAT_MS)
        assert up.sock is sock, "the follower closed a link on which it had just heard its leader"
        peer.close()
    finally:
        up.close()
        listener.close()


def test_a_paired_leader_whose_follower_stops_acking_leases_nothing():
    """A hung follower keeps its connection open. Each lease would wait for it and use up an attempt that no worker
    sees, until the job is dead. A synced follower acks every heartbeat, so the leader sees it is silent."""
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    p.now += 3 * replica.BEAT_MS
    p.spin()  # a heartbeat, acked
    p.follower.send = lambda data: None  # it hears the leader and acks nothing
    p.now += 3 * replica.BEAT_MS + 1
    lsn = p.server.engine.wal.last_lsn
    assert p.call("lease", 1, 1000) == ("OK", []) and p.server.engine.wal.last_lsn == lsn
    p.follower.send = p.pipe.inbuf.extend
    p.now += replica.BEAT_MS
    p.spin()
    assert p.call("lease", 1, 1000)[1][0][3] == b"one"


def test_a_returning_old_leader_acks_nothing_before_it_installs_the_snapshot():
    """a wrote a record in epoch 0 that b never got; b was promoted. a returns as b's follower, gets a welcome and
    then a snapshot. An ack of its own durable LSN on that welcome would release b's replies before a second disk
    holds their records: a's LSN 3 is not b's LSN 3."""
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    p.server.close(p.pipe)
    assert p.call("enqueue", b"x", b"x") is None  # synced on a only
    alone(b, b"b1")
    server, sent = Server(open_engine(b, CFG)), []
    pipe = server.connect()
    follower = Follower(a, CFG, sent.append)
    pipe.inbuf += follower.hello()
    server.iterate(1000)
    welcome = protocol.parse(pipe.out, 1 << 20)
    assert welcome[0]["op"] == "welcome" and b'"snapshot"' in pipe.out[welcome[2]:]
    follower.receive(bytes(pipe.out[:welcome[2]]))
    assert not sent, "G14: the ack of an older epoch's tail counts as a copy of the leader's records"


def test_a_second_follower_is_refused_while_the_first_acks():
    """Two nodes started with --follow toward one leader. The second must not displace the first: the first would
    then pass promote's check and lack writes that the leader acknowledged on the second's acks."""
    a, b, c = SimDisk(), SimDisk(), SimDisk()
    p = Pair(a, b)
    assert p.call("enqueue", b"one", b"1")[0] == "OK" and p.follower.synced
    other = p.server.connect()
    second = Follower(c, CFG, other.inbuf.extend)
    other.inbuf += second.hello()
    p.spin()
    assert p.server.follower is p.pipe and other.closing and UNSYNCED in c.names()
    p.follower.send = lambda data: None  # the first stops acking
    p.now += 3 * replica.BEAT_MS + 1
    third = p.server.connect()
    third.inbuf += second.hello()
    p.server.iterate(p.now)
    assert p.server.follower is third and p.pipe.closing


@pytest.mark.parametrize("crc", [1 << 32, -1, "0"])
def test_a_hostile_follow_hello_is_dropped_and_the_leader_keeps_serving(crc):
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    bad = p.server.connect()
    bad.inbuf += protocol.frame({"op": "follow", "epoch": 0, "lsn": 1, "first": 1, "crc": crc})
    p.spin()
    assert bad.closing and p.server.follower is p.pipe
    assert p.call("enqueue", b"two", b"2") == ("OK", 3)


def test_a_follower_says_once_what_is_wrong_with_its_leader(capsys):
    """Not silent, and not a line every 100 ms: a leader that cannot be reached, or one that is itself a follower."""
    with socket.create_server(("127.0.0.1", 0)) as gone:
        port = gone.getsockname()[1]  # nothing listens there once it is closed
    up = server_mod._Upstream(f"127.0.0.1:{port}", SimDisk(), CFG, selectors.DefaultSelector())
    for i in range(3):
        up.connect(i * server_mod.WAKE_MS)
    assert capsys.readouterr().err.count("duraq: cannot reach the leader: ") == 1
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(5)
    up = server_mod._Upstream(f"127.0.0.1:{listener.getsockname()[1]}", SimDisk(), CFG, selectors.DefaultSelector())
    try:
        for i in range(3):
            up.connect(i * server_mod.WAKE_MS)
            peer = listener.accept()[0]
            peer.sendall(protocol.frame({"id": None, "status": "NOT_LEADER", "value": "127.0.0.1:1"}))
            for _ in range(100):
                if not up.sock:
                    break
                up.read()
                time.sleep(0.01)
            peer.close()
        assert capsys.readouterr().err.count("NOT_LEADER") == 1
    finally:
        up.close()
        listener.close()


def returning_pair(old_tail):
    """Stop a paired leader after some local writes. Promote its peer, then return as a follower."""
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b)
    assert p.call("enqueue", b"first", b"first")[0] == "OK"
    p.server.close(p.pipe)
    for i in range(old_tail):
        assert p.call("enqueue", b"held", str(i).encode()) is None
    alone(b, b"acknowledged")
    q = Pair(b, a)
    q.server.iterate(q.now)
    return q, a, b


@pytest.mark.parametrize("old_tail", [1, 2, 3])
def test_old_paired_log_cannot_clear_unsynced_on_a_newer_welcome(old_tail):
    """The old leader's tail may end before, at or after the new leader's LSN.
    Until the snapshot arrives, a matching LSN and the old pairing prove nothing."""
    q, a, b = returning_pair(old_tail)
    welcome, _, size = protocol.parse(q.pipe.out, 0)
    assert (welcome["epoch"], welcome["target"]) == (1, 4)
    assert protocol.parse(q.pipe.out[size:], 1 << 20)[0]["op"] == "snapshot"
    q.follower.receive(bytes(q.pipe.out[:size]))
    assert q.follower.engine.wal.durable_lsn == 2 + old_tail
    assert b"acknowledged" not in q.follower.engine.state.keys
    assert not q.pipe.inbuf and not q.follower.synced
    for label, disk in a.crash_states(subsets=True):
        assert UNSYNCED in disk.names(), label
    q.follower.receive(bytes(q.pipe.out[size:-1]))  # all but the last byte
    assert not q.follower.synced and UNSYNCED in a.names()
    q.follower.receive(bytes(q.pipe.out[-1:]))
    q.pipe.out.clear()
    assert b"acknowledged" in q.follower.engine.state.keys
    assert not q.follower.synced and UNSYNCED in a.names()  # new leader hasn't synced the pairing
    q.spin()
    assert q.follower.synced and UNSYNCED not in a.names()
    lsn = q.server.engine.wal.durable_lsn
    assert q.follower.engine.wal.durable_lsn == lsn and recovered(a).encode(lsn) == recovered(b).encode(lsn)


def test_crashes_during_return_never_leave_the_old_tail_marked_ready():
    """Interrupt each disk operation from welcome to pairing. Every ready image must hold the new job."""
    q, a, _ = returning_pair(2)
    start = a.ops
    q.spin()
    assert q.follower.synced
    for cut in range(a.ops - start):
        q, a, b = returning_pair(2)
        a.crash_at = a.ops + cut
        with pytest.raises(Crash):
            q.spin()
        for label, disk in a.crash_states(subsets=True):
            if UNSYNCED not in disk.names():
                state = recovered(disk)
                assert state.epoch == 1 and state.paired and b"acknowledged" in state.keys, (cut, label)
            restarted = Pair(SimDisk({n: b.read(n) for n in b.names()}), disk)
            restarted.spin()
            lsn = restarted.server.engine.wal.durable_lsn
            assert restarted.follower.synced and recovered(disk).encode(lsn) == restarted.server.engine.state.encode(lsn)


def test_a_wall_clock_rollback_neither_stalls_heartbeats_nor_extends_a_silent_link():
    p = Pair(SimDisk(), SimDisk())
    assert p.call("enqueue", b"one", b"1")[0] == "OK"
    wall, mono = p.now - 500, p.now + replica.BEAT_MS
    p.server.iterate(wall, mono)
    assert protocol.parse(p.pipe.out, 0)[0]["op"] == "welcome"
    p.follower.receive(bytes(p.pipe.out))
    p.pipe.out.clear()
    p.server.iterate(wall, mono + 1)  # heartbeat ack, wall time still frozen
    # No more acks. After three seconds the leader replies at once without consuming an attempt.
    later = mono + 3 * replica.BEAT_MS + 2
    p.client.inbuf += protocol.request(1, "lease", (1, 1000))
    lsn = p.server.engine.wal.last_lsn
    p.server.iterate(wall, later)
    assert protocol.reply_value("lease", *protocol.parse(p.client.out, 0)[:2]) == ("OK", [])
    assert p.server.engine.wal.last_lsn == lsn and not p.server.engine.state.leased
    # A new connection can replace the silent one even though the wall clock has yet to catch up.
    new = p.server.connect()
    new.inbuf += p.follower.hello()
    p.server.iterate(wall, later + 1)
    assert p.server.follower is new and p.pipe.closing


@pytest.mark.parametrize("jump", [-500, 60_000])
def test_live_link_keeps_leasing_across_wall_clock_corrections(jump):
    p = Pair(SimDisk(), SimDisk())
    status, job_id = p.call("enqueue", b"one", b"1")
    assert status == "OK"
    # Renew the silence timer before the wall-clock jump.
    wall, mono = p.now + jump, p.now + 2 * replica.BEAT_MS
    p.server.iterate(p.now, mono)
    p.follower.receive(bytes(p.pipe.out))
    p.pipe.out.clear()
    p.server.iterate(p.now, mono + 1)
    p.client.inbuf += protocol.request(1, "lease", (1, 500))
    mono += 2 * replica.BEAT_MS  # beyond the initial silence deadline, within the renewed one
    p.server.iterate(wall, mono)
    assert not p.client.out and p.server.engine.state.leased == 1  # still gated on replication
    p.follower.receive(bytes(p.pipe.out))
    p.server.iterate(wall, mono + 1)
    reply = protocol.reply_value("lease", *protocol.parse(p.client.out, 100)[:2])
    assert reply == ("OK", [(job_id, 1, max(p.now, wall) + 500, b"one")])


def test_catch_up_does_not_decode_a_segment_prefix_for_each_window(monkeypatch):
    """Small windows, variable record counts, a segment roll, and a write during catch-up."""
    cfg = Config(segment_bytes=100_000)
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b, cfg)
    assert p.call("enqueue", b"first", b"1")[0] == "OK"
    p.server.close(p.pipe)
    for i in range(60):
        p.client.inbuf += protocol.request(i, "enqueue", (b"x", b"")) * (1 + i % 3)
        p.spin(1)
        if i == 30:
            p.server.engine.wal.roll()
    q = Pair(a, b, cfg)
    decoded = []
    decode = replica.decode_batch

    def counted(data, off, lsn):
        if off:  # leader reading a segment, not the follower decoding a frame at offset zero
            decoded.append(lsn)
        return decode(data, off, lsn)

    monkeypatch.setattr(replica, "decode_batch", counted)
    monkeypatch.setattr(replica, "SEND_HIGH", 1)  # exactly one batch per turn
    q.spin(5)
    assert not q.follower.synced
    q.client.inbuf += protocol.request(61, "enqueue", (b"last", b"last"))
    q.spin(60)
    lsn = q.server.engine.wal.durable_lsn
    assert q.server.acked == q.follower.engine.wal.durable_lsn == lsn
    assert recovered(a).encode(lsn) == recovered(b).encode(lsn)
    assert len(decoded) <= 70  # 60 batches, the initial checks, segment ends, one more enqueue


def test_compaction_during_catch_up_reconnects_for_a_snapshot(monkeypatch):
    cfg = Config(segment_bytes=100_000)
    a, b = SimDisk(), SimDisk()
    p = Pair(a, b, cfg)
    assert p.call("enqueue", b"first", b"1")[0] == "OK"
    p.server.close(p.pipe)
    for i in range(6):
        p.client.inbuf += protocol.request(i, "enqueue", (b"x", b""))
        p.spin(1)
    monkeypatch.setattr(replica, "SEND_HIGH", 1)
    q = Pair(a, b, cfg)
    q.spin(1)
    assert not q.follower.synced
    engine = q.server.engine
    engine.wal.roll()
    compact(a, engine.state, engine.wal)  # the previous segment is gone
    q.spin(1)
    assert q.pipe.closing and UNSYNCED in b.names()
    r = Pair(a, b, cfg)
    r.spin()
    lsn = r.server.engine.wal.durable_lsn
    assert r.follower.synced and r.follower.engine.wal.durable_lsn == lsn
    assert recovered(a).encode(lsn) == recovered(b).encode(lsn)
