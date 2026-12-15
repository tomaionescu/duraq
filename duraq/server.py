"""The server loop (DESIGN.md 7.2): read requests, run them on the engine, commit once, send the durable replies.

Server holds the loop's logic without sockets or a clock, so the simulation drives the same code with
bytes and a simulated clock. serve() runs it on real sockets with selectors, in one thread.
"""

import os
import resource
import selectors
import signal
import socket
import sys
import time
from collections import deque

from duraq import protocol, replica
from duraq.disk import Disk
from duraq.engine import Config, open_engine

TAKES_NOW = ("enqueue", "lease", "nack")  # engine methods whose last argument is now
MAX_BATCH_RECORDS = 4096
MAX_BATCH_BYTES = 1024 * 1024
IN_MAX = 256 * 1024  # unread request bytes kept per connection; more than the largest frame
OUT_HIGH = 1024 * 1024  # no new requests run for a connection with more unsent bytes than this
STALL_MS = 10_000  # a connection whose unsent bytes do not move for this long is dropped
WAKE_MS = 100  # the longest wait; a lease granted in this iteration expires at most this late
MAX_CONNS = resource.getrlimit(resource.RLIMIT_NOFILE)[0] - 64  # leaves descriptors for the disk and the listener


class Conn:
    """One client connection as the loop sees it."""

    def __init__(self) -> None:
        self.inbuf = bytearray()  # bytes received, not yet run
        self.held: deque[tuple[int, bytes]] = deque()  # (gate_lsn, reply frame), in request order
        self.held_bytes = 0  # bytes in held
        self.out = bytearray()  # replies whose gate is durable, not yet sent
        self.closing = False  # a bad frame came, or the client sent all it will: close once the replies are sent
        self.hello: dict | None = None  # a follower's first frame, answered after the commit (replica.py)
        self.replica = False  # a follower's connection: its frames are not requests


class Server:
    """Steps 2 to 6 of DESIGN.md 7.2. The caller puts bytes into Conn.inbuf, calls iterate and sends Conn.out."""

    def __init__(self, engine, max_batch_records: int = MAX_BATCH_RECORDS,
                 max_batch_bytes: int = MAX_BATCH_BYTES, *, leader: str | None = None) -> None:
        self.engine = engine
        self.leader = leader  # set on a follower: every request gets NOT_LEADER with this address
        self.follower: Conn | None = None  # the follower's connection (DESIGN.md 13)
        self.acked = self.silent_at = 0  # the LSN the follower last acked; monotonic cutoff for silence
        self.next_lsn = 0  # the next LSN to send to the follower
        self.cursor = replica.Cursor()
        self.link_ms = self.beat_at = 0  # monotonic clock and next heartbeat on an idle follower link
        self.max_records, self.max_bytes = max_batch_records, max_batch_bytes
        self.conns: list[Conn] = []
        self.last_now = 0  # not persisted (DESIGN.md 7.6)
        self.full = False  # the last iteration stopped at a batch limit; requests may be waiting

    def connect(self) -> Conn:
        conn = Conn()
        self.conns.append(conn)
        return conn

    def close(self, conn: Conn) -> None:
        """Forget a connection. Its requests that ran stay run; their replies are dropped."""
        self.conns.remove(conn)
        if conn is self.follower:
            self.follower = None

    def iterate(self, wall_ms: int, mono_ms: int | None = None) -> int | None:
        """One loop iteration. Returns the next lease deadline, or None. An OSError must end the process.
        Pass elapsed milliseconds for link timers on every call, or omit them to use the clamped wall clock."""
        now = self.last_now = max(wall_ms, self.last_now)
        self.link_ms = now if mono_ms is None else mono_ms  # one-clock callers keep their previous semantics
        deadline = None if self.leader else self.engine.tick(now)
        wal = self.engine.wal
        self.full, taken, count = False, True, 0
        while taken and not self.full:  # one request per connection per round: a long pipeline starves no one
            taken = False
            for i, conn in enumerate(self.conns):
                # Requests that write nothing count too, so that one iteration stays short.
                self.full = max(count, len(wal.pending)) >= self.max_records or wal.pending_bytes >= self.max_bytes
                if self.full:  # the next iteration starts at this connection, so the ones after it get a turn
                    self.conns = self.conns[i:] + self.conns[:i]
                    break
                if len(conn.out) + conn.held_bytes <= OUT_HIGH and self._run_one(conn, now):
                    taken, count = True, count + 1
        if not self.leader:
            self.engine.commit()
            replica.lead(self)
        for conn in self.conns:
            while conn.held and conn.held[0][0] <= wal.durable_lsn:
                if self.engine.state.paired and conn.held[0][0] > self.acked:  # G14: on the follower's disk too
                    break
                conn.out += conn.held.popleft()[1]
            conn.held_bytes = sum(len(reply) for _, reply in conn.held)  # 0 when every reply was released
        return deadline

    def _run_one(self, conn: Conn, now: int) -> bool:
        """Run the first complete request in conn.inbuf and hold its reply. False if there is none."""
        if conn.replica:  # a follower's acks, read by replica.pump
            return False
        gate = 0 if self.leader else self.engine.wal.last_lsn  # the gate of a reply that writes nothing
        try:
            got = protocol.parse(conn.inbuf, protocol.MAX_PAYLOAD)
        except protocol.FrameError:
            conn.closing = True
            conn.inbuf.clear()
            conn.held.append((gate, protocol.frame({"id": None, "status": "BAD_REQUEST"})))
            return False
        if got is None:
            if conn.closing:  # the client's stream ended inside a frame: the rest will never come
                conn.inbuf.clear()
            return False
        header, payload, size = got
        del conn.inbuf[:size]
        if header.get("op") == "follow" and not self.leader:
            conn.hello, conn.replica = header, True
            return True
        try:
            if self.leader:  # a follower runs nothing
                raise ValueError
            op, args = protocol.request_args(header, payload)
        except ValueError:
            op, result = None, ("NOT_LEADER", self.leader) if self.leader else ("BAD_REQUEST", None)
        else:
            method = getattr(self.engine, op)
            if op == "lease" and self.engine.state.paired and (self.follower is None or self.link_ms > self.silent_at):
                result, gate = ("OK", []), 0  # held, a lease would use up an attempt that no worker sees
            else:
                result, gate = method(*args, now) if op in TAKES_NOW else method(*args)
        reply = protocol.reply(header.get("id"), op, result, now)
        conn.held.append((gate, reply))
        conn.held_bytes += len(reply)
        return True


def serve(disk: Disk, port: int, cfg: Config | None = None, host: str = "127.0.0.1",
          follow: str | None = None) -> None:
    """Recover the directory and serve on host:port (0 picks a free port) until SIGTERM or SIGINT. With follow
    (HOST:PORT of the leader) it is a follower: it copies the leader's log and answers requests with NOT_LEADER."""
    sel = selectors.DefaultSelector()
    up = _Upstream(follow, disk, cfg or Config(), sel) if follow else None
    server = Server(up.follower.engine if up else open_engine(disk, cfg or Config()), leader=follow)
    listener = socket.create_server((host, port), backlog=1024)
    listener.setblocking(False)
    sel.register(listener, selectors.EVENT_READ)
    socks: dict[Conn, list] = {}  # [socket, monotonic ms when it last had nothing unsent or sent a byte]
    stop: list[int] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda signum, frame: stop.append(signum))
    addr = listener.getsockname()  # the address really bound, and the port that 0 picked
    print(f"duraq: serving on {addr[0]}:{addr[1]}, last LSN {server.engine.wal.last_lsn}"
          + (f", following {follow}" if follow else ""), flush=True)
    deadline = None
    while not stop:
        wall = time.time_ns() // 1_000_000
        wait = 0 if server.full else WAKE_MS if deadline is None else min(WAKE_MS, max(0, deadline - wall))
        for key, events in sel.select(wait / 1000):
            if key.data is None:
                _accept(listener, server, sel, socks, time.monotonic_ns() // 1_000_000)
                continue
            if key.data is up:
                _fail_stop(up.read)
                server.engine = up.follower.engine  # a snapshot install replaces it
                continue
            if not events & selectors.EVENT_READ:  # writable only; every connection with output is tried below
                continue
            conn = key.data
            try:
                data = key.fileobj.recv(IN_MAX - len(conn.inbuf))
            except (BlockingIOError, InterruptedError):
                continue
            except OSError:  # a reset: no reply can be sent either
                _drop(conn, server, sel, socks)
                continue
            conn.inbuf += data
            if not data:  # the client sent all it will: run what came, send the replies, then close
                conn.closing = True
        deadline = _fail_stop(server.iterate, time.time_ns() // 1_000_000, time.monotonic_ns() // 1_000_000)
        mono = time.monotonic_ns() // 1_000_000  # the stall timer must not follow jumps of the wall clock
        if up:
            up.connect(mono)
            up.flush()
        for conn in list(server.conns):
            _send(conn, server, sel, socks, mono)
    for sock, _ in socks.values():
        sock.close()
    if up and up.sock:
        up.sock.close()
    listener.close()
    disk.close()


def _fail_stop(fn, *args):
    try:
        return fn(*args)
    except OSError as e:  # fail-stop (DESIGN.md D14): send nothing, retry nothing
        print(f"duraq: I/O error, exiting: {e!r}", file=sys.stderr, flush=True)
        os._exit(70)


class _Upstream:
    """A follower's connection to its leader: connect, hello, frames into the Follower, acks out at once."""

    def __init__(self, addr: str, disk: Disk, cfg: Config, sel) -> None:
        host, port = addr.rsplit(":", 1)
        self.addr, self.sel, self.sock, self.out, self.said = (host, int(port)), sel, None, bytearray(), ""
        self.retry = self.heard = 0  # monotonic ms: when to connect again; when the leader last sent bytes
        self.follower = replica.Follower(disk, cfg, self.send)

    def connect(self, mono: int) -> None:
        if self.sock and mono - self.heard > 3 * replica.BEAT_MS:  # a live leader sends at least every BEAT_MS
            self.close()
        if self.sock or mono < self.retry:
            return
        self.retry = mono + WAKE_MS
        try:  # shortcut: a blocking connect stalls the NOT_LEADER replies for up to 1 s while the leader is away
            self.sock = socket.create_connection(self.addr, timeout=1)
            self.sock.setblocking(False)
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError as e:
            self.sock = None
            return self.say(f"duraq: cannot reach the leader: {e}")
        self.sel.register(self.sock, selectors.EVENT_READ, self)
        self.out.clear()
        self.heard = mono
        self.send(self.follower.hello())

    def say(self, text: str) -> None:  # once, until another line: a follower tries again every 100 ms
        if text != self.said:
            print(text, file=sys.stderr, flush=True)
            self.said = text

    def send(self, data: bytes) -> None:
        self.out += data
        self.flush()

    def flush(self) -> None:
        try:
            del self.out[:self.sock.send(self.out) if self.sock and self.out else 0]
        except BlockingIOError:
            pass
        except OSError:
            self.close()

    def read(self) -> None:
        try:
            data = self.sock.recv(1 << 20)
        except BlockingIOError:
            return
        except OSError:  # a reset
            data = b""
        if not data:
            self.say("duraq: the leader closed the link")
            return self.close()
        self.heard = time.monotonic_ns() // 1_000_000
        try:
            self.follower.receive(data)
        except (ValueError, protocol.FrameError) as e:  # not what a leader sends: connect again
            self.say(f"duraq: bad frame from the leader: {e}")
            return self.close()
        if self.follower.synced:
            self.say("duraq: in sync with the leader")

    def close(self) -> None:
        if self.sock:
            self.sel.unregister(self.sock)
            self.sock.close()
            self.sock = None


def _accept(listener, server, sel, socks, mono) -> None:
    while True:  # take every waiting connection: on macOS a full queue resets new ones
        try:
            sock, _ = listener.accept()
        except OSError:  # none waits. shortcut: with no free descriptor (EMFILE) this spins; MAX_CONNS keeps 64 free
            return
        if len(socks) >= MAX_CONNS:  # refused: the client sees a close
            sock.close()
            continue
        try:
            sock.setblocking(False)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # a reply should not wait for the next one
        except OSError:  # the client reset it already (EINVAL on macOS)
            sock.close()
            continue
        conn = server.connect()
        socks[conn] = [sock, mono]
        sel.register(sock, selectors.EVENT_READ, conn)


def _send(conn, server, sel, socks, mono) -> None:
    """Send what the socket takes; drop the connection if it is finished or stuck; watch the right events."""
    sock = socks[conn][0]
    try:
        sent = sock.send(conn.out) if conn.out else 0
    except BlockingIOError:
        sent = 0
    except OSError:
        return _drop(conn, server, sel, socks)
    del conn.out[:sent]
    if sent or not conn.out and not conn.held:  # held replies may wait for a follower that is gone
        socks[conn][1] = mono
    if (conn.closing and not conn.inbuf and not conn.held and not conn.out) or mono - socks[conn][1] > STALL_MS:
        return _drop(conn, server, sel, socks)
    readable = not conn.closing and len(conn.inbuf) < IN_MAX and len(conn.out) <= OUT_HIGH
    events = (selectors.EVENT_READ if readable else 0) | (selectors.EVENT_WRITE if conn.out else 0)
    try:
        watched = sel.get_key(sock).events
    except KeyError:
        watched = 0
    if events != watched:
        if not events:
            sel.unregister(sock)
        elif not watched:
            sel.register(sock, events, conn)
        else:
            sel.modify(sock, events, conn)


def _drop(conn, server, sel, socks) -> None:
    server.close(conn)
    sock = socks.pop(conn)[0]
    try:
        sel.unregister(sock)
    except KeyError:
        pass
    sock.close()
