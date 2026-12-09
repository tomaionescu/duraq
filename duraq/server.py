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

from duraq import protocol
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


class Server:
    """Steps 2 to 6 of DESIGN.md 7.2. The caller puts bytes into Conn.inbuf, calls iterate and sends Conn.out."""

    def __init__(self, engine, max_batch_records: int = MAX_BATCH_RECORDS,
                 max_batch_bytes: int = MAX_BATCH_BYTES) -> None:
        self.engine = engine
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

    def iterate(self, wall_ms: int) -> int | None:
        """One loop iteration. Returns the next lease deadline, or None. An OSError must end the process."""
        now = self.last_now = max(wall_ms, self.last_now)
        deadline = self.engine.tick(now)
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
        self.engine.commit()
        for conn in self.conns:
            while conn.held and conn.held[0][0] <= wal.durable_lsn:
                conn.out += conn.held.popleft()[1]
            conn.held_bytes = sum(len(reply) for _, reply in conn.held)  # 0 when every reply was released
        return deadline

    def _run_one(self, conn: Conn, now: int) -> bool:
        """Run the first complete request in conn.inbuf and hold its reply. False if there is none."""
        gate = self.engine.wal.last_lsn  # the gate of a reply that writes nothing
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
        try:
            op, args = protocol.request_args(header, payload)
        except ValueError:
            op, result = None, ("BAD_REQUEST", None)
        else:
            method = getattr(self.engine, op)
            result, gate = method(*args, now) if op in TAKES_NOW else method(*args)
        reply = protocol.reply(header.get("id"), op, result, now)
        conn.held.append((gate, reply))
        conn.held_bytes += len(reply)
        return True


def serve(disk: Disk, port: int, cfg: Config | None = None, host: str = "127.0.0.1") -> None:
    """Recover the directory and serve on host:port (0 picks a free port) until SIGTERM or SIGINT."""
    server = Server(open_engine(disk, cfg or Config()))
    listener = socket.create_server((host, port), backlog=1024)
    listener.setblocking(False)
    sel = selectors.DefaultSelector()
    sel.register(listener, selectors.EVENT_READ)
    socks: dict[Conn, list] = {}  # [socket, monotonic ms when it last had nothing unsent or sent a byte]
    stop: list[int] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda signum, frame: stop.append(signum))
    addr = listener.getsockname()  # the address really bound, and the port that 0 picked
    print(f"duraq: serving on {addr[0]}:{addr[1]}, last LSN {server.engine.wal.last_lsn}", flush=True)
    deadline = None
    while not stop:
        wall = time.time_ns() // 1_000_000
        wait = 0 if server.full else WAKE_MS if deadline is None else min(WAKE_MS, max(0, deadline - wall))
        for key, events in sel.select(wait / 1000):
            if key.data is None:
                _accept(listener, server, sel, socks, time.monotonic_ns() // 1_000_000)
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
        try:
            deadline = server.iterate(time.time_ns() // 1_000_000)
        except OSError as e:  # fail-stop (DESIGN.md D14): send nothing, retry nothing
            print(f"duraq: disk error, exiting: {e!r}", file=sys.stderr, flush=True)
            os._exit(70)
        mono = time.monotonic_ns() // 1_000_000  # the stall timer must not follow jumps of the wall clock
        for conn in list(server.conns):
            _send(conn, server, sel, socks, mono)
    for sock, _ in socks.values():
        sock.close()
    listener.close()
    disk.close()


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
    if sent or not conn.out:
        socks[conn][1] = mono
    if conn.closing and not conn.inbuf and not conn.held and not conn.out or mono - socks[conn][1] > STALL_MS:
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
