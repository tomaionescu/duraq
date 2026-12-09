"""A blocking client (DESIGN.md 6).

Every method returns the engine's reply, (status, value). If a request was sent and no reply came, because of
a timeout or a broken connection, the client closes the connection and raises Unknown: the request may or
may not have run. The next call connects again. A refused connection raises OSError: nothing was sent.

    client = Client(port=7711)
    status, job_id = client.enqueue(b"resize photo 17", key="photo-17")
"""

import itertools
import os
import socket
import time

from duraq import protocol

_START = time.time_ns()
_KEYS = itertools.count()


class Unknown(Exception):
    """No reply: the outcome is unknown. op and args repeat the request; a retry with them reuses its key.
    replies holds the replies to the calls before it in a pipeline, which did arrive."""

    def __init__(self, op: str, args: tuple, replies: list) -> None:
        self.op, self.args, self.replies = op, args, replies  # args replaces BaseException.args: hence the two below

    def __str__(self) -> str:
        return f"no reply to {self.op}; it may or may not have run"

    def __reduce__(self):  # for pickle, as a process pool sends a worker's exception back
        return Unknown, (self.op, self.args, self.replies)


class Client:
    def __init__(self, host: str = "127.0.0.1", port: int = 7711, timeout: float = 5.0) -> None:
        self.addr, self.timeout = (host, port), timeout  # timeout: seconds for each send and receive
        self.sock: socket.socket | None = None
        self.buf = bytearray()
        self.ids = itertools.count()

    def close(self) -> None:
        if self.sock:
            self.sock.close()
        self.sock, self.buf = None, bytearray()

    def pipeline(self, calls: list[tuple[str, tuple]]) -> list[tuple[str, object]]:
        """Send every (op, args) before reading the replies, so they can share one commit. Replies come in order.
        If any reply is missing, Unknown names the first call without one and holds the replies before it."""
        if self.sock is None:
            self.sock = socket.create_connection(self.addr, self.timeout)
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        ids = [next(self.ids) for _ in calls]
        replies: list[tuple[str, object]] = []
        try:
            self.sock.sendall(b"".join(protocol.request(rid, op, args) for rid, (op, args) in zip(ids, calls)))
            while len(replies) < len(calls):
                got = protocol.parse(self.buf, protocol.MAX_REPLY)
                if got is None:
                    data = self.sock.recv(1 << 20)
                    if not data:
                        raise ConnectionError("the server closed the connection")
                    self.buf += data
                    continue
                header, payload, size = got
                del self.buf[:size]
                if header["id"] != ids[len(replies)]:
                    raise protocol.FrameError(f"reply {header['id']} for request {ids[len(replies)]}")
                replies.append(protocol.reply_value(calls[len(replies)][0], header, payload))
        except (OSError, protocol.FrameError) as e:  # socket.timeout is an OSError
            self.close()
            raise Unknown(*calls[len(replies)], replies) from e
        except BaseException:  # an interrupt: a reply may still come on this connection, so it cannot be reused
            self.close()
            raise
        return replies

    def call(self, op: str, *args) -> tuple[str, object]:
        return self.pipeline([(op, args)])[0]

    def enqueue(self, payload: bytes, key: str | None = None) -> tuple[str, object]:
        """Without a key the client makes one, so a retry with Unknown's args cannot create a second job."""
        if len(payload) > protocol.MAX_PAYLOAD:  # the server would close the connection, and the outcome look unknown
            return "BAD_REQUEST", None
        if key is None:
            host = socket.gethostname().encode("ascii", "ignore")[:16].decode()  # a key is at most 64 bytes
            key = f"{host}-{os.getpid()}-{_START}-{next(_KEYS)}"
        return self.call("enqueue", payload, key.encode())

    def lease(self, n: int = 1, lease_ms: int = 30_000) -> tuple[str, object]:
        """Value: a list of (job_id, attempt, deadline on the server's clock, payload). The lease starts at the grant:
        a worker has lease_ms minus the reply's delay (a commit, a compaction at worst, and the follower's sync)."""
        return self.call("lease", n, lease_ms)

    def ack(self, job_id: int, attempt: int) -> tuple[str, object]:
        return self.call("ack", job_id, attempt)

    def nack(self, job_id: int, attempt: int) -> tuple[str, object]:
        return self.call("nack", job_id, attempt)

    def dead_list(self) -> tuple[str, object]:
        return self.call("dead_list")

    def dead_drop(self, job_id: int) -> tuple[str, object]:
        return self.call("dead_drop", job_id)

    def stats(self) -> tuple[str, object]:
        return self.call("stats")
