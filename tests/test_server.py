"""The server loop without sockets (Server on a SimDisk), and the real server and client on a loopback port."""

import os
import pickle
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

import pytest

from duraq import protocol
from duraq.client import Client, Unknown
from duraq.engine import Config, open_engine
from duraq.server import OUT_HIGH, Server
from simdisk import SimDisk

NOW = 1_000_000


def server(**limits) -> Server:
    return Server(open_engine(SimDisk(), Config()), **limits)


def replies(conn) -> list[tuple[int, str]]:
    out, data = [], bytes(conn.out)
    while got := protocol.parse(data, protocol.MAX_REPLY):
        out.append((got[0]["id"], got[0]["status"]))
        data = data[got[2]:]
    conn.out.clear()
    return out


def test_pipelined_requests_share_one_commit_and_reply_in_order():
    s = server()
    conn = s.connect()
    conn.inbuf += b"".join(protocol.request(i, "enqueue", (b"p", f"k{i}".encode())) for i in range(5))
    conn.inbuf += protocol.request(5, "stats", ())
    syncs = s.engine.wal.disk.syncs
    s.iterate(NOW)
    assert s.engine.wal.disk.syncs == syncs + 1
    assert replies(conn) == [(i, "OK") for i in range(6)] and not conn.inbuf


def test_no_reply_leaves_when_the_commit_fails():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.request(1, "enqueue", (b"p", b"k")) + protocol.request(2, "stats", ())
    s.engine.wal.disk.fail_sync_at = s.engine.wal.disk.syncs
    with pytest.raises(OSError):
        s.iterate(NOW)
    assert not conn.out and len(conn.held) == 2


def test_a_partial_frame_waits_for_the_rest():
    s = server()
    conn = s.connect()
    data = protocol.request(1, "enqueue", (b"p", b"k"))
    conn.inbuf += data[:7]
    s.iterate(NOW)
    assert not conn.out and not conn.held
    conn.inbuf += data[7:]
    s.iterate(NOW)
    assert replies(conn) == [(1, "OK")]


def test_a_bad_frame_gets_bad_request_and_closes():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.request(1, "stats", ()) + struct.pack("<IH", 2**31, 5) + protocol.request(2, "stats", ())
    s.iterate(NOW)
    header, _, _ = protocol.parse(conn.out[len(protocol.reply(1, "stats", ("OK", {"jobs": 0, "leased": 0, "bytes": 0}), 0)):], 99)
    assert header == {"id": None, "status": "BAD_REQUEST"}
    assert conn.closing and not conn.inbuf


def test_bad_arguments_get_bad_request_and_the_connection_stays():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.frame({"id": 1, "op": "lease", "n": 0, "lease_ms": 5})
    conn.inbuf += protocol.frame({"id": 2, "op": "fly"}) + protocol.request(3, "stats", ())
    conn.inbuf += protocol.request(4, "enqueue", (b"x" * (64 * 1024 + 1 - 100), b"k" * 65))
    conn.inbuf += protocol.frame({"op": "stats"})  # no id: answered with id null
    s.iterate(NOW)
    assert replies(conn) == [(1, "BAD_REQUEST"), (2, "BAD_REQUEST"), (3, "OK"), (4, "BAD_REQUEST"), (None, "OK")]
    assert not conn.closing


def test_batch_limit_leaves_the_rest_in_the_buffer_and_serves_connections_in_turn():
    s = server(max_batch_records=2)
    a, b = s.connect(), s.connect()
    a.inbuf += b"".join(protocol.request(i, "enqueue", (b"p", f"a{i}".encode())) for i in range(5))
    b.inbuf += protocol.request(9, "enqueue", (b"p", b"b"))
    s.iterate(NOW)
    assert replies(a) == [(0, "OK")] and replies(b) == [(9, "OK")] and s.full
    s.iterate(NOW)
    assert replies(a) == [(1, "OK"), (2, "OK")]
    s.iterate(NOW)
    s.iterate(NOW)
    assert replies(a) == [(3, "OK"), (4, "OK")] and not s.full


def test_batch_bytes_limit():
    s = server(max_batch_bytes=100)
    conn = s.connect()
    conn.inbuf += b"".join(protocol.request(i, "enqueue", (bytes(60), f"k{i}".encode())) for i in range(3))
    s.iterate(NOW)
    assert replies(conn) == [(0, "OK"), (1, "OK")]
    probe = server()
    probe.engine.enqueue(bytes(60), b"k0", NOW)
    s = server(max_batch_bytes=2 * probe.engine.wal.pending_bytes)  # two records reach the limit exactly
    conn = s.connect()
    conn.inbuf += b"".join(protocol.request(i, "enqueue", (bytes(60), f"k{i}".encode())) for i in range(3))
    s.iterate(NOW)
    assert replies(conn) == [(0, "OK"), (1, "OK")]


def test_a_connection_with_much_unsent_gets_no_new_requests_run():
    s = server()
    conn = s.connect()
    conn.out += bytes(OUT_HIGH + 1)
    conn.inbuf += protocol.request(1, "stats", ())
    s.iterate(NOW)
    assert conn.inbuf and not conn.held


def test_clock_is_clamped_and_lease_ms_is_relative():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.request(1, "enqueue", (b"p", b"k"))
    s.iterate(NOW)
    conn.inbuf += protocol.request(2, "lease", (1, 500))
    s.iterate(NOW - 300)  # the wall clock went back; the server's time stands still
    header, payload, _ = protocol.parse(conn.out[len(protocol.reply(1, "enqueue", ("OK", 1), 0)):], protocol.MAX_REPLY)
    assert header["jobs"] == [[1, 1, 500, 1, NOW + 500]] and payload == b"p"


def test_closed_connection_drops_its_replies_but_its_requests_ran():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.request(1, "enqueue", (b"p", b"k"))
    s.iterate(NOW)
    s.close(conn)
    assert s.engine.state.jobs and s.conns == []


def test_requests_that_write_nothing_count_in_the_batch_limit():
    s = server(max_batch_records=2)
    conns = [s.connect() for _ in range(3)]
    for c in conns:
        c.inbuf += protocol.request(1, "stats", ())
    s.iterate(NOW)
    assert sum(len(replies(c)) for c in conns) == 2


def test_a_full_batch_does_not_starve_the_connections_after_it():
    """Each iteration stops at 1 MiB, after 18 requests of 60 KB. The next one starts where it stopped."""
    s = server()
    conns = [s.connect() for _ in range(20)]
    for n, c in enumerate(conns):
        c.inbuf += b"".join(protocol.request(i, "enqueue", (bytes(60_000), b"%d.%d" % (n, i))) for i in range(3))
    s.iterate(NOW)
    s.iterate(NOW)
    assert all(replies(c) for c in conns)


def test_unsent_bytes_count_the_replies_of_this_iteration():
    """64 pipelined dead_list requests, each reply about 1 MiB: one runs, the rest wait for the bytes to leave."""
    s = Server(open_engine(SimDisk(), Config(max_attempts=1)))
    e = s.engine
    for i in range(256):
        e.enqueue(bytes(4096), b"k%d" % i, NOW)
    for job_id, attempt, _, _ in e.lease(256, 1000, NOW)[0][1]:
        e.nack(job_id, attempt, NOW)
    e.commit()
    conn = s.connect()
    conn.inbuf += b"".join(protocol.request(i, "dead_list", ()) for i in range(64))
    s.iterate(NOW)
    one = len(protocol.reply(0, "dead_list", e.dead_list()[0], NOW))
    assert one <= len(conn.out) <= OUT_HIGH + one


def test_a_reply_waits_for_the_sync_of_its_records():
    s = server()
    conn = s.connect()
    conn.inbuf += protocol.request(1, "enqueue", (b"p", b"k"))
    commit, s.engine.commit = s.engine.commit, lambda: s.engine.wal.durable_lsn  # a commit that synced nothing
    s.iterate(NOW)
    assert not conn.out and len(conn.held) == 1
    s.engine.commit = commit
    s.iterate(NOW)
    assert replies(conn) == [(1, "OK")]


@pytest.mark.parametrize("value", [None, True, -1, 2**64, 1.5, "x", [], {}, [1], {"a": 1}])
def test_any_json_value_in_any_field_gets_a_reply(value):
    s = server()
    for op in protocol.FIELDS:
        for field in ("id", "op", "key", "n", "lease_ms", "job_id", "attempt"):
            conn = s.connect()
            fields = {"id": 1, "op": op, "key": "k", "n": 1, "lease_ms": 5, "job_id": 1, "attempt": 1, field: value}
            conn.inbuf += protocol.frame(fields)
            s.iterate(NOW)
            assert len(replies(conn)) == 1, fields


# The real server and client on a loopback port.

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STARTED: list[subprocess.Popen] = []


@pytest.fixture(autouse=True)
def no_server_outlives_its_test():
    yield
    while STARTED:
        proc = STARTED.pop()
        if proc.poll() is None:  # the test failed before it stopped the server
            proc.kill()
            proc.wait()


def start(path, *code) -> tuple[subprocess.Popen, int]:
    cmd = [sys.executable, "-c", code[0], path] if code else [sys.executable, "-m", "duraq", "serve", "--dir", path,
                                                               "--port", "0"]
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    STARTED.append(proc)
    line = proc.stdout.readline()
    match = re.search(r"127\.0\.0\.1:(\d+)", line)
    if not match:  # stop it first: its stderr ends only when it does
        proc.kill()
        pytest.fail(line + proc.communicate()[1])
    return proc, int(match.group(1))


def stop(proc, port) -> None:
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(10) == 0
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), 1).close()


@pytest.fixture
def served(tmp_path):
    proc, port = start(str(tmp_path))
    yield proc, port
    if proc.poll() is None:
        stop(proc, port)


def test_client_round_trip_and_clean_restart(served, tmp_path):
    proc, port = served
    c = Client(port=port)
    assert c.enqueue(b"one", key="a") == ("OK", 1)
    assert c.enqueue(b"two", key="a") == ("DUP", 1)
    assert c.enqueue(b"three")[0] == "OK"
    status, jobs = c.lease(5, 2000)
    assert status == "OK" and [(j, a, p) for j, a, _, p in jobs] == [(1, 1, b"one"), (2, 1, b"three")]
    assert c.ack(1, 1) == ("OK", None) and c.ack(1, 1) == ("GONE", None) and c.ack(2, 2) == ("STALE", None)
    assert c.nack(2, 1) == ("OK", "retry")
    assert c.dead_list() == ("OK", [])
    assert c.dead_drop(2) == ("STALE", None)
    status, stats = c.stats()
    assert status == "OK" and stats["jobs"] == 1 and stats["leased"] == 0
    assert c.pipeline([("stats", ()), ("lease", (0, 5))]) == [c.stats(), ("BAD_REQUEST", None)]
    c.close()
    stop(proc, port)
    proc2, port2 = start(str(tmp_path))
    assert Client(port=port2).stats() == ("OK", stats)
    stop(proc2, port2)


def test_timeout_gives_unknown_then_a_retry_with_the_same_key_finds_the_job(served):
    """The server is stopped, so the request waits in its socket. The client gives up and closes. The server,
    continued, runs the request anyway. The retry on a new connection gets DUP with the same job."""
    proc, port = served
    c = Client(port=port, timeout=0.5)
    assert c.stats()[0] == "OK"
    proc.send_signal(signal.SIGSTOP)
    threading.Timer(5, proc.send_signal, (signal.SIGCONT,)).start()  # a client without a timeout fails, not hangs
    try:
        with pytest.raises(Unknown) as e:
            c.enqueue(b"maybe")
        assert c.sock is None
    finally:
        proc.send_signal(signal.SIGCONT)
    assert e.value.op == "enqueue"
    status, job_id = c.call(e.value.op, *e.value.args)
    assert (status, c.stats()[1]["jobs"]) == ("DUP", 1)
    (leased_id, _, _, payload), = c.lease(1, 1000)[1]
    assert (leased_id, payload) == (job_id, b"maybe")


def test_a_refused_connection_raises_oserror_not_unknown(tmp_path):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    with pytest.raises(ConnectionRefusedError):
        Client(port=port).stats()


def test_a_payload_over_64_kib_is_refused_by_the_client_without_sending():
    assert Client(port=1).enqueue(bytes(protocol.MAX_PAYLOAD + 1)) == ("BAD_REQUEST", None)


def test_a_bad_frame_gets_bad_request_then_the_connection_closes(served):
    _, port = served
    with socket.create_connection(("127.0.0.1", port), 5) as s:
        s.sendall(struct.pack("<IH", 2**32 - 1, 10))
        data = b""
        while chunk := s.recv(4096):
            data += chunk
    header, _, size = protocol.parse(data, 0)
    assert header == {"id": None, "status": "BAD_REQUEST"} and size == len(data)
    assert Client(port=port).stats()[0] == "OK"


def test_a_cut_frame_harms_no_one(served):
    _, port = served
    with socket.create_connection(("127.0.0.1", port), 5) as s:
        s.sendall(protocol.request(1, "enqueue", (b"half", b"k"))[:9])
        s.shutdown(socket.SHUT_WR)
        assert s.recv(1) == b""  # the server closed its end: the rest of the frame will never come
    c = Client(port=port)
    assert c.stats()[1]["jobs"] == 0 and c.enqueue(b"whole", key="k") == ("OK", 1)


def test_one_accept_event_takes_every_waiting_connection():
    """On macOS a full listen queue resets new connections, so a busy loop must empty the queue at each turn."""
    import selectors
    from duraq.server import _accept
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.setblocking(False)
        clients = [socket.create_connection(listener.getsockname(), 5) for _ in range(3)]
        socks: dict = {}
        _accept(listener, server(), selectors.DefaultSelector(), socks, NOW)
        assert len(socks) == 3
        for sock, _ in socks.values():
            sock.close()
        for c in clients:
            c.close()


def test_a_client_that_stops_reading_stalls_no_one_and_is_dropped(tmp_path):
    """One socket pipelines requests and never reads the replies. Others are served at once. Once its unsent replies
    have not moved for STALL_MS (1 s here), the server closes it without answering the rest."""
    code = ("import sys\nimport duraq.server as s\nfrom duraq.disk import RealDisk\n"
            "s.STALL_MS = 1000\ns.serve(RealDisk(sys.argv[1]), 0)\n")
    proc, port = start(str(tmp_path), code)
    stuck = socket.create_connection(("127.0.0.1", port), 5)
    stuck.setblocking(False)
    pending = memoryview(b"".join(protocol.request(i, "stats", ()) for i in range(100_000)))
    sent, began = 0, time.monotonic()
    while time.monotonic() - began < 1:  # the server and the kernel stop taking requests long before
        try:
            sent += stuck.send(pending[sent:])
        except BlockingIOError:
            time.sleep(0.01)
    c = Client(port=port, timeout=2)
    for i in range(20):
        assert c.enqueue(b"p", key=str(i))[0] == "OK"  # a stalled server raises Unknown after the 2 s timeout
    time.sleep(1.5)
    stuck.setblocking(True)
    stuck.settimeout(5)
    data = b""
    try:
        while chunk := stuck.recv(1 << 20):
            data += chunk
    except ConnectionResetError:
        pass
    count = 0
    while got := protocol.parse(data, protocol.MAX_REPLY):
        data, count = data[got[2]:], count + 1
    assert 0 < count < sent // len(protocol.request(0, "stats", ()))
    assert c.stats()[0] == "OK"  # c was idle for 1.5 s, longer than STALL_MS, and is still served
    stuck.close()
    stop(proc, port)


def test_serve_on_a_missing_directory_or_a_taken_port_exits_with_2(tmp_path, capsys):
    from duraq.__main__ import main
    assert main(["serve", "--dir", str(tmp_path / "missing"), "--port", "0"]) == 2
    assert "missing does not exist or is not a directory" in capsys.readouterr().err
    (tmp_path / "high").mkdir()  # its own directory: the lock stays held in this process
    assert main(["serve", "--dir", str(tmp_path / "high"), "--port", "70000"]) == 2  # not 1, and no traceback
    assert capsys.readouterr().err == "duraq: bind(): port must be 0-65535.\n"
    with socket.create_server(("127.0.0.1", 0)) as taken:  # in a subprocess: a wrong bind would serve, not hang here
        r = subprocess.run([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--port",
                            str(taken.getsockname()[1])], cwd=ROOT, capture_output=True, text=True, timeout=20)
    assert r.returncode == 2 and "in use" in r.stderr


def test_a_second_server_on_the_same_directory_exits_with_2_and_changes_nothing(served, tmp_path):
    _, port = served
    assert Client(port=port).enqueue(b"a", key="a") == ("OK", 1)
    listing = sorted((f.name, f.stat().st_size) for f in tmp_path.iterdir())
    r = subprocess.run([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--port", "0"], cwd=ROOT,
                       capture_output=True, text=True, timeout=10)
    assert r.returncode == 2 and sorted((f.name, f.stat().st_size) for f in tmp_path.iterdir()) == listing
    assert Client(port=port).enqueue(b"b", key="b") == ("OK", 2)


def test_a_disk_error_ends_the_process_with_70_and_no_reply(tmp_path):
    code = ("import sys\n"
            "from duraq.disk import RealDisk\n"
            "from duraq.server import serve\n"
            "class Failing(RealDisk):\n"
            "    syncs = 0\n"
            "    def sync(self, name):\n"
            "        self.syncs += 1\n"
            "        if self.syncs > 1:\n"
            "            raise OSError(5, 'injected')\n"
            "        super().sync(name)\n"
            "serve(Failing(sys.argv[1]), 0)\n")
    proc, port = start(str(tmp_path), code)
    with pytest.raises(Unknown):
        Client(port=port).enqueue(b"lost", key="k")
    assert proc.wait(10) == 70 and "injected" in proc.stderr.read()


def test_idle_connections_leave_descriptors_for_the_disk(tmp_path):
    """With 128 descriptors, 150 idle connections must not take the ones a roll and a compaction need."""
    code = ("import resource, sys\n"
            "resource.setrlimit(resource.RLIMIT_NOFILE, (128, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))\n"
            "from duraq.disk import RealDisk\nfrom duraq.engine import Config\nfrom duraq.server import serve\n"
            "serve(RealDisk(sys.argv[1]), 0, Config(segment_bytes=4096))\n")
    proc, port = start(str(tmp_path), code)
    c = Client(port=port)
    assert c.stats()[0] == "OK"
    idle = [socket.create_connection(("127.0.0.1", port), 5) for _ in range(150)]
    try:
        for i in range(40):  # 40 records of over 200 bytes: two rolls and a compaction
            assert c.enqueue(bytes(200), key=str(i))[0] == "OK"
    finally:
        for sock in idle:
            sock.close()
    assert any(f.name.startswith("snap-") for f in tmp_path.iterdir())
    stop(proc, port)


def frames(data: bytes) -> int:
    count = off = 0
    while off + 4 <= len(data) and off + 4 + struct.unpack_from("<I", data, off)[0] <= len(data):
        off, count = off + 4 + struct.unpack_from("<I", data, off)[0], count + 1
    return count


def test_a_half_closed_connection_gets_every_reply(served):
    """The client sends its requests and shuts down its sending side. The server runs them all and answers."""
    _, port = served
    n = 20_000
    with socket.create_connection(("127.0.0.1", port), 10) as s:
        def send():
            s.sendall(b"".join(protocol.request(i, "stats", ()) for i in range(n)))
            s.shutdown(socket.SHUT_WR)
        sender = threading.Thread(target=send)
        sender.start()
        data = bytearray()
        while chunk := s.recv(1 << 20):
            data += chunk
        sender.join()
    assert frames(data) == n


def test_a_wall_clock_jump_does_not_drop_a_slow_reader(tmp_path):
    """The reader pauses 1.5 s with about 1 MiB of replies unsent. Meanwhile the server's wall clock jumps 11 s
    ahead, past STALL_MS. The stall timer must not see the jump."""
    code = ("import os, sys, time\nfrom duraq.disk import RealDisk\nfrom duraq.engine import Config\n"
            "from duraq.server import serve\nreal = time.time_ns\n"
            "time.time_ns = lambda: real() + 11 * 10**9 * os.path.exists(os.path.join(sys.argv[1], 'jump'))\n"
            "serve(RealDisk(sys.argv[1]), 0, Config(max_attempts=1))\n")
    proc, port = start(str(tmp_path), code)
    c = Client(port=port)
    c.enqueue(bytes(protocol.MAX_PAYLOAD), key="big")
    (job_id, attempt, _, _), = c.lease(1, 1000)[1]
    assert c.nack(job_id, attempt) == ("OK", "dead")
    n = 300  # 300 replies of 64 KiB: far more than the socket buffers hold
    with socket.create_connection(("127.0.0.1", port), 10) as s:
        s.sendall(b"".join(protocol.request(i, "dead_list", ()) for i in range(n)))
        time.sleep(0.5)
        (tmp_path / "jump").touch()
        time.sleep(1)
        data = bytearray()
        while frames(data) < n and (chunk := s.recv(1 << 20)):
            data += chunk
    assert frames(data) == n
    stop(proc, port)


class Interrupt(BaseException):
    pass


def interrupt(signum, frame):
    raise Interrupt


def test_an_interrupted_call_closes_the_connection(served):
    """An exception that is not an OSError, here from a signal handler, must not leave a reply behind in the socket
    for the next call."""
    proc, port = served
    c = Client(port=port)
    assert c.enqueue(b"a", key="a")[0] == "OK"
    proc.send_signal(signal.SIGSTOP)
    old = signal.signal(signal.SIGALRM, interrupt)
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.3)
        with pytest.raises(Interrupt):
            c.lease(1, 60_000)
    finally:
        signal.signal(signal.SIGALRM, old)
        proc.send_signal(signal.SIGCONT)
    assert c.sock is None and c.stats()[0] == "OK"


def test_a_short_lease_expires_on_time_while_the_server_is_idle(served):
    """The loop wakes at least every WAKE_MS, even when the next deadline it knew of was 20 s away."""
    _, port = served
    c = Client(port=port)
    assert c.enqueue(b"a", key="a")[0] == "OK" and c.enqueue(b"b", key="b")[0] == "OK"
    assert len(c.lease(1, 20_000)[1]) == 1
    c.stats()  # one more iteration: the loop's next deadline is now the 20 s one
    (job_id, _, _, _), = c.lease(1, 200)[1]
    time.sleep(2)  # the 200 ms lease ended at most WAKE_MS late, and its 1 s backoff is over
    assert [job[0] for job in c.lease(1, 1000)[1]] == [job_id]


# The client against a socket pair: the server's end sends given bytes and then stays open and silent.

PEERS = []


def wired(data: bytes) -> Client:
    c = Client(timeout=0.2)
    c.sock, peer = socket.socketpair()
    c.sock.settimeout(c.timeout)
    peer.sendall(data)
    PEERS.append(peer)
    return c


@pytest.mark.parametrize("data", [protocol.reply(7, "stats", ("OK", {}), 0), b"\x00\x00\x00\x03\x00\x01{"])
def test_a_wrong_reply_is_unknown_and_resets_the_client(data):
    c = wired(data)
    with pytest.raises(Unknown):
        c.stats()
    assert c.sock is None and not c.buf


def test_unknown_names_the_first_call_without_a_reply_and_keeps_the_replies_before_it():
    c = wired(protocol.reply(0, "lease", ("OK", [(5, 1, NOW, b"p")]), NOW))
    with pytest.raises(Unknown) as e:
        c.pipeline([("lease", (1, 1000)), ("ack", (5, 1))])
    assert (e.value.op, e.value.args, e.value.replies) == ("ack", (5, 1), [("OK", [(5, 1, NOW, b"p")])])


def test_unknown_says_what_happened_and_survives_pickle():
    """A worker in a process pool that raises Unknown: the pool pickles it back to the parent."""
    e = Unknown("ack", (5, 1), [("OK", None)])
    assert str(e) == "no reply to ack; it may or may not have run"
    copy = pickle.loads(pickle.dumps(e))
    assert (copy.op, copy.args, copy.replies, str(copy)) == ("ack", (5, 1), [("OK", None)], str(e))


def test_a_closed_server_end_is_unknown_at_once():
    c = wired(b"")
    PEERS[-1].shutdown(socket.SHUT_WR)  # the server's end sends no more; the request can still be sent
    outcome = []
    t = threading.Thread(target=lambda: outcome.append(pytest.raises(Unknown, c.stats)), daemon=True)
    t.start()
    t.join(2)
    assert outcome and not t.is_alive()


def test_generated_keys_differ_and_a_payload_of_64_kib_is_sent(monkeypatch):
    sent = []
    monkeypatch.setattr(Client, "call", lambda self, op, *args: sent.append(args) or ("OK", 1))
    monkeypatch.setattr(socket, "gethostname", lambda: "h\u00f4te-\u00e9" * 9)  # not ASCII: 3 bytes a character or more
    Client().enqueue(b"a")
    Client().enqueue(bytes(protocol.MAX_PAYLOAD))
    assert sent[0][1] != sent[1][1] and len(sent[1][0]) == protocol.MAX_PAYLOAD
    assert all(len(args[1]) <= 64 for args in sent)


# Added in the independent check of M4: one-line breaks that passed the suite.

def test_an_error_reply_also_waits_for_the_records_before_it():
    """DESIGN.md D3: every reply waits, errors too. A BAD_REQUEST computed after another connection's enqueue may
    depend on it, so it waits for that record's sync."""
    s = server()
    a, b = s.connect(), s.connect()
    a.inbuf += protocol.request(1, "enqueue", (b"p", b"k"))
    b.inbuf += protocol.frame({"id": 2, "op": "fly"})
    commit, s.engine.commit = s.engine.commit, lambda: s.engine.wal.durable_lsn  # a commit that synced nothing
    s.iterate(NOW)
    assert not a.out and not b.out
    s.engine.commit = commit
    s.iterate(NOW)
    assert replies(a) == [(1, "OK")] and replies(b) == [(2, "BAD_REQUEST")]


def test_accepted_sockets_do_not_block_and_are_watched_as_their_buffers_require():
    """An accepted socket must not block the loop. Reads are watched only below IN_MAX unread bytes: at IN_MAX a recv
    of 0 bytes would look like the end of the stream. Writes are watched while replies wait to be sent."""
    import selectors
    from duraq.server import IN_MAX, _accept, _send
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.setblocking(False)
        client = socket.create_connection(listener.getsockname(), 5)
        s, sel, socks = server(), selectors.DefaultSelector(), {}
        _accept(listener, s, sel, socks, NOW)
        (conn, (sock, _)), = socks.items()
        assert not sock.getblocking()
        conn.inbuf += bytes(IN_MAX)
        _send(conn, s, sel, socks, NOW)
        assert sel.get_map().get(sock) is None
        conn.inbuf.clear()
        conn.out += bytes(16 << 20)  # more than the socket buffers take
        _send(conn, s, sel, socks, NOW)
        assert conn.out and sel.get_key(sock).events & selectors.EVENT_WRITE
        sock.close()
        client.close()


def test_after_a_full_batch_the_next_iteration_runs_at_once(tmp_path):
    """Requests already read wait for no socket event. With a batch of 2 requests, 200 pipelined requests take 100
    iterations; a loop that slept WAKE_MS between them would take 10 s."""
    code = ("import sys\nimport duraq.server as s\nfrom duraq.disk import RealDisk\n"
            "s.Server.__init__.__defaults__ = (2, s.MAX_BATCH_BYTES)\ns.serve(RealDisk(sys.argv[1]), 0)\n")
    proc, port = start(str(tmp_path), code)
    c = Client(port=port)
    began = time.monotonic()
    assert len(c.pipeline([("stats", ())] * 200)) == 200
    assert time.monotonic() - began < 4
    c.close()
    stop(proc, port)


def test_the_client_reads_a_reply_with_several_full_payloads(served):
    """A lease reply can carry up to LIST_MAX payloads of 64 KiB; the client must accept more than one."""
    _, port = served
    c = Client(port=port)
    for key in ("a", "b"):
        assert c.enqueue(bytes(protocol.MAX_PAYLOAD), key=key)[0] == "OK"
    status, jobs = c.lease(2, 10_000)
    assert status == "OK" and [len(job[3]) for job in jobs] == [protocol.MAX_PAYLOAD] * 2


def test_serve_exits_with_1_when_recovery_refuses(tmp_path, capsys):
    from duraq.__main__ import main
    (tmp_path / "seg-00000000000000000001.log").write_bytes(bytes(100))  # a segment whose header is damaged
    assert main(["serve", "--dir", str(tmp_path), "--port", "0"]) == 1
    assert "recovery refuses to start" in capsys.readouterr().err


def test_serve_takes_a_host_and_max_attempts(tmp_path):
    """As chaos/Dockerfile runs it: on 0.0.0.0, the first line names that address and a client on 127.0.0.1 is
    served. With --max-attempts 1 the nack of the first lease makes the job dead (the default makes it retry)."""
    proc = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--host", "0.0.0.0",
                             "--port", "0", "--max-attempts", "1"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    STARTED.append(proc)
    port = int(re.search(r"serving on 0\.0\.0\.0:(\d+),", proc.stdout.readline()).group(1))
    c = Client(port=port)
    assert c.enqueue(b"x", key="x") == ("OK", 1)
    (job_id, attempt, _, _), = c.lease(1, 10_000)[1]
    assert c.nack(job_id, attempt) == ("OK", "dead")
    c.close()
    stop(proc, port)


def test_serve_binds_127_0_0_1_by_default(tmp_path):
    proc = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--port", "0"], cwd=ROOT,
                            stdout=subprocess.PIPE, text=True)
    STARTED.append(proc)
    line = proc.stdout.readline()
    assert line.startswith("duraq: serving on 127.0.0.1:"), line
    stop(proc, int(re.search(r":(\d+),", line).group(1)))


def test_max_attempts_below_1_is_refused(tmp_path):
    """In a subprocess with a timeout: if the check is broken, serve runs until it is stopped."""
    r = subprocess.run([sys.executable, "-m", "duraq", "serve", "--dir", str(tmp_path), "--port", "0",
                        "--max-attempts", "0"], cwd=ROOT, capture_output=True, text=True, timeout=10)
    assert r.returncode == 2 and "at least 1" in r.stderr and not list(tmp_path.iterdir()), r.stderr
