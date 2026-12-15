"""B3, B7 and B10: the server on loopback, driven by load generators in other processes.

B3   Closed loop: N clients (1, 4, 16, 64, 256), each one connection with one request in flight, cycling
     enqueue (100 B payload, a key) -> lease(1) -> ack. Sync modes full and none. Then open loop in mode full:
     jobs arrive at fixed times at 50, 80 and 95% of the best closed-loop job rate, spread over 64 connections
     that pipeline; each job is enqueue, then lease, then ack. Latency of an open-loop job counts from its
     scheduled arrival, so a slow reply cannot hide queueing.
B7   64 closed-loop clients that only enqueue, on a server that recovered 100,000 jobs at start, with the
     garbage collector on, frozen after recovery (gc.freeze), and off. Loop-time histogram and GC pauses.
B10  B3 (closed loop, then open loop at its own best rate) with the same server loop over a sqlite3 table
     (bench/sqlite_engine.py), journal modes wal and delete, PRAGMA fullfsync=ON.
B12  B3 in mode full (closed loop, then open loop), alone and with a follower: a second process,
     `python -m duraq serve --follow`, on loopback, on the same drive. A reply waits for the follower's sync too.
     Each run starts once the follower is in sync (its UNSYNCED file is gone).

The server runs in a child process; each loop iteration is timed (Server.iterate and the commit in it), and the
records of each commit are counted. Raw results: quantile sketches (1,001 points, the last is the maximum).

    python bench/server_bench.py b3|b7|b10|b12 [--runs 5] [--seconds 4]
        [--clients 1 4 16 64 256] [--shares 0.5 0.8 0.95] [--preload 100000]   fewer or smaller cases, for a smoke run
    python bench/server_bench.py --table bench/results/b3-TIME.json.gz
"""

import argparse
import gc
import json
import multiprocessing
import os
import re
import selectors
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import load, machine, save  # noqa: E402
from duraq import protocol  # noqa: E402
from duraq.disk import RealDisk  # noqa: E402
from duraq.engine import Config, Engine, open_engine  # noqa: E402

PAYLOAD = bytes(100)
LEASE_MS = 30_000
GENERATORS = 4  # load processes
WARMUP_NS = 500_000_000


def sketch(samples: list[int]) -> list[int]:
    s = sorted(samples)
    return [s[min(len(s) - 1, len(s) * i // 1000)] for i in range(1000)] + [s[-1]] if s else []


def q(points: list[int], p: float) -> int:
    return points[min(1000, round(p * 1000))] if points else 0


# The server child.

def serve_child(root: str, engine: str, sync: str, gc_mode: str, out: str) -> None:
    """Run the real serve() with timers around Server.iterate and the engine's commit. Writes the raw timings."""
    import duraq.server as server
    loop: list[tuple[int, int, int, int]] = []  # (start, iterate ns, commit ns, records committed)
    pauses: list[tuple[int, int, int]] = []  # (start, generation, ns)
    last = [0, 0, 0]  # commit ns and records of this iteration; start of the GC pass
    if engine == "duraq":
        cls = Engine
    else:
        from sqlite_engine import SqliteEngine as cls
        server.open_engine = lambda disk, cfg: cls(os.path.join(root, "queue.db"), engine.split("-")[1])
    commit, iterate = cls.commit, server.Server.iterate

    def timed_commit(self) -> int:
        n, t = len(self.wal.pending), time.monotonic_ns()
        durable = commit(self)
        last[0:2] = time.monotonic_ns() - t, n
        return durable

    def timed_iterate(self, wall_ms: int, mono_ms: int | None = None):
        last[0:2], t = (0, 0), time.monotonic_ns()
        deadline = iterate(self, wall_ms, mono_ms)
        loop.append((t, time.monotonic_ns() - t, last[0], last[1]))
        return deadline

    def on_gc(phase: str, info: dict) -> None:
        if phase == "start":
            last[2] = time.monotonic_ns()
        else:
            pauses.append((last[2], info["generation"], time.monotonic_ns() - last[2]))

    cls.commit, server.Server.iterate = timed_commit, timed_iterate
    if gc_mode == "freeze":
        recover = server.open_engine
        server.open_engine = lambda disk, cfg: (recover(disk, cfg), gc.freeze())[0]
    elif gc_mode == "off":
        gc.disable()
    gc.callbacks.append(on_gc)
    server.serve(RealDisk(root, sync=sync), 0, Config(max_jobs=10_000_000, max_bytes=1 << 34))
    with open(out, "w") as f:
        json.dump({"loop": loop, "gc": pauses}, f)


def summarize(raw: dict, span: tuple[int, int]) -> dict:
    """Server timings inside the generators' measuring window."""
    loop = [x for x in raw["loop"] if span[0] <= x[0] < span[1]]
    busy = [x for x in loop if x[3]]
    pauses = [x for x in raw["gc"] if span[0] <= x[0] < span[1]]
    return {"seconds": (span[1] - span[0]) / 1e9, "iterations": len(loop), "commits": len(busy),
            "batches": dict(Counter(x[3] for x in busy)),
            "iterate_ns": sketch([x[1] for x in busy]), "commit_ns": sketch([x[2] for x in busy]),
            "outside_commit_ns": sketch([x[1] - x[2] for x in busy]),
            "period_ns": sketch([b[0] - a[0] for a, b in zip(loop, loop[1:])]),
            "gc": {str(g): sketch([ns for _, gen, ns in pauses if gen == g]) for g in (0, 1, 2)},
            "gc_counts": dict(Counter(str(gen) for _, gen, _ in pauses))}


class Served:
    def __init__(self, root: str, engine: str, sync: str, gc_mode: str = "on", follower: str | None = None) -> None:
        self.out = os.path.join(root, "server.json")
        self.proc = subprocess.Popen([sys.executable, __file__, "--serve", root, engine, sync, gc_mode, self.out],
                                     stdout=subprocess.PIPE, text=True)
        self.port = int(re.search(r":(\d+),", self.proc.stdout.readline()).group(1))
        self.follower = None
        if follower:  # the follower's directory; its first line comes after it made UNSYNCED
            self.follower = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", follower, "--port", "0",
                                              "--follow", f"127.0.0.1:{self.port}"], stdout=subprocess.PIPE, text=True,
                                             cwd=os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
            self.follower.stdout.readline()
            began = time.monotonic()
            while os.path.exists(os.path.join(follower, "UNSYNCED")):
                assert time.monotonic() - began < 30, "the follower did not get in sync"
                time.sleep(0.01)

    def stop(self) -> dict:
        self.proc.send_signal(signal.SIGTERM)
        assert self.proc.wait(60) == 0
        if self.follower:
            self.follower.send_signal(signal.SIGTERM)
            assert self.follower.wait(60) == 0
        with open(self.out) as f:
            return json.load(f)


def window(parts: list[dict]) -> tuple[int, int]:
    return min(p["window"][0] for p in parts), max(p["window"][1] for p in parts)


# The load generators. Each runs in its own process.

def _connect(port: int) -> socket.socket:
    """A connection the server has accepted: one stats round trip proves it."""
    for attempt in range(100):
        s = socket.socket()
        try:
            s.connect(("127.0.0.1", port))
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            s.sendall(protocol.request(0, "stats", ()))
            buf = bytearray()
            while not list(_replies(s, buf)):
                pass
            return s
        except OSError:  # the listen queue (129 here) was full while the server was inside a commit: reset
            s.close()
            if attempt == 99:
                raise
            time.sleep(0.01)


def _replies(sock: socket.socket, buf: bytearray):
    data = sock.recv(1 << 20)
    if not data:
        raise ConnectionError("the server closed a connection")
    buf += data
    while got := protocol.parse(buf, protocol.MAX_REPLY):
        del buf[:got[2]]
        yield got


def closed(port: int, clients: int, seconds: float, only_enqueue: bool, tag: int) -> dict:
    sel = selectors.DefaultSelector()
    lat: dict[str, list[int]] = {"enqueue": [], "lease": [], "ack": []}
    state = {}  # socket -> [buffer, op, sent ns, keys made]
    done, n = 0, 0

    def send(sock, op, args):
        state[sock][1:3] = op, time.monotonic_ns()
        sock.sendall(protocol.request(0, op, args))

    def enqueue(sock):
        nonlocal n
        n += 1
        send(sock, "enqueue", (PAYLOAD, f"{tag}-{n}".encode()))

    for _ in range(clients):
        sock = _connect(port)
        state[sock] = [bytearray(), None, 0]
        sel.register(sock, selectors.EVENT_READ)
    for sock in state:
        enqueue(sock)
    start = time.monotonic_ns()
    end = start + WARMUP_NS + int(seconds * 1e9)
    while time.monotonic_ns() < end:
        for key, _ in sel.select(0.5):
            sock = key.fileobj
            for header, payload, _ in _replies(sock, state[sock][0]):
                op, sent = state[sock][1], state[sock][2]
                now = time.monotonic_ns()
                if now - start > WARMUP_NS:
                    lat[op].append(now - sent)
                    done += op == "ack" or only_enqueue
                status, value = protocol.reply_value(op, header, payload)
                assert status == "OK", (op, status)
                if op == "enqueue" and not only_enqueue:
                    send(sock, "lease", (1, LEASE_MS))
                elif op == "lease" and value:
                    send(sock, "ack", (value[0][0], value[0][1]))
                else:
                    enqueue(sock)
    for sock in state:
        sock.close()
    return {"jobs": done, "seconds": seconds, "window": (start + WARMUP_NS, end),
            **{op: sketch(v) for op, v in lat.items()}}


def open_loop(port: int, conns: int, rate: float, seconds: float, tag: int) -> dict:
    """Jobs arrive at fixed times; each is enqueue, lease, ack, pipelined on one of the connections."""
    sel = selectors.DefaultSelector()
    socks = [_connect(port) for _ in range(conns)]
    state = {s: [bytearray(), []] for s in socks}  # socket -> [buffer, FIFO of (op, sent ns, arrival ns)]
    for s in socks:
        sel.register(s, selectors.EVENT_READ)
    lat: dict[str, list[int]] = {"enqueue": [], "lease": [], "ack": [], "job": [], "send_lag": []}
    total = int(rate * seconds)
    start = time.monotonic_ns() + 100_000_000
    sent = outstanding = 0

    def send(sock, op, args, arrival):
        nonlocal outstanding
        state[sock][1].append((op, time.monotonic_ns(), arrival))
        sock.sendall(protocol.request(0, op, args))
        outstanding += 1

    while sent < total or outstanding:
        now = time.monotonic_ns()
        assert now - start < (seconds + 20) * 1e9, "open loop did not finish"
        while sent < total and start + int(sent * 1e9 / rate) <= now:
            arrival = start + int(sent * 1e9 / rate)
            lat["send_lag"].append(now - arrival)
            send(socks[sent % conns], "enqueue", (PAYLOAD, f"{tag}-{sent}".encode()), arrival)
            sent += 1
        wait = max(0, start + int(sent * 1e9 / rate) - now) / 1e9 if sent < total else 0.5
        for key, _ in sel.select(wait):
            sock = key.fileobj
            for header, payload, _ in _replies(sock, state[sock][0]):
                op, at, arrival = state[sock][1].pop(0)
                outstanding -= 1
                t = time.monotonic_ns()
                lat[op].append(t - at)
                status, value = protocol.reply_value(op, header, payload)
                assert status == "OK", (op, status)
                if op == "enqueue":
                    send(sock, "lease", (1, LEASE_MS), arrival)
                elif op == "lease":
                    for job_id, attempt, _, _ in value:
                        send(sock, "ack", (job_id, attempt), arrival)
                    if not value:  # another connection's lease took this job; take the next one
                        send(sock, "lease", (1, LEASE_MS), arrival)
                else:
                    lat["job"].append(t - arrival)
    for s in socks:
        s.close()
    return {"jobs": len(lat["job"]), "seconds": seconds, "rate": rate, "window": (start, time.monotonic_ns()),
            **{op: sketch(v) for op, v in lat.items()}}


def generate(pool, fn, port: int, parts: list[tuple]) -> list[dict]:
    return pool.starmap(fn, [(port, *p, i) for i, p in enumerate(parts)])


def split(n: int) -> list[int]:
    k = min(GENERATORS, n)
    return [n // k + (i < n % k) for i in range(k)]


# The benchmarks.

def run_closed(pool, root_dir, engine, sync, clients, seconds, only_enqueue=False, gc_mode="on", preload=0,
               follow=False):
    with tempfile.TemporaryDirectory(dir=root_dir) as root, tempfile.TemporaryDirectory(dir=root_dir) as follower:
        if preload:
            disk = RealDisk(root, sync="none")
            e = open_engine(disk, Config(max_jobs=10_000_000))
            for i in range(preload):
                e.enqueue(PAYLOAD, f"pre-{i}".encode(), 1)
                if i % 4096 == 4095:
                    e.commit()
            e.commit()
            disk.close()
        load = os.getloadavg()
        served = Served(root, engine, sync, gc_mode, follower if follow else None)
        try:
            parts = generate(pool, closed, served.port, [(c, seconds, only_enqueue) for c in split(clients)])
        finally:
            raw = served.stop()
    return {"load": load, "clients": clients, "jobs": sum(p["jobs"] for p in parts), "generators": parts,
            "server": summarize(raw, window(parts))}


def run_open(pool, root_dir, engine, rate, seconds, follow=False):
    with tempfile.TemporaryDirectory(dir=root_dir) as root, tempfile.TemporaryDirectory(dir=root_dir) as follower:
        load = os.getloadavg()
        served = Served(root, engine, "full", follower=follower if follow else None)
        try:
            parts = generate(pool, open_loop, served.port, [(16, rate / GENERATORS, seconds)] * GENERATORS)
        finally:
            raw = served.stop()
    return {"load": load, "rate": rate, "jobs": sum(p["jobs"] for p in parts), "generators": parts,
            "server": summarize(raw, window(parts))}


def best_rate(rows: list[dict]) -> float:
    by_clients: dict[int, list[float]] = {}
    for r in rows:
        by_clients.setdefault(r["clients"], []).append(r["jobs"] / r["generators"][0]["seconds"])
    return max(statistics.median(v) for v in by_clients.values())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("which", nargs="?", choices=["b3", "b7", "b10", "b12"])
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--dir", default=None)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4, 16, 64, 256])  # closed loop, B3, B10, B12
    parser.add_argument("--shares", type=float, nargs="+", default=[0.5, 0.8, 0.95])  # open loop, of the best rate
    parser.add_argument("--preload", type=int, default=100_000)  # jobs recovered at start, B7
    parser.add_argument("--table")
    parser.add_argument("--serve", nargs=5)
    args = parser.parse_args()
    if args.serve:
        return serve_child(*args.serve)
    if args.table:
        print(table(load(args.table)))
        return
    result = {"meta": machine(), "runs": args.runs, "seconds": args.seconds, "preload": args.preload, "rows": []}
    rows = result["rows"]
    with multiprocessing.get_context("spawn").Pool(GENERATORS) as pool:
        if args.which in ("b3", "b10", "b12"):
            engines = {"b3": [("duraq", "full"), ("duraq", "none")], "b12": [("duraq", "full"), ("follower", "full")],
                       "b10": [("sqlite-wal", "full"), ("sqlite-delete", "full")]}[args.which]
            for label, sync in engines:
                engine, follow = ("duraq", True) if label == "follower" else (label, False)
                closed_rows = []
                for clients in args.clients:
                    for _ in range(args.runs):
                        row = run_closed(pool, args.dir, engine, sync, clients, args.seconds, follow=follow)
                        closed_rows.append(row | {"kind": "closed", "engine": label, "sync": sync})
                        print(label, sync, clients, row["jobs"], f"load {row['load'][0]:.0f}", flush=True)
                rows += closed_rows
                if sync == "none":
                    continue
                top = best_rate(closed_rows)
                for share in args.shares:
                    for _ in range(args.runs):
                        row = run_open(pool, args.dir, engine, top * share, args.seconds, follow)
                        rows.append(row | {"kind": "open", "engine": label, "sync": sync, "share": share})
                        print(label, "open", share, row["jobs"], f"load {row['load'][0]:.0f}", flush=True)
        else:
            for gc_mode in ("on", "freeze", "off"):
                for _ in range(args.runs):
                    row = run_closed(pool, args.dir, "duraq", "full", 64, args.seconds * 2.5, True, gc_mode, args.preload)
                    rows.append(row | {"kind": "b7", "engine": "duraq", "sync": "full", "gc": gc_mode})
                    print("gc", gc_mode, row["jobs"], f"load {row['load'][0]:.0f}", flush=True)
    print(f"wrote bench/results/{save(args.which, result).name}")
    print(table(result))


def table(result: dict) -> str:
    """Values of the median run by jobs/s for each row; ranges over the runs."""
    groups: dict[tuple, list[dict]] = {}
    for r in result["rows"]:
        groups.setdefault((r["kind"], r["engine"], r["sync"], r.get("clients"), r.get("share"), r.get("gc")),
                          []).append(r)
    ms = lambda ns: f"{ns / 1e6:.1f}"  # noqa: E731
    seconds = result["rows"][0]["generators"][0]["seconds"]
    lines = [f"Runs: {result['runs']} per row, {seconds:g} s each after 0.5 s of warm-up. Load average "
             f"(1 min) when the runs started: {min(r['load'][0] for r in result['rows']):.0f} to "
             f"{max(r['load'][0] for r in result['rows']):.0f}. Values from the median run by jobs/s.", "",
             "| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s "
             "| Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms "
             "| GC passes gen 0 / 1 / 2 | Longest GC pass ms |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for key, rs in groups.items():
        kind, engine, sync, clients, share, gc_mode = key
        seconds = rs[0]["generators"][0]["seconds"]
        # An open run always finishes the same jobs; its rate is what it achieved, over the time it took.
        rates = [r["jobs"] / (r["server"]["seconds"] if kind == "open" else seconds) for r in rs]
        r = sorted(rs, key=lambda r: r["jobs"])[(len(rs) - 1) // 2]
        server = r["server"]
        sizes = sorted(int(k) for k in server["batches"] for _ in range(server["batches"][k]))
        ops = sorted(x for g in r["generators"] for op in ("enqueue", "lease", "ack") for x in g[op])
        lease = sorted(x for g in r["generators"] for x in g["lease"])
        job = sorted(x for g in r["generators"] for x in g.get("job", []))
        pick = lambda s, p: s[min(len(s) - 1, int(p * len(s)))] if s else 0  # noqa: E731
        who = f"{clients} client{'s' * (clients > 1)}" if kind != "open" else f"{share:.0%} ({r['rate']:,.0f} jobs/s offered, done in {server['seconds']:.2f} s)"
        if kind == "b7":
            who = f"64 enqueuers, gc {gc_mode}"
        longest = max((g[-1] for g in server["gc"].values() if g), default=0)
        lines.append(
            f"| {kind} | {engine} | {sync} | {who} | {statistics.median(rates):,.0f} | {min(rates):,.0f} to "
            f"{max(rates):,.0f} | {pick(sizes, 0.5)} / {sizes[-1] if sizes else 0} | "
            f"{server['commits'] / server['seconds']:,.0f} | {ms(pick(ops, 0.5))} / {ms(pick(ops, 0.99))} / "
            f"{ms(ops[-1] if ops else 0)} | " + (f"{ms(pick(lease, 0.5))} / {ms(pick(lease, 0.99))}" if lease else "-") + " | "
            + (f"{ms(pick(job, 0.5))} / {ms(pick(job, 0.99))} / {ms(job[-1])}" if job else "-")
            + f" | {ms(q(server['outside_commit_ns'], 0.5))} / {ms(q(server['outside_commit_ns'], 0.99))} / "
            f"{ms(q(server['outside_commit_ns'], 1))} | "
            + " / ".join(str(server["gc_counts"].get(g, 0)) for g in "012") + f" | {ms(longest)} |")
    return "\n".join(lines)


if __name__ == "__main__":
    main()
