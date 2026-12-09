"""KILL: the real server on the real disk, killed with SIGKILL at random moments and restarted (DESIGN.md 9.2).

Producers, workers and an operator run in threads with the real client and record a history; the checker
judges it after a drain. Process crash only: a killed process loses no page cache, so this cannot find a
missing sync. It tests recovery, restart and the client's unknown outcomes on real files and sockets.

    python tests/kill.py ROUNDS CYCLES [SEED]   ROUNDS fresh directories, CYCLES kills in each
"""

import pathlib
import random
import re
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter

from checker import check, lost_enqueues
from duraq.client import Client, Unknown
from duraq.engine import Config

# Small segments, so that rolls and compactions happen; short backoff, so that the drain is quick.
CFG = Config(max_attempts=4, backoff_base_ms=20, backoff_cap_ms=200, segment_bytes=4096)
LEASE_MS = 1000
ROOT = pathlib.Path(__file__).resolve().parent.parent
SERVE = ("import sys\nfrom duraq.disk import RealDisk\nfrom duraq.engine import Config\nfrom duraq.server import serve\n"
         "follow = sys.argv[3] if len(sys.argv) > 3 else None\n"
         f"serve(RealDisk(sys.argv[1]), int(sys.argv[2]), Config(**{CFG.__dict__!r}), follow=follow)\n")


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def start(root: str, port: int, *follow: str) -> tuple[subprocess.Popen, int]:
    proc = subprocess.Popen([sys.executable, "-c", SERVE, root, str(port), *follow], cwd=ROOT,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = proc.stdout.readline()
    match = re.search(r"127\.0\.0\.1:(\d+)", line)
    if not match:  # stop it first: its stderr ends only when it does
        proc.kill()
        raise RuntimeError(f"the server did not start: {line}{proc.communicate()[1]}")
    return proc, int(match.group(1))


class Round:
    def __init__(self, root: str, seed: int) -> None:
        self.rng = random.Random(seed)
        self.root, self.history, self.lock = root, [], threading.Lock()
        self.ops = 0
        self.proc, self.port = start(root, 0)
        self.producing = True  # producers start new jobs
        self.working = True  # workers lease
        self.busy = 0  # producers and finishes without a definite reply yet
        self.counts = Counter()

    def call(self, client: Client, op: str, *args):
        """One recorded request. The reply, or None if it was refused (not sent) or its outcome is unknown."""
        with self.lock:
            op_id, self.ops = self.ops, self.ops + 1
            self.history.append(("invoke", now_ms(), op_id, op, args))
        try:
            reply = client.call(op, *args)
        except Unknown:
            event, reply = ("unknown", now_ms(), op_id), None
        except OSError:
            event, reply = ("error", now_ms(), op_id), None
        else:
            event = ("ok", now_ms(), op_id, reply)
        with self.lock:
            self.history.append(event)
            self.counts[event[0]] += 1
        return reply

    def until_definite(self, client: Client, op: str, *args):
        while (reply := self.call(client, op, *args)) is None and self.working:  # a failed round ends, not hangs
            time.sleep(0.02)
        return reply

    def produce(self, p: int) -> None:
        client, i = Client(port=self.port, timeout=2), 0
        while self.producing:
            key = f"{p}.{i}".encode()
            with self.lock:
                self.busy += 1
            while (reply := self.until_definite(client, "enqueue", b"job " + key, key)) and reply[0] == "BUSY":
                time.sleep(0.05)
            with self.lock:
                self.busy -= 1
            i += 1
            time.sleep(self.rng.uniform(0, 0.01))

    def work(self, w: int) -> None:
        client, rng = Client(port=self.port, timeout=2), random.Random(w)
        while self.working:
            reply = self.call(client, "lease", rng.randint(1, 3), LEASE_MS)
            if not reply:
                time.sleep(0.02)
                continue
            for job_id, attempt, _, _ in reply[1]:
                r = rng.random()
                if r < 0.05:
                    time.sleep((LEASE_MS + rng.randint(1, 300)) / 1000)  # paused past the lease
                    with self.lock:
                        self.counts["pauses"] += 1
                with self.lock:
                    self.busy += 1
                self.until_definite(client, "nack" if r > 0.9 else "ack", job_id, attempt)
                with self.lock:
                    self.busy -= 1
            time.sleep(rng.uniform(0, 0.01))

    def operate(self) -> None:
        client, rng = Client(port=self.port, timeout=2), random.Random(-1)
        while self.working:
            reply = self.call(client, "dead_list")
            for job_id, _ in reply[1] if reply else []:
                if rng.random() < 0.5:
                    self.until_definite(client, "dead_drop", job_id)
            time.sleep(0.3)

    def cycle(self) -> None:
        self.proc.kill()
        self.proc.wait()
        with self.lock:
            self.history.append(("crash", now_ms()))
        self.proc, _ = start(self.root, self.port)

    def run(self, cycles: int) -> list[str]:
        try:
            return self._run(cycles)
        finally:
            self.proc.kill()  # does nothing after a clean stop; after a failure no server outlives the round
            self.proc.wait()

    def stop(self) -> None:
        self.proc.terminate()
        assert self.proc.wait(10) == 0

    def _run(self, cycles: int) -> list[str]:
        threads = [threading.Thread(target=self.produce, args=(p,)) for p in range(2)]
        threads += [threading.Thread(target=self.work, args=(w,)) for w in range(3)]
        threads.append(threading.Thread(target=self.operate))
        for t in threads:
            t.start()
        try:
            for _ in range(cycles):
                time.sleep(self.rng.uniform(0.05, 0.5))
                self.cycle()
            self.producing = False
            admin = Client(port=self.port, timeout=10)
            began = time.monotonic()
            while True:  # drain: every job acked, dropped or dead, and every producer and finish answered
                assert time.monotonic() - began < 120, "the queue did not drain"
                stats = admin.stats()[1]
                if not self.busy and stats["leased"] == 0 and stats["jobs"] == len(admin.dead_list()[1]):
                    break
                time.sleep(0.1)
        finally:
            self.producing = self.working = False
            for t in threads:
                t.join()
        assert self.busy == 0
        dead = self.call(Client(port=self.port), "dead_list")
        assert dead and len(dead[1]) < 256, "the last dead_list must list every dead job"
        self.stop()
        ops = {e[2]: e for e in self.history if e[0] == "invoke"}
        jobs = {op[4][1] for op in ops.values() if op[3] == "enqueue"}
        # Signs that the kills hit a busy server: enqueues that ran but lost their reply, and acks after a pause.
        stale = sum(e[0] == "ok" and ops[e[2]][3] == "ack" and e[3][0] == "STALE" for e in self.history)
        self.counts.update(kills=cycles, jobs=len(jobs), dead=len(dead[1]), lost_replies=lost_enqueues(self.history),
                           stale_acks=stale)
        return check(self.history, CFG)


def main() -> None:
    rounds, cycles = int(sys.argv[1]), int(sys.argv[2])
    seed = int(sys.argv[3]) if len(sys.argv) > 3 else 0
    total, failed, began = Counter(), 0, time.monotonic()
    for r in range(rounds):
        with tempfile.TemporaryDirectory() as root:
            run = Round(root, seed + r)
            bad = run.run(cycles)
        failed += bool(bad)
        total.update(run.counts)
        print(f"round {r}: seed {seed + r}, {dict(run.counts)}, {'OK' if not bad else bad[:5]}", flush=True)
    print(f"KILL (process crash only): {rounds} rounds, {failed} failed, {dict(total)}, "
          f"{time.monotonic() - began:.0f} s", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
