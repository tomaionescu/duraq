"""KILL2: KILL with a leader and a follower, two real processes on loopback (DESIGN.md 13 and 11.6).

Each cycle sends SIGKILL to the leader or the follower. A killed follower starts again. When the leader dies and
the follower is in sync (no UNSYNCED in its directory within 2 s), the operator fails over the first time and then in
half the cases: SIGTERM to the follower, `python -m duraq promote --dir` on its directory, then it serves on the
leader's port, and the old leader's directory starts as its follower. Clients use one port throughout. After the
drain, HC judges the history, and both directories must hold the same state at the same LSN. Process crash only.

    python tests/kill2.py ROUNDS CYCLES [SEED]   ROUNDS pairs of fresh directories, CYCLES kills in each
"""

import os
import random
import subprocess
import sys
import tempfile
import time
from collections import Counter

from duraq.disk import RealDisk
from duraq.engine import open_engine
from duraq.replica import UNSYNCED
from kill import CFG, ROOT, Round, now_ms, start


class Round2(Round):
    def __init__(self, root: str, seed: int) -> None:
        self.dirs = [os.path.join(root, "a"), os.path.join(root, "b")]  # the leader's, the follower's
        for d in self.dirs:
            os.mkdir(d)
        super().__init__(self.dirs[0], seed)
        self.kills = random.Random(seed)  # its own: the client threads draw from self.rng at any time
        self.follower, _ = start(self.dirs[1], 0, f"127.0.0.1:{self.port}")

    def cycle(self) -> None:
        assert self.follower.poll() is None, f"the follower exited with {self.follower.returncode}"
        if self.kills.random() < 0.5:
            self.follower.kill()
            self.follower.wait()
            self.counts["follower_kills"] += 1
            self.follower, _ = start(self.dirs[1], 0, f"127.0.0.1:{self.port}")
            return
        self.proc.kill()
        self.proc.wait()
        with self.lock:
            self.history.append(("crash", now_ms()))
        began = time.monotonic()
        while os.path.exists(os.path.join(self.dirs[1], UNSYNCED)) and time.monotonic() - began < 2:
            time.sleep(0.05)
        if (not self.counts["failovers"] or self.kills.random() < 0.5) and not os.path.exists(
                os.path.join(self.dirs[1], UNSYNCED)):
            self.follower.terminate()
            assert self.follower.wait(10) == 0
            promoted = subprocess.run([sys.executable, "-m", "duraq", "promote", "--dir", self.dirs[1]], cwd=ROOT,
                                      capture_output=True, text=True)
            assert promoted.returncode == 0, promoted.stderr
            self.dirs.reverse()
            self.root = self.dirs[0]
            self.follower = None
            self.counts["failovers"] += 1
        self.proc, _ = start(self.dirs[0], self.port)
        if self.follower is None:
            self.follower, _ = start(self.dirs[1], 0, f"127.0.0.1:{self.port}")

    def stop(self) -> None:
        """After the drain: the follower catches up, then both stop and must hold the same state at the same LSN."""
        time.sleep(1)
        super().stop()
        self.follower.terminate()
        assert self.follower.wait(10) == 0
        states = []
        for d in self.dirs:
            disk = RealDisk(d, sync="none")
            engine = open_engine(disk, CFG)
            disk.close()
            states.append((engine.wal.last_lsn, engine.state.encode(engine.wal.last_lsn)))
        assert states[0] == states[1], f"leader at LSN {states[0][0]}, follower at LSN {states[1][0]}, or other bytes"
        self.counts["lsn"] = states[0][0]

    def run(self, cycles: int) -> list[str]:
        try:
            return super().run(cycles)
        finally:
            self.follower.kill()  # does nothing after a clean stop
            self.follower.wait()


def main() -> None:
    rounds, cycles = int(sys.argv[1]), int(sys.argv[2])
    seed = int(sys.argv[3]) if len(sys.argv) > 3 else 0
    total, failed, began = Counter(), 0, time.monotonic()
    for r in range(rounds):
        with tempfile.TemporaryDirectory() as root:
            run = Round2(root, seed + r)
            bad = run.run(cycles)
        failed += bool(bad)
        total.update(run.counts)
        print(f"round {r}: seed {seed + r}, {dict(run.counts)}, {'OK' if not bad else bad[:5]}", flush=True)
    print(f"KILL2 (process crash only): {rounds} rounds, {failed} failed, {dict(total)}, "
          f"{time.monotonic() - began:.0f} s", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
