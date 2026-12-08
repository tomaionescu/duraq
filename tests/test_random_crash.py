"""RANDOM CRASH: random commands on the Engine with tiny segments, crashed at any disk operation.

Shares no code with sim.py, checker.py, crashenum.py or test_model.py. Each seed draws segments of
30 to 250 bytes, so commits roll and compact often, and also calls compact by hand. At random moments
it arms SimDisk.crash_at at a later disk operation, so the crash lands anywhere: in a commit, a roll,
a compaction, or the recovery after an earlier crash. The disk after the crash is SimDisk.crash_random.
A plain model of the queue (DESIGN.md 5.4, 7.3, 7.7) runs the same commands. After each recovery:
- every reply that was released is in the recovered log (its gate is at or below the last LSN);
- the recovered state equals the model after some prefix of the commands;
- recovering the same files again gives the same state.

    python tests/test_random_crash.py FIRST COUNT    runs COUNT seeds from FIRST
"""

import random
import sys

import duraq.state
from duraq.engine import Config, open_engine
from duraq.recovery import compact
from simdisk import Crash, SimDisk

WINDOW = 4  # small, so that snapshots hold a full window of done keys; patched into duraq.state


class Model:
    """jobs: id -> (payload, key, state, attempts, time_ms). The LSN counts records."""

    def __init__(self, cfg):
        self.cfg, self.lsn, self.jobs, self.keys, self.done = cfg, 0, {}, {}, []

    def frozen(self):
        return dict(self.jobs), dict(self.keys), list(self.done)

    def thaw(self, lsn, frozen):
        self.lsn = lsn
        self.jobs, self.keys, self.done = dict(frozen[0]), dict(frozen[1]), list(frozen[2])

    def remove(self, i):
        self.lsn += 1
        key = self.jobs.pop(i)[1]
        if key:
            self.done.append((i, key))
            if len(self.done) > WINDOW:
                old = self.done.pop(0)
                if self.keys.get(old[1]) == old[0]:
                    del self.keys[old[1]]

    def end(self, i, now):
        self.lsn += 1
        payload, key, _, attempts, _ = self.jobs[i]
        if attempts >= self.cfg.max_attempts:
            self.jobs[i] = (payload, key, "dead", attempts, self.jobs[i][4])
            return "dead"
        wait = min(self.cfg.backoff_base_ms * 2 ** (attempts - 1), self.cfg.backoff_cap_ms)
        self.jobs[i] = (payload, key, "ready", attempts, now + wait)
        return "retry"

    def enqueue(self, payload, key, now):
        if len(payload) > 64 * 1024 or len(key) > 64:
            return "BAD_REQUEST", None
        if key in self.keys:
            return "DUP", self.keys[key]
        if (len(self.jobs) >= self.cfg.max_jobs
                or sum(len(j[0]) + len(j[1]) for j in self.jobs.values()) + len(payload) + len(key) > self.cfg.max_bytes):
            return "BUSY", None
        self.lsn += 1
        self.jobs[self.lsn] = (payload, key, "ready", 0, now)
        if key:
            self.keys[key] = self.lsn
        return "OK", self.lsn

    def lease(self, n, lease_ms, now):
        if lease_ms < 1:
            return "BAD_REQUEST", None
        out = []
        for _, i in sorted((j[4], i) for i, j in self.jobs.items() if j[2] == "ready" and j[4] <= now):
            if len(out) == n or sum(j[2] == "leased" for j in self.jobs.values()) >= self.cfg.max_leased:
                break
            payload, key, _, attempts, _ = self.jobs[i]
            self.lsn += 1
            self.jobs[i] = (payload, key, "leased", attempts + 1, now + lease_ms)
            out.append((i, attempts + 1, now + lease_ms, payload))
        return "OK", out

    def check(self, i, attempt):
        if i not in self.jobs:
            return "GONE"
        return "OK" if self.jobs[i][2] == "leased" and self.jobs[i][3] == attempt else "STALE"

    def ack(self, i, attempt):
        status = self.check(i, attempt)
        if status == "OK":
            self.remove(i)
        return status, None

    def nack(self, i, attempt, now):
        status = self.check(i, attempt)
        return status, self.end(i, now) if status == "OK" else None

    def tick(self, now):
        for _, i in sorted((j[4], i) for i, j in self.jobs.items() if j[2] == "leased" and j[4] <= now):
            self.end(i, now)

    def dead_drop(self, i):
        if i not in self.jobs:
            return "GONE", None
        if self.jobs[i][2] != "dead":
            return "STALE", None
        self.remove(i)
        return "OK", None

    def dead_list(self):
        return "OK", [(i, j[0]) for i, j in sorted(self.jobs.items()) if j[2] == "dead"]


def engine_view(engine):
    names = {duraq.state.READY: "ready", duraq.state.LEASED: "leased", duraq.state.DEAD: "dead"}
    jobs = {i: (j.payload, j.key, names[j.state], j.attempts, j.time_ms) for i, j in engine.state.jobs.items()}
    return jobs, dict(engine.state.keys), list(engine.state.done)


def recover_until_up(disk, cfg, rng, counts):
    """Recover, crashing inside recovery at random. Returns the disk and the engine."""
    while True:
        if rng.random() < 0.3:
            disk.crash_at = disk.ops + rng.randint(0, 6)
        try:
            engine = open_engine(disk, cfg)
        except Crash:
            counts["recovery crashes"] += 1
            disk = disk.crash_random(rng)
            continue
        disk.crash_at = None
        return disk, engine


def run(seed, steps=120, counts=None):
    counts = counts if counts is not None else {}
    for k in ("crashes", "recovery crashes", "compaction crashes", "rolls", "compactions", "snapshot restarts"):
        counts.setdefault(k, 0)
    rng = random.Random(seed)
    cfg = Config(max_attempts=rng.randint(1, 3), backoff_base_ms=rng.choice([1, 20]), backoff_cap_ms=50,
                 max_jobs=rng.choice([4, 50]), max_bytes=rng.choice([30, 10**6]), max_leased=rng.choice([2, 50]),
                 segment_bytes=rng.choice([30, 60, 120, 250]))
    disk = SimDisk()
    engine, model = open_engine(disk, cfg), Model(cfg)
    history = {0: model.frozen()}  # LSN at a command boundary -> model state; pruned below durable
    held, must, now, seen = [], 0, 1000, [(1, 1)]  # held: gates of unreleased replies; must: released gates

    def crashed():
        nonlocal disk, engine, held, history
        counts["crashes"] += 1
        counts["snapshot restarts"] += any(n.endswith(".snap") for n in disk.names())
        disk, engine = recover_until_up(disk.crash_random(rng), cfg, rng, counts)
        lsn = engine.wal.last_lsn
        where = f"seed {seed} step {step}"
        assert must <= lsn, f"{where}: a released reply at LSN {must} is lost; recovered to {lsn}"
        assert lsn in history, f"{where}: recovered to LSN {lsn}, inside a command (boundaries {sorted(history)})"
        assert engine_view(engine) == history[lsn], f"{where}: the state at LSN {lsn} is not the model's"
        files = {n: disk.read(n) for n in disk.names()}
        assert engine_view(open_engine(SimDisk(files), cfg)) == history[lsn], f"{where}: a second recovery differs"
        model.thaw(lsn, history[lsn])
        history = {lsn: history[lsn]}
        held = []

    for step in range(steps):
        if rng.random() < 0.08 and disk.crash_at is None:
            disk.crash_at = disk.ops + rng.randint(0, 30)  # fires at a later disk operation, wherever it is
        now += rng.randint(-50, 150)
        r = rng.random()
        segment, by_hand = engine.wal.segment, False
        try:
            if r < 0.2:
                durable = engine.commit()
                counts["rolls"] += engine.wal.segment != segment
                counts["compactions"] += engine.wal.segment != segment and engine.wal.sealed == 0
                must = max([must] + [g for g in held if g <= durable])  # these replies are released
                held = [g for g in held if g > durable]
                history = {k: v for k, v in history.items() if k >= durable}
                if r >= 0.15:  # a compaction by hand, at any commit boundary
                    by_hand = True
                    compact(engine.wal.disk, engine.state, engine.wal)
                    counts["compactions"] += 1
                continue
            if r < 0.22:
                disk.crash_at = disk.ops
                engine.commit()  # raises Crash at once
        except Crash:
            counts["compaction crashes"] += by_hand or engine.wal.segment != segment  # after the roll
            crashed()
            continue
        if r < 0.45:
            cmd = ("enqueue", rng.randbytes(rng.choice([0, 1, 5, 12])), rng.choice([b"", b"", b"a", b"b", b"c", b"d", b"e"]), now)
        elif r < 0.6:
            cmd = ("lease", rng.randint(1, 3), rng.choice([0, 30, 200]), now)
        elif r < 0.78:
            i, a = rng.choice(seen)
            cmd = ("ack", i, a + rng.choice([0, 0, -1])) if rng.random() < 0.6 else ("nack", i, a, now)
        elif r < 0.84:
            cmd = ("dead_drop", rng.choice(seen)[0])
        elif r < 0.88:
            cmd = ("dead_list",)
        else:
            cmd = ("tick", now)
        if cmd[0] == "tick":
            engine.tick(now)
            model.tick(now)
        else:
            reply, gate = getattr(engine, cmd[0])(*cmd[1:])
            want = getattr(model, cmd[0])(*cmd[1:])
            assert reply == want, f"seed {seed} step {step} {cmd}: engine {reply}, model {want}"
            assert gate == model.lsn, f"seed {seed} step {step} {cmd}: gate {gate}, model LSN {model.lsn}"
            held.append(gate)
            if cmd[0] == "lease" and reply[1]:
                seen += [(i, a) for i, a, _, _ in reply[1]]
        assert engine.wal.last_lsn == model.lsn, f"seed {seed} step {step} {cmd}"
        history[model.lsn] = model.frozen()
    return counts


def test_random_crashes_match_the_model(monkeypatch):
    monkeypatch.setattr(duraq.state, "WINDOW", WINDOW)
    counts = {}
    for seed in range(400):
        run(seed, counts=counts)
    assert all(counts.values()), counts  # every kind of event happened


if __name__ == "__main__":
    duraq.state.WINDOW = WINDOW
    first, count = int(sys.argv[1]), int(sys.argv[2])
    counts, failed = {}, []
    for seed in range(first, first + count):
        try:
            run(seed, counts=counts)
        except AssertionError as e:
            failed.append(seed)
            print(e)
    print(f"RANDOM CRASH: seeds {first} to {first + count - 1}, {len(failed)} failed: {failed[:20]}, {counts}")
