"""Random power losses, checked against a second implementation of the model of DESIGN.md 2.1.

It shares no code with simdisk.py or crashenum.py. Each seed runs a random workload, cuts the power at
a random disk operation (also inside recovery), samples one post-crash disk from the model, recovers,
and checks that every acknowledged record is there, in order and unchanged, and that nothing else is.
"""

import random

from duraq.recovery import recover

SECTOR = 512


class PowerLoss(Exception):
    pass


class File:
    def __init__(self, data: bytes = b"") -> None:
        self.durable = data  # as of the last sync that returned
        self.pending = []  # ("append", bytes) or ("truncate", int), in issue order
        self.data = data  # what reads see


class ModelDisk:
    """Implements Disk. Operation number cut_at raises PowerLoss instead of running."""

    def __init__(self, files: dict[str, bytes], cut_at: int) -> None:
        self.live = {name: File(data) for name, data in files.items()}
        self.dir_durable = dict(self.live)
        self.dir_pending = []  # ("create" | "unlink", name, File)
        self.count = 0
        self.cut_at = cut_at

    def _step(self) -> None:
        if self.count == self.cut_at:
            raise PowerLoss
        self.count += 1

    def _file(self, name: str) -> File:
        if name not in self.live:
            raise FileNotFoundError(name)
        return self.live[name]

    def names(self) -> list[str]:
        return sorted(self.live)

    def read(self, name: str) -> bytes:
        return self._file(name).data

    def create(self, name: str) -> None:
        self._step()
        if name in self.live:
            raise FileExistsError(name)
        self.live[name] = File()
        self.dir_pending.append(("create", name, self.live[name]))

    def append(self, name: str, data: bytes) -> None:
        self._step()
        f = self._file(name)
        f.data += data
        f.pending.append(("append", bytes(data)))

    def truncate(self, name: str, size: int) -> None:
        self._step()
        f = self._file(name)
        f.data = f.data[:size] + bytes(max(0, size - len(f.data)))
        f.pending.append(("truncate", size))

    def sync(self, name: str) -> None:
        self._step()
        f = self._file(name)
        f.durable, f.pending = f.data, []

    def unlink(self, name: str) -> None:
        self._step()
        self.dir_pending.append(("unlink", name, self._file(name)))
        del self.live[name]

    def sync_dir(self) -> None:
        self._step()
        self.dir_durable = surviving_dir(self.dir_durable, self.dir_pending)
        self.dir_pending = []

    def after_power_loss(self, rng: random.Random) -> dict[str, bytes]:
        """One disk the model allows: some directory operations, and per file some of its pending writes."""
        if rng.random() < 0.5:
            ops = self.dir_pending[:rng.randint(0, len(self.dir_pending))]
        else:
            ops = [op for op in self.dir_pending if rng.random() < 0.5]
        return {name: file_after_power_loss(f, rng) for name, f in surviving_dir(self.dir_durable, ops).items()}


def surviving_dir(entries: dict, ops: list) -> dict:
    entries = dict(entries)
    for kind, name, f in ops:
        if kind == "create":
            entries[name] = f
        elif entries.get(name) is f:
            del entries[name]
    return entries


def damage(start: int, chunk: bytes, rng: random.Random) -> bytes:
    """Replace the bytes of chunk in some of the 512-byte file sectors it touches by garbage."""
    out = bytearray(chunk)
    for s in range(start // SECTOR, (start + len(chunk) - 1) // SECTOR + 1):
        if rng.random() < 0.3:
            lo, hi = max(s * SECTOR - start, 0), min((s + 1) * SECTOR - start, len(chunk))
            out[lo:hi] = rng.randbytes(hi - lo)
    return bytes(out)


def file_after_power_loss(f: File, rng: random.Random) -> bytes:
    data = f.durable
    applied = rng.randint(0, len(f.pending))
    for kind, arg in f.pending[:applied]:
        if kind == "truncate":
            data = data[:arg] + bytes(max(0, arg - len(data)))
        elif rng.random() < 0.2:
            data += damage(len(data), arg, rng)
        else:
            data += arg
    if applied < len(f.pending) and f.pending[applied][0] == "append" and rng.random() < 0.7:
        chunk = f.pending[applied][1]
        n = len(chunk)
        cut = rng.choice([0, 1, n - 1, rng.randint(0, n)])  # the edges are rare in a uniform draw
        cut = min(max(cut, 0), n)
        rest = rng.choice([0, n - cut, rng.randint(0, n - cut)])  # how much of the missing part is there anyway
        fill = bytes(rest) if rng.random() < 0.5 else rng.randbytes(rest)
        data += damage(len(data), chunk[:cut], rng) if rng.random() < 0.3 else chunk[:cut]
        data += fill
    return data


def workload(rng: random.Random) -> list[list[tuple[int, bytes]]]:
    return [[(rng.randint(1, 255), rng.randbytes(rng.randint(0, rng.choice([40, 700, 1500]))))
             for _ in range(rng.randint(1, 5))] for _ in range(rng.randint(1, 10))]


def check_seed(seed: int) -> None:
    rng = random.Random(seed)
    batches = workload(rng)
    want = [record for batch in batches for record in batch]  # (rtype, payload); LSN = index + 1
    ends = [0]
    for batch in batches:
        ends.append(ends[-1] + len(batch))
    files: dict[str, bytes] = {}
    acked = 0  # records whose commit returned, over all runs
    kept = 0  # records a recovery returned: they are on disk after a power loss, so they must stay
    for run in range(rng.randint(1, 4) + 1):
        last = run > 0 and rng.random() < 0.3  # then no power loss in this run
        disk = ModelDisk(files, cut_at=-1 if last else rng.randint(0, 2 * len(batches) + 6))
        try:
            log = []
            wal = recover(disk, lambda lsn, rtype, payload: log.append((lsn, rtype, payload)))
            assert log == [(i + 1, *want[i]) for i in range(len(log))], f"seed {seed}: invented or changed record"
            assert len(log) >= acked and len(log) >= kept, f"seed {seed}: lost {acked} acked, {kept} kept"
            assert len(log) in ends, f"seed {seed}: log not cut at a batch boundary"
            kept = len(log)
            for batch in batches[ends.index(len(log)):]:
                for rtype, payload in batch:
                    wal.append(rtype, payload)
                wal.commit()
                acked = wal.durable_lsn
        except PowerLoss:
            files = disk.after_power_loss(rng)
            continue
        files = {name: f.data for name, f in disk.live.items()}  # clean stop: everything was synced
        if last:
            break
    disk = ModelDisk(files, cut_at=-1)
    log = []
    recover(disk, lambda lsn, rtype, payload: log.append((lsn, rtype, payload)))
    assert len(log) >= acked and log == [(i + 1, *want[i]) for i in range(len(log))], f"seed {seed}: final"


def test_power_loss_against_a_second_model():
    for seed in range(20000):
        check_seed(seed)
