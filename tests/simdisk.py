"""A simulated disk with the power-loss model of DESIGN.md section 2.1."""

import itertools
import random
from typing import Iterator

SECTOR = 512


class Crash(Exception):
    """Raised by SimDisk when ops reaches crash_at."""


class _File:
    def __init__(self, data: bytes = b"") -> None:
        self.durable = data  # content as of the last sync that returned
        self.pending: list[tuple[str, object]] = []  # ("append", bytes) or ("truncate", int)
        self.data = data  # what reads see

    def variants(self) -> list[tuple[str, bytes]]:
        """Every content this file may have after a crash."""
        if not self.pending:
            return [("synced", self.durable)]
        out = []
        data = self.durable
        for i, op in enumerate(self.pending):
            out.append((f"{i} ops", data))
            if op[0] == "append":
                out += _torn(data, op[1])
            data = _apply(data, op)
        out.append((f"{len(self.pending)} ops", data))
        for i, op in enumerate(self.pending[:-1]):
            if op[0] == "append":
                ops = self.pending[:i] + [("append", _garbage(len(op[1]), f"op{i}"))] + self.pending[i + 1:]
                out.append((f"all ops, op {i} garbage", _apply_all(self.durable, ops)))
        return out


def _apply(data: bytes, op: tuple[str, object]) -> bytes:
    kind, arg = op
    if kind == "append":
        return data + arg
    return data[:arg] + bytes(max(0, arg - len(data)))


def _apply_all(data: bytes, ops: list[tuple[str, object]]) -> bytes:
    for op in ops:
        data = _apply(data, op)
    return data


def _garbage(n: int, seed: str) -> bytes:
    return random.Random(seed).randbytes(n)


def _torn(before: bytes, chunk: bytes) -> list[tuple[str, bytes]]:
    """The append of chunk after before, partly present or with a garbage sector."""
    start, n = len(before), len(chunk)
    first_boundary = (start // SECTOR + 1) * SECTOR - start
    last_boundary = (start + n - 1) // SECTOR * SECTOR - start
    cuts = sorted({c for c in (1, 23, 24, 25, n // 2, n - 1, first_boundary, last_boundary) if 0 < c < n})
    out = []
    for c in cuts:
        kept = before + chunk[:c]
        out.append((f"cut {c}/{n}", kept))
        out.append((f"cut {c}/{n} zeros", kept + bytes(n - c)))
        out.append((f"cut {c}/{n} garbage", kept + _garbage(n - c, f"cut{start}+{c}")))
    for s in sorted({start // SECTOR, (start + n // 2) // SECTOR, (start + n - 1) // SECTOR}):
        lo, hi = max(s * SECTOR, start) - start, min((s + 1) * SECTOR, start + n) - start
        bad = _garbage(hi - lo, f"sector{s}")
        out.append((f"sector {s} garbage", before + chunk[:lo] + bad + chunk[hi:]))
    return out


def _apply_dir(names: dict[str, _File], ops: list[tuple[str, str, _File, str]]) -> dict[str, _File]:
    """Apply directory operations by file identity: unlink and rename act only if name still names f."""
    names = dict(names)
    for kind, name, f, new in ops:
        if kind == "create":
            names[name] = f
        elif names.get(name) is f:
            del names[name]
            if kind == "rename":
                names[new] = f
    return names


class SimDisk:
    """Implements Disk in memory and lists the disks a power loss may leave behind."""

    def __init__(self, files: dict[str, bytes] | None = None) -> None:
        self.files = {name: _File(data) for name, data in (files or {}).items()}
        self.synced_names = dict(self.files)  # directory as of the last sync_dir
        self.dir_pending: list[tuple[str, str, _File, str]] = []  # (create | unlink | rename, name, file, new name)
        self.ops = 0  # mutating calls so far
        self.crash_at: int | None = None  # raise Crash instead of doing operation number crash_at
        self.syncs = 0  # sync calls so far
        self.fail_sync_at: int | None = None  # sync call number fail_sync_at raises OSError

    def _op(self) -> None:
        if self.ops == self.crash_at:
            raise Crash
        self.ops += 1

    def _get(self, name: str) -> _File:
        if name not in self.files:
            raise FileNotFoundError(name)
        return self.files[name]

    def names(self) -> list[str]:
        return sorted(self.files)

    def read(self, name: str) -> bytes:
        return self._get(name).data

    def create(self, name: str) -> None:
        self._op()
        if name in self.files:
            raise FileExistsError(name)
        f = self.files[name] = _File()
        self.dir_pending.append(("create", name, f, ""))

    def append(self, name: str, data: bytes) -> None:
        self._op()
        f = self._get(name)
        if data:
            f.data += data
            f.pending.append(("append", bytes(data)))

    def sync(self, name: str) -> None:
        self._op()
        f = self._get(name)
        self.syncs += 1
        if self.syncs - 1 == self.fail_sync_at:
            # A kernel that drops dirty pages after a failed flush.
            f.pending = []
            f.data = f.durable
            raise OSError("simulated sync failure")
        f.durable = f.data
        f.pending = []

    def truncate(self, name: str, size: int) -> None:
        self._op()
        f = self._get(name)
        f.data = _apply(f.data, ("truncate", size))
        f.pending.append(("truncate", size))

    def unlink(self, name: str) -> None:
        self._op()
        f = self._get(name)
        del self.files[name]
        self.dir_pending.append(("unlink", name, f, ""))

    def rename(self, old: str, new: str) -> None:
        """Replaces new if it exists. After a crash the file has its old name or its new one."""
        self._op()
        f = self._get(old)
        del self.files[old]
        self.files[new] = f
        self.dir_pending.append(("rename", old, f, new))

    def sync_dir(self) -> None:
        self._op()
        self.synced_names = _apply_dir(self.synced_names, self.dir_pending)
        self.dir_pending = []

    def crash_states(self, subsets: bool = False) -> Iterator[tuple[str, "SimDisk"]]:
        """Post-crash disks at a fixed set of cut points from the model, labelled: each prefix
        of the unsynced directory operations (each subset if subsets is True), combined with
        every variant of each file."""
        n = len(self.dir_pending)
        masks = itertools.product((0, 1), repeat=n) if subsets else ((1,) * k + (0,) * (n - k) for k in range(n + 1))
        for mask in masks:
            names = _apply_dir(self.synced_names, list(itertools.compress(self.dir_pending, mask)))
            choices = [[(f"{name}: {label}", name, data) for label, data in f.variants()]
                       for name, f in sorted(names.items())]
            dir_label = "".join(map(str, mask)) if subsets else f"{sum(mask)}/{n}"
            for combo in itertools.product(*choices):
                label = f"dir ops {dir_label}; " + "; ".join(c[0] for c in combo)
                yield label, SimDisk({name: data for _, name, data in combo})

    def crash_random(self, rng: random.Random) -> "SimDisk":
        """One post-crash disk where a random subset of the directory operations survived."""
        kept = [op for op in self.dir_pending if rng.random() < 0.5]
        names = _apply_dir(self.synced_names, kept)
        return SimDisk({name: rng.choice(f.variants())[1] for name, f in sorted(names.items())})

    def flip(self, name: str, offset: int, mask: int) -> None:
        """Damage a byte of synced data."""
        f = self._get(name)
        assert not f.pending, "flip is for synced files"
        damaged = f.data[:offset] + bytes([f.data[offset] ^ mask]) + f.data[offset + 1:]
        f.data = f.durable = damaged
