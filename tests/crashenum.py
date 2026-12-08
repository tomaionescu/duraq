"""Crash-point enumeration: crash a workload after each disk operation and check every post-crash disk."""

import itertools
import random
from typing import Callable, Iterable, Iterator

from duraq.recovery import recover
from simdisk import Crash, SimDisk


def enumerate_crashes(workload: Callable[[SimDisk], Iterable], check: Callable[[SimDisk, list], None],
                      start: dict[str, bytes] | None = None, subsets: bool = False) -> int:
    """Run workload on a disk holding start (default empty) once to count its N disk operations.
    Then for each k in 0..N, run it again, crash after operation k, and call
    check(state, acked) for every state from crash_states(subsets). acked holds what the
    workload yielded before the crash. Returns the number of crash states checked.
    """
    disk = SimDisk(start)
    for _ in workload(disk):
        pass
    checked = 0
    for k in range(disk.ops + 1):
        disk = SimDisk(start)
        disk.crash_at = k
        acked = []
        try:
            for item in workload(disk):
                acked.append(item)
        except Crash:
            pass
        for label, state in disk.crash_states(subsets):
            checked += 1
            try:
                check(state, acked)
            except Exception as e:
                raise AssertionError(f"case {checked}: crash after op {k}, {label}: {e!r}") from e
    return checked


# The standard workload: a fixed list of batches, committed one by one.

def make_batches(seed: int, commits: int = 20, max_size: int = 700) -> list[list[tuple[int, bytes]]]:
    """commits batches of 1 to 5 records. Sizes up to 700 bytes make batches cross 512-byte sectors."""
    rng = random.Random(seed)
    return [[(rng.randint(1, 255), rng.randbytes(rng.randint(0, max_size))) for _ in range(rng.randint(1, 5))]
            for _ in range(commits)]


def expected(batches: list[list[tuple[int, bytes]]]) -> list[tuple[int, int, bytes]]:
    """All records of the batches as (lsn, rtype, payload), LSNs from 1."""
    records = [record for batch in batches for record in batch]
    return [(lsn, rtype, payload) for lsn, (rtype, payload) in enumerate(records, 1)]


def boundaries(batches: list[list[tuple[int, bytes]]]) -> list[int]:
    """Record counts at which a batch ends, including 0."""
    return [0, *itertools.accumulate(map(len, batches))]


def read_log(disk: SimDisk) -> list[tuple[int, int, bytes]]:
    """Recover and return the records."""
    log = []
    recover(disk, lambda lsn, rtype, payload: log.append((lsn, rtype, payload)))
    return log


def run(disk: SimDisk, batches: list[list[tuple[int, bytes]]]) -> Iterator[tuple[int, int, bytes]]:
    """Recover, then commit every batch not yet in the log. Yields each record once its commit returned."""
    log = []
    wal = recover(disk, lambda lsn, rtype, payload: log.append((lsn, rtype, payload)))
    wal.commit()  # nothing pending: must write nothing
    done = boundaries(batches).index(len(log))  # ValueError if the log is not cut at a batch boundary
    for batch in batches[done:]:
        lsns = [wal.append(rtype, payload) for rtype, payload in batch]
        wal.commit()
        assert wal.pending_bytes == 0
        yield from ((lsn, rtype, payload) for lsn, (rtype, payload) in zip(lsns, batch))
