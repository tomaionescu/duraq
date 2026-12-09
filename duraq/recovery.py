"""Recovery (files on disk -> state and a Wal) and compaction. DESIGN.md sections 7.1 and 7.5."""

from typing import Callable

from duraq.disk import Disk
from duraq.state import State
from duraq.wal import SEG_HEADER, Corruption, Wal, decode_header, encode_header, scan_segment, seg_name


def snap_name(last_lsn: int) -> str:
    return f"snap-{last_lsn:020d}.snap"


def tmp_name(last_lsn: int) -> str:
    return f"snap-{last_lsn:020d}.tmp"


def owned(names: list[str], name_of: Callable[[int], str]) -> list[str]:
    """The names that are exactly name_of(lsn) for some LSN, in the order given. Any other file is left alone:
    a backup copy named like a segment must not be read as one, or recovery would unlink the real one."""
    k = name_of(0).index("-") + 1
    return [n for n in names if n[k:k + 20].isdecimal() and n == name_of(int(n[k:k + 20]))]


def recover(disk: Disk, apply: Callable[[int, int, bytes], None],
            load: Callable[[bytes, str], int] | None = None) -> Wal:
    """Load the newest snapshot with load(data, name), which returns its last LSN S. Then call
    apply(lsn, rtype, payload) for each record after S, and return a Wal at the end of the log.
    load may be None only if the directory holds no snapshot. The steps are numbered as in 7.1.
    """
    disk.sync_dir()  # a killed process can leave names it never synced; recovery must act only on durable ones
    for name in owned(disk.names(), tmp_name):  # 1
        disk.unlink(name)

    snaps = owned(disk.names(), snap_name)  # 2
    snap_lsn = snap_bytes = 0
    if snaps:
        data = disk.read(snaps[-1])
        snap_lsn, snap_bytes = load(data, snaps[-1]), len(data)
        if snap_name(snap_lsn) != snaps[-1]:
            raise Corruption(snaps[-1], 0, "the snapshot's LSN does not match its name")
        for name in snaps[:-1]:
            disk.unlink(name)

    segments = owned(disk.names(), seg_name)
    while len(segments) > 1 and int(segments[1][4:24]) <= snap_lsn + 1:  # 3
        disk.unlink(segments.pop(0))
    if segments and int(segments[0][4:24]) > snap_lsn + 1:  # 4
        raise Corruption(segments[0], 0, f"gap: the log starts after the snapshot at LSN {snap_lsn}")
    if segments:  # 5, for the last segment
        data = disk.read(segments[-1])
        if decode_header(data) is None and len(data) <= SEG_HEADER.size:
            # A header that was never fully synced: the segment was being created.
            disk.unlink(segments.pop())
            disk.sync_dir()  # else a later roll's create can survive a crash while this unlink does not

    next_lsn, sealed = snap_lsn + 1, 0
    for i, name in enumerate(segments):  # 5 and 6
        data = disk.read(name)
        base_lsn = decode_header(data)
        if base_lsn is None or seg_name(base_lsn) != name:
            raise Corruption(name, 0, "bad segment header")
        if i > 0 and base_lsn != next_lsn:
            raise Corruption(name, 0, f"gap: the segment starts at LSN {base_lsn}, not {next_lsn}")
        records, end, later = scan_segment(data, base_lsn)
        if end < len(data) and (later or i < len(segments) - 1):  # 7
            raise Corruption(name, end, "invalid batch followed by a valid batch, or in a sealed segment")
        for lsn, rtype, payload in records:
            if lsn > snap_lsn:
                apply(lsn, rtype, payload)
        next_lsn = base_lsn + len(records)
        if i < len(segments) - 1:
            sealed += end
    if next_lsn <= snap_lsn:  # 8
        raise Corruption(snaps[-1], 0, f"the log ends at LSN {next_lsn - 1}, before the snapshot")
    if segments and end < len(data):  # 7: a torn tail of the last segment, cut only after every check passed
        disk.truncate(segments[-1], end)
    if segments:  # the bytes read above may be ones a killed process never synced: no reply may rest on them yet
        disk.sync(segments[-1])

    name = segments[-1] if segments else seg_name(next_lsn)
    if not segments:  # 9
        disk.create(name)
        disk.append(name, encode_header(next_lsn))
        disk.sync(name)
        disk.sync_dir()
        end = SEG_HEADER.size
    wal = Wal(disk, name, next_lsn)  # 10
    wal.size, wal.sealed, wal.snap_bytes = end, sealed, snap_bytes
    return wal


def compact(disk: Disk, state: State, wal: Wal) -> None:
    """Write a snapshot of state at wal.durable_lsn, then remove the old snapshot and every segment
    but the active one (DESIGN.md 7.5). At every step the files hold one valid snapshot and segments
    with every record after it. Call it right after a commit: state must hold exactly the durable records.
    """
    if wal.pending:
        raise ValueError("records are pending; the snapshot would claim an LSN its state is past")
    lsn = wal.durable_lsn
    name, tmp = snap_name(lsn), tmp_name(lsn)
    data = state.encode(lsn)
    disk.create(tmp)
    disk.append(tmp, data)
    disk.sync(tmp)
    disk.rename(tmp, name)
    disk.sync_dir()
    for old in owned(disk.names(), snap_name) + owned(disk.names(), seg_name):
        if old not in (name, wal.segment):
            disk.unlink(old)
    disk.sync_dir()
    wal.sealed, wal.snap_bytes = 0, len(data)
