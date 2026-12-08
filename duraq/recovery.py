"""Recovery: files on disk -> records and a Wal. DESIGN.md section 7.1, M1 steps (1, 5 to 10)."""

from typing import Callable

from duraq.disk import Disk
from duraq.wal import SEG_HEADER, Corruption, Wal, decode_header, encode_header, scan_segment, seg_name


def recover(disk: Disk, apply: Callable[[int, int, bytes], None]) -> Wal:
    """Call apply(lsn, rtype, payload) for each record in the log, then return a Wal at its end."""
    for name in disk.names():
        if name.endswith(".tmp"):
            disk.unlink(name)
    segments = [name for name in disk.names() if name.startswith("seg-")]
    if len(segments) > 1:
        raise Corruption(segments[1], 0, "more than one segment; segment roll is not built yet (M3)")

    next_lsn = 1
    if segments:
        name = segments[0]
        data = disk.read(name)
        base_lsn = decode_header(data)
        if base_lsn is None or seg_name(base_lsn) != name:
            if len(data) > SEG_HEADER.size:
                raise Corruption(name, 0, "bad segment header")
            # A header that was never fully synced: the segment was being created.
            disk.unlink(name)
            segments = []
        else:
            records, end, later = scan_segment(data, base_lsn)
            if later:
                raise Corruption(name, end, "invalid batch followed by a valid batch")
            for lsn, rtype, payload in records:
                apply(lsn, rtype, payload)
            if end < len(data):
                # Torn tail: only the last batch can be torn, and its sync never returned.
                disk.truncate(name, end)
                disk.sync(name)
            next_lsn = base_lsn + len(records)

    if not segments:
        name = seg_name(next_lsn)
        disk.create(name)
        disk.append(name, encode_header(next_lsn))
        disk.sync(name)
        disk.sync_dir()
    return Wal(disk, name, next_lsn)
