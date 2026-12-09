"""Write-ahead log: segment header, batch format, scanning, and group commit.

Formats are in DESIGN.md sections 5.2 and 5.3. All integers are little-endian.
"""

import struct
import zlib

from duraq.disk import Disk

SEG_MAGIC = b"DURAQSEG"
SEG_HEADER = struct.Struct("<8sHHQI")  # magic, version, reserved, base_lsn, header_crc
BATCH_MAGIC = b"DQB1"
BATCH_HEADER = struct.Struct("<4sIIIQ")  # magic, crc, body_len, count, first_lsn
RECORD_HEADER = struct.Struct("<BI")  # rtype, payload length
MAX_BODY = 4 * 1024 * 1024


class Corruption(Exception):
    """The files contradict the crash model. Carries the file name and byte offset (None for a record)."""

    def __init__(self, name: str, offset: int | None, reason: str) -> None:
        super().__init__(f"{name}{'' if offset is None else f' at byte {offset}'}: {reason}")
        self.name = name
        self.offset = offset


def seg_name(base_lsn: int) -> str:
    return f"seg-{base_lsn:020d}.log"


def encode_header(base_lsn: int) -> bytes:
    head = struct.pack("<8sHHQ", SEG_MAGIC, 1, 0, base_lsn)
    return head + struct.pack("<I", zlib.crc32(head))


def decode_header(data: bytes) -> int | None:
    """Return base_lsn, or None if the first 24 bytes are not a valid header."""
    if len(data) < SEG_HEADER.size:
        return None
    magic, version, reserved, base_lsn, crc = SEG_HEADER.unpack_from(data)
    if magic != SEG_MAGIC or version != 1 or reserved != 0 or crc != zlib.crc32(data[:20]):
        return None
    return base_lsn


def encode_batch(first_lsn: int, records: list[tuple[int, bytes]]) -> bytes:
    body = b"".join(RECORD_HEADER.pack(rtype, len(payload)) + payload for rtype, payload in records)
    fields = struct.pack("<IIQ", len(body), len(records), first_lsn)
    crc = zlib.crc32(body, zlib.crc32(fields))
    return BATCH_MAGIC + struct.pack("<I", crc) + fields + body


def decode_batch(data: bytes, off: int, expect_lsn: int) -> tuple[list[tuple[int, bytes]], int] | None:
    """Return (records, next offset), or None if the bytes at off are not a valid batch."""
    if off + BATCH_HEADER.size > len(data):
        return None
    magic, crc, body_len, count, first_lsn = BATCH_HEADER.unpack_from(data, off)
    end = off + BATCH_HEADER.size + body_len
    if magic != BATCH_MAGIC or not 1 <= body_len <= MAX_BODY or end > len(data):
        return None
    if zlib.crc32(data[off + 8:end]) != crc:
        return None
    if count < 1 or first_lsn != expect_lsn:
        return None
    records = []
    pos = off + BATCH_HEADER.size
    while pos < end:
        if pos + RECORD_HEADER.size > end:
            return None
        rtype, size = RECORD_HEADER.unpack_from(data, pos)
        pos += RECORD_HEADER.size
        if rtype == 0 or pos + size > end:
            return None
        records.append((rtype, data[pos:pos + size]))
        pos += size
    if len(records) != count:
        return None
    return records, end


def scan_segment(data: bytes, base_lsn: int) -> tuple[list[tuple[int, int, bytes]], int, bool]:
    """Read the batches of a segment file whose header is valid.

    Returns ((lsn, rtype, payload) in order, offset of the first invalid byte,
    True if a valid batch with a high enough LSN exists at or after that offset).
    """
    out = []
    lsn = base_lsn
    off = SEG_HEADER.size
    while off < len(data):
        got = decode_batch(data, off, lsn)
        if got is None:
            break
        records, off = got
        for rtype, payload in records:
            out.append((lsn, rtype, payload))
            lsn += 1
    return out, off, _valid_batch_from(data, off, lsn)


def _valid_batch_from(data: bytes, off: int, lsn: int) -> bool:
    pos = data.find(BATCH_MAGIC, off)
    while pos != -1:
        if pos + BATCH_HEADER.size <= len(data):
            first_lsn = struct.unpack_from("<Q", data, pos + 16)[0]
            if first_lsn >= lsn and decode_batch(data, pos, first_lsn) is not None:
                return True
        pos = data.find(BATCH_MAGIC, pos + 1)
    return False


class Wal:
    """Buffers records and writes them as one batch with one append and one sync.

    It also counts the bytes of the files on disk, for segment roll and compaction (DESIGN.md 7.4, 7.5).
    Recovery sets these counts for an existing log.
    """

    def __init__(self, disk: Disk, segment: str, next_lsn: int) -> None:
        self.disk = disk
        self.segment = segment
        self.last_lsn = next_lsn - 1  # highest LSN handed out
        self.durable_lsn = next_lsn - 1  # highest LSN whose sync returned
        self.pending: list[tuple[int, bytes]] = []
        self.pending_bytes = 0
        self.failed = False  # an append or sync raised; the file state is unknown
        self.size = SEG_HEADER.size  # bytes in the active segment
        self.sealed = 0  # bytes in the other segments
        self.snap_bytes = 0  # bytes in the last snapshot
        self.last_batch = b""  # the bytes of the last commit, for the follower (DESIGN.md 13)

    def append(self, rtype: int, payload: bytes) -> int:
        """Buffer one record and return its LSN. Nothing is written yet."""
        size = RECORD_HEADER.size + len(payload)
        if not 1 <= rtype <= 255:
            raise ValueError(f"record type {rtype} is not in 1..255")
        if self.pending_bytes + size > MAX_BODY:
            raise ValueError("batch body would exceed 4 MiB")
        self.pending.append((rtype, bytes(payload)))  # the caller may reuse its buffer
        self.pending_bytes += size
        self.last_lsn += 1
        return self.last_lsn

    def commit(self) -> int:
        """Write the pending records as one batch and sync. Returns durable_lsn.

        Any OSError must end the process: after a failed sync the file state is unknown.
        The Wal refuses every later commit, so a caller that retries cannot acknowledge the batch.
        """
        if self.failed:
            raise OSError("an earlier commit or roll failed; the process must exit")
        if self.pending:
            self.failed = True
            batch = encode_batch(self.durable_lsn + 1, self.pending)
            self.disk.append(self.segment, batch)
            self.disk.sync(self.segment)
            self.failed = False
            self.size += len(batch)
            self.last_batch = batch
            self.pending = []
            self.pending_bytes = 0
            self.durable_lsn = self.last_lsn
        return self.durable_lsn

    def write(self, data: bytes, last_lsn: int) -> None:
        """Append batches that the leader made, then sync once (the follower, DESIGN.md 13)."""
        if self.failed or self.pending:
            raise OSError("an earlier commit or roll failed, or records are pending")
        self.failed = True
        self.disk.append(self.segment, data)
        self.disk.sync(self.segment)
        self.failed = False
        self.size += len(data)
        self.last_lsn = self.durable_lsn = last_lsn

    def roll(self) -> None:
        """Seal the active segment and start a new one at the next LSN to commit (DESIGN.md 7.4).

        A failed roll also stops every later commit: a new segment may exist and old records may not follow it.
        """
        lsn = self.durable_lsn + 1
        name = seg_name(lsn)
        self.failed = True
        self.disk.create(name)
        self.disk.append(name, encode_header(lsn))
        self.disk.sync(name)
        self.disk.sync_dir()
        self.failed = False
        self.sealed += self.size
        self.segment, self.size = name, SEG_HEADER.size
