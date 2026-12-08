"""CODEC: segment headers and batches round-trip; scanning arbitrary bytes never raises."""

import struct
import zlib

import pytest
from hypothesis import given
from hypothesis import strategies as st

from duraq.wal import (MAX_BODY, RECORD_HEADER, SEG_HEADER, Wal, decode_batch, decode_header, encode_batch,
                       encode_header, scan_segment)

lsns = st.integers(1, 2**63)
records = st.lists(st.tuples(st.integers(1, 255), st.binary(max_size=300)), min_size=1, max_size=8)


@given(lsns)
def test_header_round_trip(base_lsn):
    header = encode_header(base_lsn)
    assert len(header) == SEG_HEADER.size
    assert decode_header(header) == base_lsn


@given(lsns, st.integers(0, SEG_HEADER.size - 1), st.integers(0, 7))
def test_damaged_header_is_rejected(base_lsn, off, bit):
    header = bytearray(encode_header(base_lsn))
    header[off] ^= 1 << bit
    assert decode_header(bytes(header)) is None


def test_header_version_and_reserved_are_checked():
    for version, reserved in [(2, 0), (1, 1)]:
        head = struct.pack("<8sHHQ", b"DURAQSEG", version, reserved, 1)
        assert decode_header(head + struct.pack("<I", zlib.crc32(head))) is None


@given(st.binary(max_size=40))
def test_decode_header_never_raises(data):
    decode_header(data)


@given(st.binary(max_size=100), lsns, records)
def test_batch_round_trip(prefix, first_lsn, recs):
    data = prefix + encode_batch(first_lsn, recs)
    assert decode_batch(data, len(prefix), first_lsn) == (recs, len(data))
    assert decode_batch(data, len(prefix), first_lsn + 1) is None


@given(lsns, records, st.data())
def test_damaged_batch_is_rejected(first_lsn, recs, data):
    batch = bytearray(encode_batch(first_lsn, recs))
    off = data.draw(st.integers(0, len(batch) - 1))
    batch[off] ^= 1 << data.draw(st.integers(0, 7))
    assert decode_batch(bytes(batch), 0, first_lsn) is None


def raw_batch(body, count, first_lsn=1):
    """A batch with a correct CRC around any body and count."""
    fields = struct.pack("<IIQ", len(body), count, first_lsn)
    return b"DQB1" + struct.pack("<I", zlib.crc32(fields + body)) + fields + body


def test_batch_validity_rules():
    """Rules 2 and 4 of DESIGN.md 5.3, on batches whose CRC is correct."""
    rec = RECORD_HEADER.pack(1, 3) + b"abc"
    assert decode_batch(raw_batch(rec, 1), 0, 1) == ([(1, b"abc")], 32)
    assert decode_batch(raw_batch(rec, 0), 0, 1) is None  # count 0
    assert decode_batch(raw_batch(rec, 2), 0, 1) is None  # fewer records than count
    assert decode_batch(raw_batch(rec + rec, 1), 0, 1) is None  # more records than count
    assert decode_batch(raw_batch(rec[:-1], 1), 0, 1) is None  # record longer than the body
    assert decode_batch(raw_batch(rec + b"\x01", 1), 0, 1) is None  # body longer than its records
    assert decode_batch(raw_batch(RECORD_HEADER.pack(0, 3) + b"abc", 1), 0, 1) is None  # rtype 0
    assert decode_batch(raw_batch(b"", 1), 0, 1) is None  # body_len 0: fails rule 4, which implies body_len >= 1
    size = MAX_BODY - RECORD_HEADER.size
    assert decode_batch(raw_batch(RECORD_HEADER.pack(1, size) + bytes(size), 1), 0, 1) is not None
    assert decode_batch(raw_batch(RECORD_HEADER.pack(1, size + 1) + bytes(size + 1), 1), 0, 1) is None


@given(st.binary(max_size=200), st.integers(0, 250), lsns)
def test_decode_batch_never_raises(data, off, lsn):
    decode_batch(data, off, lsn)


@given(lsns, st.lists(records, max_size=4), st.binary(max_size=200))
def test_scan_segment(base_lsn, batches, tail):
    """A valid log followed by arbitrary bytes: every record comes back, and scanning never raises."""
    data = encode_header(base_lsn)
    want = []
    for recs in batches:
        data += encode_batch(base_lsn + len(want), recs)
        want += [(base_lsn + len(want) + i, rtype, payload) for i, (rtype, payload) in enumerate(recs)]
    got, end, later = scan_segment(data, base_lsn)
    assert (got, end, later) == (want, len(data), False)
    got, end, later = scan_segment(data + tail, base_lsn)
    assert got[:len(want)] == want and len(data) <= end <= len(data + tail)


@given(st.binary(max_size=300), lsns)
def test_scan_segment_never_raises(data, base_lsn):
    got, end, later = scan_segment(data, base_lsn)
    assert end <= max(len(data), SEG_HEADER.size)


def test_wal_append_checks_its_input():
    wal = Wal(None, "unused", 1)
    with pytest.raises(ValueError):
        wal.append(0, b"")
    with pytest.raises(ValueError):
        wal.append(256, b"")
    with pytest.raises(ValueError):
        wal.append(1, bytes(MAX_BODY - RECORD_HEADER.size + 1))  # body of 4 MiB + 1
    assert wal.append(1, b"x") == 1
    assert (wal.last_lsn, wal.durable_lsn, wal.pending_bytes) == (1, 0, 6)
    with pytest.raises(ValueError):
        wal.append(1, bytes(MAX_BODY - 6 - RECORD_HEADER.size + 1))  # with the 6 bytes pending: 4 MiB + 1
    assert Wal(None, "unused", 1).append(1, bytes(MAX_BODY - RECORD_HEADER.size)) == 1  # exactly 4 MiB
