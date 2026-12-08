"""Recovery cases that crash states and single bit flips do not produce."""

import pytest

from crashenum import read_log
from duraq.recovery import recover
from duraq.wal import MAX_BODY, RECORD_HEADER, Corruption, encode_batch, encode_header, seg_name
from simdisk import SimDisk


def test_tmp_files_are_removed():
    disk = SimDisk({"snap-00000000000000000007.tmp": b"partial"})
    assert read_log(disk) == []
    assert disk.names() == [seg_name(1)]


def test_gap_in_lsns_is_corruption():
    first = encode_header(1) + encode_batch(1, [(1, b"a")])
    disk = SimDisk({seg_name(1): first + encode_batch(3, [(1, b"c")])})
    with pytest.raises(Corruption) as e:
        read_log(disk)
    assert e.value.offset == len(first)


def test_header_for_another_lsn_is_corruption():
    disk = SimDisk({seg_name(1): encode_header(2) + encode_batch(2, [(1, b"b")])})
    with pytest.raises(Corruption) as e:
        read_log(disk)
    assert e.value.offset == 0


def test_more_than_one_segment_is_refused():
    disk = SimDisk({seg_name(1): encode_header(1), seg_name(5): encode_header(5)})
    with pytest.raises(Corruption):
        read_log(disk)


def test_append_copies_the_payload():
    """The caller may reuse its buffer after append. The log must hold the bytes as appended."""
    disk = SimDisk()
    wal = recover(disk, lambda lsn, rtype, payload: None)
    payload = bytearray(b"order-17")
    wal.append(1, payload)
    payload[:] = b"XXXXXXXX"
    wal.commit()
    assert read_log(disk) == [(1, 1, b"order-17")]


def test_a_full_4_mib_body_is_written_and_recovered():
    disk = SimDisk()
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, bytes(MAX_BODY - RECORD_HEADER.size))
    wal.commit()
    assert read_log(disk) == [(1, 1, bytes(MAX_BODY - RECORD_HEADER.size))]


def test_invalid_batch_followed_by_a_batch_at_the_expected_lsn_is_corruption():
    batch = encode_batch(1, [(1, b"a")])
    disk = SimDisk({seg_name(1): encode_header(1) + bytes(len(batch)) + batch})
    with pytest.raises(Corruption):
        read_log(disk)


def test_later_batch_search_compares_lsns():
    """A torn last batch whose payload holds a complete batch: an old LSN is a torn tail, a new one is not."""
    log = encode_header(1) + encode_batch(1, [(1, b"a")])
    # + b"pad" keeps the inner batch whole when the outer one loses its last byte.
    old = encode_batch(2, [(1, encode_batch(1, [(1, b"x")]) + b"pad")])[:-1]
    assert read_log(SimDisk({seg_name(1): log + old})) == [(1, 1, b"a")]
    new = encode_batch(2, [(1, encode_batch(2, [(1, b"x")]) + b"pad")])[:-1]
    with pytest.raises(Corruption):
        read_log(SimDisk({seg_name(1): log + new}))
