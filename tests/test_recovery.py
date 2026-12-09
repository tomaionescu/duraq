"""Recovery cases that crash states and single bit flips do not produce, and the steps of DESIGN.md 7.1."""

import struct

import pytest

from crashenum import read_log
from duraq.recovery import compact, recover
from duraq.state import R_ACK, State
from duraq.wal import MAX_BODY, RECORD_HEADER, Corruption, encode_batch, encode_header, seg_name
from simdisk import Crash, SimDisk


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


def test_errors_name_what_is_missing_and_the_state_by_name():
    """The message is all an operator gets: no byte 0 for a record, no snapshot that does not exist, no state number."""
    with pytest.raises(Corruption, match=r"^seg-0+5\.log at byte 0: gap: no snapshot or segment holds LSN 1$"):
        read_log(SimDisk({seg_name(5): encode_header(5)}))
    with pytest.raises(Corruption, match=r"^record 2: job 7 is not LEASED$"):
        State().apply(2, R_ACK, struct.pack("<Q", 7))  # a job that does not exist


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


# Snapshots and several segments: DESIGN.md 7.1 steps 2 to 9. The snapshot here is opaque bytes, and
# load returns the LSN in its name, so these tests see only what recovery does with the files.

def seg(base, *batches):
    """A segment file whose batches hold one record each, of type 1, with payload = its LSN as text."""
    data, lsn = encode_header(base), base
    for count in batches:
        data += encode_batch(lsn, [(1, str(lsn + i).encode()) for i in range(count)])
        lsn += count
    return data


def snap(lsn):
    return f"snap-{lsn:020d}.snap"


def replay(files):
    """Recover with an opaque snapshot. Returns (LSNs applied, the Wal, the names left)."""
    disk = SimDisk(files)
    applied = []
    wal = recover(disk, lambda lsn, rtype, payload: applied.append(lsn), lambda data, name: int(data))
    return applied, wal, disk.names()


def test_newest_snapshot_wins_and_covered_files_go():
    applied, wal, names = replay({snap(2): b"2", snap(5): b"5", seg_name(1): seg(1, 2, 2), seg_name(5): seg(5, 1, 2),
                                  seg_name(8): seg(8, 1)})
    assert names == [seg_name(5), seg_name(8), snap(5)]  # the lower snapshot and segment 1 are removed
    assert applied == [6, 7, 8]  # record 5 is in the snapshot: it is in a segment, but not applied again
    assert (wal.segment, wal.last_lsn, wal.durable_lsn) == (seg_name(8), 8, 8)
    assert (wal.size, wal.sealed, wal.snap_bytes) == (len(seg(8, 1)), len(seg(5, 1, 2)), 1)


def test_snapshot_without_segments_starts_a_segment():
    applied, wal, names = replay({snap(4): b"4"})
    assert (applied, names, wal.last_lsn, wal.size, wal.sealed) == ([], [seg_name(5), snap(4)], 4, 24, 0)


@pytest.mark.parametrize("files, name", [
    ({snap(4): b"3", seg_name(4): seg(4, 1)}, snap(4)),  # the snapshot's LSN is not the one in its name
    ({snap(4): b"4", seg_name(6): seg(6, 1)}, seg_name(6)),  # gap between the snapshot and the log (step 4)
    ({seg_name(1): seg(1, 2), seg_name(4): seg(4, 1)}, seg_name(4)),  # gap between segments
    ({seg_name(1): seg(1, 2), seg_name(2): seg(2, 1)}, seg_name(2)),  # overlap between segments
    ({snap(4): b"4", seg_name(1): seg(1, 2)}, snap(4)),  # the log ends before the snapshot (step 8)
    ({snap(4): b"4", seg_name(1): seg(1, 3)}, snap(4)),  # the log ends one record before the snapshot (step 8)
    ({seg_name(1): seg(1, 2)[:-1], seg_name(3): seg(3, 1)}, seg_name(1)),  # a torn tail in a sealed segment
    ({seg_name(1): seg(1, 2), seg_name(3): seg(3)[:10] + bytes(30)}, seg_name(3)),  # bad header, 40 bytes
    ({seg_name(1): seg(1, 2), seg_name(3): seg(4)}, seg_name(3)),  # a valid header for another LSN, 24 bytes
])
def test_refused(files, name):
    with pytest.raises(Corruption) as e:
        replay(files)
    assert e.value.name == name


def test_torn_new_segment_after_a_sealed_one():
    """A roll that crashed before the new header was synced (step 5): the previous segment is last again."""
    for torn in (b"", seg(4)[:23], bytes(24)):
        applied, wal, names = replay({seg_name(1): seg(1, 2, 1), seg_name(4): torn})
        assert (applied, names, wal.segment, wal.size, wal.sealed) == ([1, 2, 3], [seg_name(1)], seg_name(1),
                                                                         len(seg(1, 2, 1)), 0)
    # The previous segment is then treated as the last one: its torn tail is truncated.
    applied, wal, names = replay({seg_name(1): seg(1, 2) + b"torn", seg_name(3): b"x"})
    assert (applied, names, wal.size) == ([1, 2], [seg_name(1)], len(seg(1, 2)))


def test_unlink_of_a_torn_new_segment_is_synced():
    """Step 5 unlinks a torn new segment. If that unlink is not durable when the next roll creates a later
    segment, a crash can keep the new segment and bring back the torn one in front of it."""
    disk = SimDisk({seg_name(1): seg(1, 1, 1, 1), seg_name(4): b""})
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, b"x")
    wal.commit()
    disk.crash_at = disk.ops + 3  # the roll crashes at its sync_dir
    with pytest.raises(Crash):
        wal.roll()
    for label, state in disk.crash_states(subsets=True):
        assert [record[0] for record in read_log(state)] == [1, 2, 3, 4], label


def test_recovery_syncs_what_a_process_crash_left_unsynced():
    """kill -9 keeps the page cache. Recovery reads a batch whose sync never ran, or a segment whose directory entry
    was never synced, and a reply may depend on it (a DUP, or a follower's copy). So recovery makes both durable."""
    disk = SimDisk()
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, b"a")
    disk.crash_at = disk.ops + 1  # kill -9 between the commit's append and its sync
    with pytest.raises(Crash):
        wal.commit()
    disk.crash_at = None
    assert recover(disk, lambda lsn, rtype, payload: None).durable_lsn == 1  # the process restarts on the same files
    for label, state in disk.crash_states(subsets=True):  # then the power fails
        assert [record[0] for record in read_log(state)] == [1], label
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, b"b")
    wal.commit()
    disk.crash_at = disk.ops + 3  # kill -9 at the roll's sync_dir
    with pytest.raises(Crash):
        wal.roll()
    disk.crash_at = None
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, b"c")
    wal.commit()
    for label, state in disk.crash_states(subsets=True):
        assert [record[0] for record in read_log(state)] == [1, 2, 3], label


def test_a_refusal_truncates_nothing():
    """A torn tail is truncated only after every check passed, so a refused directory keeps its bytes."""
    files = {snap(3): b"3", seg_name(1): seg(1, 1, 1) + b"torn"}  # the log ends at LSN 2, before the snapshot
    disk = SimDisk(files)
    with pytest.raises(Corruption) as e:
        recover(disk, lambda lsn, rtype, payload: None, lambda data, name: int(data))
    assert e.value.name == snap(3)
    assert {name: disk.read(name) for name in disk.names()} == files


def test_files_with_other_names_are_left_alone():
    """Only exact duraq names count. A backup copy named like a segment must not make recovery unlink the real one."""
    log = seg(1, 1, 2)
    stray = {seg_name(1) + "~": b"13 bytes here", seg_name(1) + ".bak": log, snap(1) + ".bak": b"1",
             "seg-notes.txt": b"x", "notes.tmp": b"mine", "snap-1.tmp": b""}
    applied, wal, names = replay({seg_name(1): log, **stray})
    assert (applied, names) == ([1, 2, 3], sorted([seg_name(1), *stray]))
    disk = SimDisk({seg_name(1): log, **stray})
    compact(disk, State(), recover(disk, lambda lsn, rtype, payload: None))
    assert disk.names() == sorted([seg_name(1), snap(3), *stray])


def test_a_snapshot_under_both_names():
    """SimDisk never leaves a renamed file under both names; a real file system might. Step 1 deletes the .tmp."""
    applied, wal, names = replay({snap(4): b"4", "snap-00000000000000000004.tmp": b"4", seg_name(5): seg(5, 1)})
    assert (applied, names, wal.last_lsn) == ([5], [seg_name(5), snap(4)], 5)


def test_roll_with_pending_records():
    """roll starts the new segment at the next LSN to commit, so records pending at the roll go into it."""
    disk = SimDisk()
    wal = recover(disk, lambda lsn, rtype, payload: None)
    wal.append(1, b"a")
    wal.commit()
    wal.append(1, b"b")
    wal.roll()
    wal.commit()
    assert disk.names() == [seg_name(1), seg_name(2)]
    assert read_log(disk) == [(1, 1, b"a"), (2, 1, b"b")]
