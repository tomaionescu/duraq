"""FLIP: flip every bit of small synced files and compare recovery with the rules of DESIGN.md 7.1 steps 2 and 7."""

from crashenum import expected, make_batches, read_log, run
from duraq.engine import Config, open_engine
from duraq.recovery import compact, recover
from duraq.state import State
from duraq.wal import SEG_HEADER, Corruption, decode_batch, encode_batch, seg_name
from simdisk import SimDisk


def outcome(disk, name):
    try:
        log = read_log(disk)
    except Corruption as e:
        return ("Corruption", e.name, e.offset)
    return ("ok", len(log), len(disk.read(name)))


def test_flip_every_bit():
    batches = make_batches(seed=2, commits=4, max_size=60)
    disk = SimDisk()
    for _ in run(disk, batches):
        pass
    [name] = disk.names()
    data = disk.read(name)
    starts = [SEG_HEADER.size]
    for batch in batches:
        starts.append(starts[-1] + len(encode_batch(1, batch)))
    assert starts[-1] == len(data)
    last = starts[-2]
    kept = len(expected(batches)) - len(batches[-1])

    case = 0
    for off in range(len(data)):
        if off < SEG_HEADER.size:
            want = ("Corruption", name, 0)
        elif off >= last:
            want = ("ok", kept, last)  # damage in the last batch looks like a torn write: truncated
        else:
            want = ("Corruption", name, max(s for s in starts if s <= off))
        for bit in range(8):
            case += 1
            damaged = SimDisk({name: data})
            damaged.flip(name, off, 1 << bit)
            got = outcome(damaged, name)
            assert got == want, f"case {case}: bit {bit} of byte {off} flipped: got {got}, want {want}"


def test_flip_snapshot_and_sealed_segments():
    """A snapshot, a sealed segment of two batches and an active one of two. Any flip in the snapshot or in
    the sealed segment is Corruption at the snapshot's header or body, or at the damaged batch (G4)."""
    disk = SimDisk()
    e = open_engine(disk, Config(segment_bytes=10**9))  # rolls and compactions are called by hand below
    e.enqueue(b"a", b"ka", 1)
    e.enqueue(b"b", b"", 1)
    e.commit()
    e.wal.roll()
    compact(disk, e.state, e.wal)
    e.lease(2, 10, 2)
    e.commit()
    e.ack(1, 1)
    e.commit()
    e.wal.roll()
    e.nack(2, 1, 3)
    e.enqueue(b"c", b"kc", 3)
    e.commit()
    e.dead_list()
    e.lease(1, 10, 4)
    e.commit()
    snap, sealed, active = "snap-00000000000000000002.snap", seg_name(3), seg_name(6)
    assert disk.names() == [sealed, active, snap]
    files = {name: disk.read(name) for name in disk.names()}

    def batch_at(name, off):
        starts, lsn = [SEG_HEADER.size], int(name[4:24])
        while starts[-1] < len(files[name]):
            records, end = decode_batch(files[name], starts[-1], lsn)
            lsn += len(records)
            starts.append(end)
        assert len(starts) == 3, "each segment holds two batches"
        return max(s for s in starts[:-1] if s <= off)

    def outcome(damaged):
        state = State()
        try:
            lsn = recover(damaged, state.apply, state.decode).last_lsn
        except Corruption as e:
            return ("Corruption", e.name, e.offset)
        return ("ok", lsn, len(damaged.read(active)))

    last = batch_at(active, len(files[active]) - 1)
    case = 0
    for name, data in files.items():
        for off in range(len(data)):
            if name == snap:
                want = ("Corruption", snap, 0 if off < 48 else 48)
            elif off < SEG_HEADER.size:
                want = ("Corruption", name, 0)
            elif name == active and off >= last:
                want = ("ok", 7, last)  # the last batch of the log: a torn write, truncated
            else:
                want = ("Corruption", name, batch_at(name, off))
            for bit in range(8):
                case += 1
                damaged = SimDisk(files)
                damaged.flip(name, off, 1 << bit)
                got = outcome(damaged)
                assert got == want, f"case {case}: bit {bit} of byte {off} of {name}: got {got}, want {want}"
