"""FLIP: flip every bit of a small synced log and compare recovery with the rule of DESIGN.md 7.1 step 7."""

from crashenum import expected, make_batches, read_log, run
from duraq.wal import SEG_HEADER, Corruption, encode_batch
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
