"""The crash model of DESIGN.md 2.1: SimDisk produces each kind of post-crash state it promises.

The log itself never has two pending operations on one file, so CE alone does not reach some of these.
"""

import random

import pytest

from simdisk import SimDisk


def contents(disk, name="f"):
    return [state.read(name) for _, state in disk.crash_states() if name in state.names()]


def test_pending_appends():
    base, a, b = b"s" * 100, bytes(range(1, 256)) * 4 + b"\x01" * 4, b"\xfe" * 700  # a: 1,024 non-zero bytes
    disk = SimDisk({"f": base})
    disk.append("f", a)
    disk.append("f", b)
    got = contents(disk)
    full = len(base + a)
    assert all(g.startswith(base) for g in got)  # synced bytes survive
    assert base in got and base + a in got and base + a + b in got  # every prefix of the pending appends
    assert base + a[:1] in got  # cut, rest absent
    assert base + a[:1] + bytes(len(a) - 1) in got  # cut, rest zeros
    # cut after 1 byte, rest garbage: neither the data nor zeros
    assert any(len(g) == full and g[:101] == base + a[:1] and g[101] != a[1] and g[-1] != 0 for g in got)
    # middle sector (file bytes 512 to 1024) garbage, later bytes present
    assert any(len(g) == full and g[:512] == base + a[:412] and g[512:1024] != a[412:924] and g[1024:] == a[924:]
               for g in got)
    # earlier append garbage, later append present
    assert any(g.endswith(b) and len(g) == full + len(b) and g[100:full] not in (a, bytes(len(a))) for g in got)


def test_pending_truncate():
    disk = SimDisk({"f": b"abc"})
    disk.truncate("f", 1)
    assert sorted(contents(disk)) == [b"a", b"abc"]


def test_failed_sync_drops_pending():
    disk = SimDisk({"f": b"x"})
    disk.append("f", b"y")
    disk.fail_sync_at = 0
    with pytest.raises(OSError):
        disk.sync("f")
    assert disk.read("f") == b"x" and contents(disk) == [b"x"]


def test_directory_prefixes():
    disk = SimDisk()
    disk.create("a")
    disk.sync_dir()
    disk.create("b")
    disk.unlink("a")
    assert sorted(tuple(state.names()) for _, state in disk.crash_states()) == [("a",), ("a", "b"), ("b",)]
    # crash_random: every subset of the two operations, including the unlink without the create
    assert {tuple(disk.crash_random(random.Random(s)).names()) for s in range(20)} == {("a",), ("a", "b"), ("b",), ()}


def test_flip_damages_the_synced_bytes():
    disk = SimDisk({"f": b"ab"})
    disk.flip("f", 0, 1)
    assert contents(disk) == [b"`b"]  # ord("a") ^ 1 == ord("`")
