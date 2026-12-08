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


def test_rename():
    """After a crash a renamed file has its old name or its new one, never both and never neither.
    The rename is durable only after sync_dir. The file's pending writes move with it."""
    disk = SimDisk({"a": b"x", "b": b"old"})
    disk.rename("a", "b")
    assert disk.names() == ["b"] and disk.read("b") == b"x"
    assert sorted((tuple(s.names()), s.read("b")) for _, s in disk.crash_states()) == [
        (("a", "b"), b"old"), (("b",), b"x")]
    disk.sync_dir()
    assert [tuple(s.names()) for _, s in disk.crash_states()] == [("b",)]
    disk = SimDisk({"t": b""})
    disk.append("t", b"data")
    disk.rename("t", "s")
    got = {(tuple(st.names()), st.read(st.names()[0])) for _, st in disk.crash_states()}
    assert {(("s",), b""), (("s",), b"data"), (("t",), b""), (("t",), b"data")} <= got


def test_subsets_of_directory_operations():
    """crash_states(subsets=True) keeps any subset of the unsynced directory operations, not only prefixes.
    A rename or unlink acts only on the file it was issued for."""
    disk = SimDisk()
    disk.create("t")
    disk.rename("t", "s")
    disk.sync_dir()
    disk.create("x")
    disk.unlink("s")
    assert sorted(tuple(st.names()) for _, st in disk.crash_states()) == [("s",), ("s", "x"), ("x",)]
    assert sorted(tuple(st.names()) for _, st in disk.crash_states(subsets=True)) == [(), ("s",), ("s", "x"), ("x",)]
    disk = SimDisk()
    disk.create("t")
    disk.rename("t", "s")
    assert sorted(tuple(st.names()) for _, st in disk.crash_states(subsets=True)) == [(), (), ("s",), ("t",)]
    # By identity, not by name: the unlink of "a" was issued for the renamed file, so it never removes the old "a".
    disk = SimDisk({"a": b"old"})
    disk.create("t")
    disk.append("t", b"new")
    disk.sync("t")
    disk.rename("t", "a")
    disk.unlink("a")
    assert sorted((tuple(st.names()), tuple(st.read(n) for n in st.names()))
                  for _, st in disk.crash_states(subsets=True)) == [
        ((), ()), (("a",), (b"new",)), (("a",), (b"old",)), (("a",), (b"old",)), (("a",), (b"old",)),
        (("a",), (b"old",)), (("a", "t"), (b"old", b"new")), (("a", "t"), (b"old", b"new"))]
