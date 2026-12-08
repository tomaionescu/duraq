"""DIFF: RealDisk and SimDisk read back the same bytes. Spy test for the sync call (Z0)."""

import fcntl
import os
import random
import sys
import tempfile

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from duraq.disk import RealDisk
from duraq.recovery import recover
from simdisk import SimDisk

names = st.sampled_from(["a", "b", "c"])
ops = st.lists(st.one_of(
    st.tuples(st.just("create"), names),
    st.tuples(st.just("append"), names, st.binary(max_size=1500)),
    st.tuples(st.just("truncate"), names, st.integers(0, 3000)),
    st.tuples(st.just("unlink"), names),
    st.tuples(st.just("sync"), names),
    st.tuples(st.just("sync_dir")),
    st.tuples(st.just("rename"), names, names),
), max_size=30)


@settings(max_examples=100, deadline=None)
@given(ops)
def test_diff(ops):
    with tempfile.TemporaryDirectory() as root:
        disks = [RealDisk(root), SimDisk()]
        try:
            for op in ops:
                errors = []
                for disk in disks:
                    try:
                        getattr(disk, op[0])(*op[1:])
                        errors.append(None)
                    except OSError as e:
                        errors.append(type(e))
                assert errors[0] == errors[1], op
                real, sim = disks
                assert real.names() == sim.names()
                for name in real.names():
                    assert real.read(name) == sim.read(name)
        finally:
            disks[0].close()


@pytest.mark.parametrize("mode", ["full", "fsync", "none"])
def test_sync_call(mode, tmp_path, monkeypatch):
    """Z0 cannot be caught in simulation, so this spies on the call RealDisk makes and the file it syncs."""
    calls = []
    full = getattr(fcntl, "F_FULLFSYNC", None)
    monkeypatch.setattr(fcntl, "fcntl", lambda fd, cmd, *args: calls.append(
        ("F_FULLFSYNC" if cmd == full else cmd, os.fstat(fd).st_ino)))
    monkeypatch.setattr(os, "fsync", lambda fd: calls.append(("fsync", os.fstat(fd).st_ino)))
    disk = RealDisk(str(tmp_path), sync=mode)
    disk.create("a")
    disk.append("a", b"x")
    disk.sync("a")
    disk.sync_dir()
    disk.close()
    want = {"full": "F_FULLFSYNC" if sys.platform == "darwin" else "fsync", "fsync": "fsync", "none": None}[mode]
    file, root = os.stat(tmp_path / "a").st_ino, os.stat(tmp_path).st_ino
    assert calls == ([(want, file), (want, root)] if want else [])


def test_unknown_sync_mode_is_refused(tmp_path):
    with pytest.raises(ValueError):
        RealDisk(str(tmp_path), sync="ful")


def test_append_loops_on_short_writes(tmp_path, monkeypatch):
    write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: write(fd, data[:7]))
    disk = RealDisk(str(tmp_path))
    disk.create("a")
    data = random.Random(1).randbytes(1000)
    disk.append("a", data)
    disk.close()
    assert disk.read("a") == data


def test_file_stays_open_from_write_to_sync(tmp_path, monkeypatch):
    """On Linux a writeback error can be lost if no descriptor is open when it happens."""
    events = []

    def spy(name):
        real = getattr(os, name)

        def call(fd, *args):
            events.append(name)
            return real(fd, *args)
        monkeypatch.setattr(os, name, call)

    for name in ("write", "close", "fsync"):
        spy(name)
    disk = RealDisk(str(tmp_path), sync="fsync")
    disk.create("a")
    events.clear()
    disk.append("a", b"x")
    disk.sync("a")
    disk.close()
    assert events == ["write", "fsync", "close"]


def test_reopened_log_appends_at_the_end(tmp_path):
    """A new RealDisk on an existing log opens the segment for appending, as after a restart."""
    for payload in (b"a", b"b"):
        disk = RealDisk(str(tmp_path))
        wal = recover(disk, lambda lsn, rtype, data: None)
        wal.append(1, payload)
        wal.commit()
        disk.close()
    log = []
    disk = RealDisk(str(tmp_path))
    recover(disk, lambda lsn, rtype, data: log.append((lsn, rtype, data)))
    disk.close()
    assert log == [(1, 1, b"a"), (2, 1, b"b")]


def test_disk_can_be_used_after_close(tmp_path):
    """After close a kept descriptor number may belong to another file, so none may be reused."""
    disk = RealDisk(str(tmp_path))
    disk.create("a")
    disk.append("a", b"x")
    disk.close()
    disk.append("a", b"y")
    disk.sync("a")
    disk.close()
    assert disk.read("a") == b"xy"


def test_rename_keeps_the_open_descriptor(tmp_path):
    """After a rename the file is still written and synced through the descriptor that wrote it."""
    disk = RealDisk(str(tmp_path), sync="fsync")
    disk.create("t")
    disk.append("t", b"x")
    fd = disk.fds["t"]
    disk.create("s")
    replaced = disk.fds["s"]
    disk.rename("t", "s")  # replaces s, whose descriptor is closed
    assert disk.fds == {"s": fd}
    with pytest.raises(OSError):
        os.fstat(replaced)
    disk.append("s", b"y")
    disk.sync("s")
    disk.close()
    assert disk.names() == ["s"] and disk.read("s") == b"xy"
