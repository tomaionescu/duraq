"""The disk interface and the real disk. The only module that touches the OS."""

import fcntl
import os
from typing import Protocol


class Disk(Protocol):
    """A flat directory of files. Every method may raise OSError."""

    def names(self) -> list[str]: ...
    def read(self, name: str) -> bytes: ...
    def create(self, name: str) -> None: ...
    def append(self, name: str, data: bytes) -> None: ...
    def sync(self, name: str) -> None: ...
    def truncate(self, name: str, size: int) -> None: ...
    def unlink(self, name: str) -> None: ...
    def sync_dir(self) -> None: ...
    def rename(self, old: str, new: str) -> None: ...



class RealDisk:
    """Files in one directory. sync is "full", "fsync" or "none".

    "full" asks the drive to flush: F_FULLFSYNC on macOS, os.fsync elsewhere.
    "fsync" (not power-safe on macOS) and "none" (page cache only) are for benchmarks.
    Each file written to stays open until unlink or close, so its sync uses the descriptor
    that wrote: on Linux a writeback error can be lost while no descriptor is open.
    """

    def __init__(self, root: str, sync: str = "full") -> None:
        if sync not in ("full", "fsync", "none"):
            raise ValueError(f"unknown sync mode {sync!r}")
        self.root = root
        self.mode = sync
        self.fds: dict[str, int] = {}  # name -> descriptor opened for appending

    def close(self) -> None:
        for fd in self.fds.values():
            os.close(fd)
        self.fds = {}

    def _path(self, name: str) -> str:
        return os.path.join(self.root, name)

    def names(self) -> list[str]:
        return sorted(os.listdir(self.root))

    def read(self, name: str) -> bytes:
        with open(self._path(name), "rb") as f:
            return f.read()

    def _fd(self, name: str) -> int:
        if name not in self.fds:
            self.fds[name] = os.open(self._path(name), os.O_WRONLY | os.O_APPEND)
        return self.fds[name]

    def create(self, name: str) -> None:
        self.fds[name] = os.open(self._path(name), os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_EXCL, 0o644)

    def append(self, name: str, data: bytes) -> None:
        fd = self._fd(name)
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]

    def sync(self, name: str) -> None:
        self._sync_fd(self._fd(name))

    def truncate(self, name: str, size: int) -> None:
        os.ftruncate(self._fd(name), size)

    def unlink(self, name: str) -> None:
        os.unlink(self._path(name))
        if name in self.fds:
            os.close(self.fds.pop(name))

    def rename(self, old: str, new: str) -> None:
        os.rename(self._path(old), self._path(new))
        if new in self.fds:  # the file that new named is replaced
            os.close(self.fds.pop(new))
        if old in self.fds:
            self.fds[new] = self.fds.pop(old)

    def sync_dir(self) -> None:
        # B0 found that F_FULLFSYNC succeeds on a directory descriptor on macOS.
        fd = os.open(self.root, os.O_RDONLY)
        try:
            self._sync_fd(fd)
        finally:
            os.close(fd)

    def _sync_fd(self, fd: int) -> None:
        if self.mode == "none":
            return
        if self.mode == "full" and hasattr(fcntl, "F_FULLFSYNC"):
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        else:
            os.fsync(fd)
