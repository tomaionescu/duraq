"""Replication to one follower (DESIGN.md 13 and 11.6). No consensus and no automatic election: promote is manual.

Frames use the wire format of protocol.py. The follower sends {"op": "follow", "epoch", "lsn", "first", "crc"}
once (its epoch, its durable LSN, and the first LSN and CRC of its last batch, or 0 and 0), then
{"op": "acked", "lsn"} after each sync. The leader answers {"op": "welcome", "epoch", "target"} or
{"op": "diverged"}; after a welcome come an optional {"op": "snapshot", "lsn"} with the snapshot bytes, then
{"op": "batch"} frames, each with one batch exactly as the leader wrote it. The leader sends a batch only after
its own sync, so a follower holds a prefix of the leader's log of the same epoch. On a link with nothing to send,
the leader repeats its welcome every BEAT_MS, so a follower that hears nothing for longer connects again.
"""

import struct
import sys
from dataclasses import dataclass, replace
from typing import Callable

from duraq import protocol
from duraq.disk import Disk
from duraq.engine import Config, open_engine
from duraq.recovery import owned, snap_name, tmp_name
from duraq.wal import BATCH_HEADER, SEG_HEADER, Corruption, decode_batch, seg_name

UNSYNCED = "UNSYNCED"  # in a follower's directory: it may lack acknowledged records, so promote refuses
SEND_HIGH = 1 << 20  # batches are read for the follower only while it has fewer unsent bytes than this
MAX_FRAME = 1 << 31  # a snapshot frame holds the whole state
BEAT_MS = 1000


class Diverged(Exception):
    """The follower's last batch is not the leader's batch at that LSN, in the same epoch. The operator decides."""


class Stale(Exception):
    """A follower has a higher epoch than this leader: another node was promoted, and this one must follow it."""


@dataclass(slots=True)
class Cursor:
    """Next batch in one connection's append-only stream. Reconnect starts a fresh scan."""
    segment: str = ""
    lsn: int = 0
    offset: int = 0


def batches(disk: Disk, lsn: int, cursor: Cursor | None = None):
    """(first_lsn, bytes) of each batch in the segments, oldest first, from the segment that holds lsn."""
    names = owned(disk.names(), seg_name)
    for i, name in enumerate(names):
        if i + 1 < len(names) and int(names[i + 1][4:24]) <= lsn:
            continue
        data, at, off = disk.read(name), int(name[4:24]), SEG_HEADER.size
        # Compaction can remove a segment. Resume only on an exact match in the current directory.
        if cursor and cursor.segment == name and cursor.lsn == lsn:
            at, off = cursor.lsn, cursor.offset
        while got := decode_batch(data, off, at):
            if cursor:
                cursor.segment, cursor.lsn, cursor.offset = name, at + len(got[0]), got[1]
            yield at, data[off:got[1]]
            at, off = at + len(got[0]), got[1]


def read_from(disk: Disk, lsn: int, limit: int, cursor: Cursor | None = None) -> list[bytes] | None:
    """The batches from the one that starts at lsn, about limit bytes. None if none starts there: compacted."""
    out: list[bytes] = []
    for first, data in batches(disk, lsn, cursor):
        if first == lsn or out:
            out.append(data)
            limit -= len(data)
            if limit <= 0:
                break
        elif first > lsn:
            return None
    return out or None


# The leader's side. server is a duraq.server.Server; this runs after its commit, so the state holds exactly the
# durable records and a snapshot of it is the leader's log up to durable_lsn.

def lead(server) -> None:
    for conn in [c for c in server.conns if c.hello]:
        attach(server, conn, conn.hello)
        conn.hello = None
    if server.follower and not server.engine.state.paired:  # after every hello: no snapshot holds an unsynced pair
        server.engine.pair()
    if server.follower and not server.follower.closing:
        pump(server)


def attach(server, conn, hello: dict) -> None:
    """Answer a follow hello (DESIGN.md 13 step 3, as changed in 11.6)."""
    engine = server.engine
    wal, state = engine.wal, engine.state
    epoch, lsn, first, crc = (hello.get(k) for k in ("epoch", "lsn", "first", "crc"))
    if not all(type(v) is int and v >= 0 for v in (epoch, lsn, first, crc)) or crc >> 32:
        return _drop(conn)
    if server.follower and not server.follower.closing and server.link_ms <= server.silent_at:
        return _drop(conn)  # a second follower while the first acks: displaced, the first would lack acked writes
    if epoch > state.epoch:
        raise Stale(f"a follower has epoch {epoch}, this node {state.epoch}: restart this node with --follow")
    # The follower's log is a prefix of this one if its last record is in this epoch, or in the epoch before, before
    # the record that began this one. That holds while each epoch has one leader: never promote both nodes.
    ours = lsn <= wal.durable_lsn and (epoch == state.epoch or (epoch == state.epoch - 1 and lsn < state.epoch_lsn))
    mine = None  # this node's batch at first; b"" if its batches there start elsewhere; None if not compared
    cursor = Cursor()
    for at, data in batches(wal.disk, first, cursor) if first and ours else ():
        if at > first:
            break
        mine = data if at == first else b""
        if at == first:
            break
    if (not ours and epoch == state.epoch) or (mine is not None and mine[4:8] != struct.pack("<I", crc)):
        conn.out += protocol.frame({"op": "diverged"})
        print(f"duraq: DIVERGED: the follower's log (epoch {epoch}, LSN {lsn}) is not a prefix of this one",
              file=sys.stderr, flush=True)  # two leaders in one epoch
        return _drop(conn, keep_out=True)
    if (not ours or (lsn and mine is None)
            or (lsn < wal.durable_lsn and read_from(wal.disk, lsn + 1, 1, replace(cursor)) is None)):
        lsn = -1  # an older epoch's tail, a last batch not compared, or compacted past it: it starts from a snapshot
    if server.follower:
        _drop(server.follower)
    conn.out += protocol.frame({"op": "welcome", "epoch": state.epoch, "target": wal.durable_lsn})
    if lsn < 0:
        lsn = wal.durable_lsn
        conn.out += protocol.frame({"op": "snapshot", "lsn": lsn}, state.encode(lsn))
        server.acked = 0
    else:
        server.acked = lsn
    server.cursor = cursor
    server.follower, server.next_lsn, server.silent_at = conn, lsn + 1, server.link_ms + 3 * BEAT_MS


def pump(server) -> None:
    """Read the follower's acks, then queue the batches it lacks while it has fewer than SEND_HIGH unsent bytes."""
    conn, wal = server.follower, server.engine.wal
    try:
        while got := protocol.parse(conn.inbuf, protocol.MAX_PAYLOAD):
            del conn.inbuf[:got[2]]
            lsn = got[0].get("lsn")
            if got[0].get("op") != "acked" or type(lsn) is not int:
                raise protocol.FrameError("not an ack")
            server.acked, server.silent_at = max(server.acked, lsn), server.link_ms + 3 * BEAT_MS
    except protocol.FrameError:
        return _drop(conn)
    while len(conn.out) < SEND_HIGH and server.next_lsn <= wal.durable_lsn:
        if wal.last_batch and BATCH_HEADER.unpack_from(wal.last_batch)[4] == server.next_lsn:
            found = [wal.last_batch]
            cursor = server.cursor
            cursor.segment, cursor.lsn, cursor.offset = wal.segment, wal.durable_lsn + 1, wal.size
        else:
            found = read_from(wal.disk, server.next_lsn, SEND_HIGH, server.cursor)
        if found is None:  # compacted past it: the follower connects again and gets a snapshot
            return _drop(conn)
        for data in found:
            conn.out += protocol.frame({"op": "batch"}, data)
            server.next_lsn += BATCH_HEADER.unpack_from(data)[3]  # its count
    if not conn.out and server.link_ms >= server.beat_at:  # everything is sent: the welcome again, as a heartbeat
        conn.out += protocol.frame({"op": "welcome", "epoch": server.engine.state.epoch, "target": wal.durable_lsn})
    if conn.out:
        server.beat_at = server.link_ms + BEAT_MS


def _drop(conn, keep_out: bool = False) -> None:
    """Close the connection once its output is sent. The server forgets it as the follower when it closes."""
    conn.closing, conn.hello = True, None
    conn.inbuf.clear()
    if not keep_out:
        conn.out.clear()


# The follower's side.

class Follower:
    """Writes and syncs the leader's batches, then applies them and acks. send(frame) must hand the bytes to the
    network at once. Any OSError must end the process, as on the leader."""

    def __init__(self, disk: Disk, cfg: Config, send: Callable[[bytes], None]) -> None:
        self.disk, self.cfg, self.send = disk, cfg, send
        was_synced = UNSYNCED not in disk.names()
        try:
            self.engine = open_engine(disk, cfg)
        except Corruption:
            if was_synced:  # refuse, and leave the directory as it was: a second start must refuse too
                raise
            self.wipe()  # a resync that a crash interrupted; a follower out of sync holds nothing the leader lacks
            self.engine = open_engine(disk, cfg)
        self.unsync()  # until it has caught up with this leader again
        self.inbuf = bytearray()
        self.target_epoch = self.target = -1  # epoch and durable LSN of the last welcome

    def unsync(self) -> None:
        if UNSYNCED not in self.disk.names():
            self.disk.create(UNSYNCED)
            self.disk.sync_dir()
        self.synced = False

    def wipe(self) -> None:
        names = self.disk.names()
        for name in owned(names, seg_name) + owned(names, snap_name) + owned(names, tmp_name):
            self.disk.unlink(name)
        self.disk.sync_dir()

    def hello(self) -> bytes:
        """The first frame on a new connection to the leader."""
        self.inbuf.clear()
        self.target_epoch = self.target = -1
        wal = self.engine.wal
        first, data = 0, bytes(8)
        for first, data in batches(self.disk, wal.durable_lsn):
            pass  # keep only the last batch
        return protocol.frame({"op": "follow", "epoch": self.engine.state.epoch, "lsn": wal.durable_lsn,
                               "first": first, "crc": struct.unpack_from("<I", data, 4)[0]})

    def receive(self, data: bytes) -> None:
        """Run every complete frame. Raises Diverged, or ValueError for bytes a leader does not send."""
        self.inbuf += data
        raw: list[tuple[bytes, list]] = []
        lsn = self.engine.wal.durable_lsn
        while got := protocol.parse(self.inbuf, MAX_FRAME):
            header, payload, size = got
            del self.inbuf[:size]
            op = header.get("op")
            if op == "batch":
                found = decode_batch(payload, 0, lsn + 1)
                if found is None or found[1] != len(payload):
                    raise ValueError(f"not the batch at LSN {lsn + 1}")
                raw.append((payload, found[0]))
                lsn += len(found[0])
                if self.synced:  # one sync per batch, as the leader wrote it: else a crash may look like corruption
                    self.write(raw)
                    raw = []
                continue
            self.write(raw)
            raw = []
            if op == "welcome" and type(header.get("target")) is int:
                self.target_epoch = header.get("epoch")
                if self.target_epoch != self.engine.state.epoch:  # out of sync before a newer epoch is written
                    self.unsync()
                self.target = header["target"]
                if self.synced:  # the leader's sign of life; never while unsynced: it may hold an older epoch's tail
                    self.send(protocol.frame({"op": "acked", "lsn": self.engine.wal.durable_lsn}))
            elif op == "snapshot" and type(header.get("lsn")) is int:
                self.install(payload, header["lsn"])
                lsn = self.engine.wal.durable_lsn
            elif op == "diverged":
                raise Diverged(f"this node's last batch differs from the leader's, in epoch {self.engine.state.epoch}")
            else:
                raise ValueError(f"unexpected frame {header!r}")
            self.check()
        self.write(raw)

    def write(self, raw: list[tuple[bytes, list]]) -> None:
        """Sync the batches, then apply them (never before the sync), then ack."""
        if not raw:
            return
        engine = self.engine
        lsn = engine.wal.durable_lsn
        engine.wal.write(b"".join(data for data, _ in raw), lsn + sum(len(records) for _, records in raw))
        for _, records in raw:
            for rtype, payload in records:
                lsn += 1
                engine.state.apply(lsn, rtype, payload)
        engine.maintain()
        self.check()
        self.send(protocol.frame({"op": "acked", "lsn": engine.wal.durable_lsn}))

    def check(self) -> None:
        """A paired log must reach the welcome LSN in its epoch. An older tail may be just as long."""
        if (not self.synced and 0 <= self.target <= self.engine.wal.durable_lsn
                and self.engine.state.paired and self.engine.state.epoch == self.target_epoch):
            self.disk.unlink(UNSYNCED)
            self.disk.sync_dir()
            self.synced = True

    def install(self, data: bytes, lsn: int) -> None:
        """Replace this directory with the leader's snapshot. Out of sync until it has caught up again."""
        self.unsync()
        self.wipe()
        tmp = tmp_name(lsn)
        self.disk.create(tmp)
        self.disk.append(tmp, data)
        self.disk.sync(tmp)
        self.disk.rename(tmp, snap_name(lsn))
        self.disk.sync_dir()
        self.engine = open_engine(self.disk, self.cfg)  # recovery checks the snapshot and makes the segment
        self.send(protocol.frame({"op": "acked", "lsn": lsn}))
