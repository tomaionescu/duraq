"""Command line.

    python -m duraq serve --dir DIR --port PORT   recover DIR and serve on 127.0.0.1:PORT until SIGTERM
        [--host HOST] [--max-attempts N]          bind HOST instead (a container needs 0.0.0.0); dead after N leases
    python -m duraq inspect DIR                   list the files with their LSN ranges, run recovery on a copy,
                                                  and print the hash of the recovered canonical state

serve exits with 0 after SIGTERM or SIGINT, with 1 if recovery refuses to start, with 2 if DIR cannot be read, another
process serves it, or the port cannot be bound, and with 70 after a disk error while serving. It locks DIR/LOCK.
inspect never changes DIR. It exits with 1 if recovery would refuse to start, and with 2 if DIR cannot be read.
"""

import argparse
import fcntl
import hashlib
import os
import shutil
import sys
import tempfile

from duraq.disk import RealDisk
from duraq.engine import Config
from duraq.recovery import owned, recover, snap_name, tmp_name
from duraq.server import serve
from duraq.state import DEAD, LEASED, READY, State
from duraq.wal import Corruption, decode_header, scan_segment, seg_name


def describe(name: str, data: bytes) -> str:
    if owned([name], tmp_name):
        return "snapshot in progress; recovery removes it"
    if owned([name], snap_name):
        state = State()
        try:
            lsn = state.decode(data, name)
        except Corruption as e:
            return f"snapshot, damaged: {e}"
        return f"snapshot up to LSN {lsn}: {len(state.jobs)} jobs, {len(state.done)} done keys"
    if owned([name], seg_name):
        base = decode_header(data)
        if base is None:
            return "segment, bad header"
        records, end, later = scan_segment(data, base)
        text = f"segment, LSN {base}..{base + len(records) - 1}" if records else f"segment at LSN {base}, no records"
        if end < len(data):
            text += f"; invalid from byte {end}" + (", with a valid batch after it" if later else "")
        return text
    return "not a duraq file"


def inspect(root: str) -> int:
    # Only plain files: a subdirectory (lost+found at a mount root) is not part of the log.
    names = sorted(n for n in os.listdir(root) if os.path.isfile(os.path.join(root, n)))
    for name in names:
        with open(os.path.join(root, name), "rb") as f:
            data = f.read()
        print(f"{name}  {len(data):,} bytes  {describe(name, data)}")
    with tempfile.TemporaryDirectory() as copy:  # recovery may truncate and unlink; inspect must not
        for name in names:
            shutil.copyfile(os.path.join(root, name), os.path.join(copy, name))
        disk = RealDisk(copy, sync="none")
        state = State()
        try:
            lsn = recover(disk, state.apply, state.decode).last_lsn
        except Corruption as e:
            print(f"verify: recovery refuses to start: {e}")
            return 1
        finally:
            disk.close()
    count = [sum(job.state == s for job in state.jobs.values()) for s in (READY, LEASED, DEAD)]
    print(f"verify: ok, last LSN {lsn}, {len(state.jobs)} jobs ({count[0]} ready, {count[1]} leased, "
          f"{count[2]} dead), {len(state.keys)} keys")
    print(f"state sha256 {hashlib.sha256(state.encode(lsn)).hexdigest()}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m duraq")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("inspect", help="list, verify and hash a data directory without changing it").add_argument("dir")
    serving = commands.add_parser("serve", help="recover a data directory and serve it")
    serving.add_argument("--dir", required=True)
    serving.add_argument("--port", type=int, required=True, help="0 picks a free port; the first line printed names it")
    serving.add_argument("--host", default="127.0.0.1", help="IPv4 address to bind; a container needs 0.0.0.0")
    serving.add_argument("--max-attempts", type=int, default=Config.max_attempts, help="leases before it is dead")
    args = parser.parse_args(argv)
    if args.command == "serve":
        if args.max_attempts < 1:
            parser.error("--max-attempts must be at least 1")
        try:
            lock = os.open(os.path.join(args.dir, "LOCK"), os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # one server per directory; held until the process ends
            serve(RealDisk(args.dir), args.port, Config(max_attempts=args.max_attempts), args.host)
        except BlockingIOError:  # before recovery, which would change the files of the server that holds the lock
            print(f"error: another process serves {args.dir}", file=sys.stderr)
            return 2
        except Corruption as e:
            print(f"duraq: recovery refuses to start: {e}", file=sys.stderr)
            return 1
        except OSError as e:  # before serving: a disk error while serving ends the process with 70 inside serve
            print(f"error: {e}", file=sys.stderr)
            return 2
        return 0
    try:
        return inspect(args.dir)
    except OSError as e:  # a missing or unreadable DIR; 2 keeps exit code 1 for "recovery would refuse"
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
