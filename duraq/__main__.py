"""The command line: python -m duraq inspect|serve|promote --dir DIR; --help after a command describes it.

serve exits with 0 after SIGTERM or SIGINT, with 1 if recovery refuses to start, with 2 if DIR cannot be read, another
process serves it, the port cannot be bound, or DIR is a follower's that is not in sync and --follow is missing, with 3
if a follower has a higher epoch (another node was promoted), with 4 if this follower's log diverged from its leader's,
and with 70 after an I/O error while serving. It locks DIR/LOCK. promote exits with 1 if DIR is not in sync or does
not recover, and with 2 if DIR cannot be read or another process serves it.
inspect never changes DIR. It exits with 1 if recovery would refuse to start, and with 2 if DIR cannot be read.
"""

import argparse
import fcntl
import hashlib
import os
import re
import shutil
import sys
import tempfile

from duraq.disk import RealDisk
from duraq.engine import Config, open_engine
from duraq.recovery import owned, recover, snap_name, tmp_name
from duraq.replica import UNSYNCED, Diverged, Stale
from duraq.server import serve
from duraq.state import DEAD, LEASED, READY, State
from duraq.wal import Corruption, decode_header, scan_segment, seg_name


def describe(name: str, data: bytes) -> str:
    if name == UNSYNCED:
        return "a follower that may lack acknowledged records; promote refuses"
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
    return "lock file of serve and promote" if name == "LOCK" else "not a duraq file"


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
    print(f"verify: ok, last LSN {lsn}, epoch {state.epoch}, paired {int(state.paired)}, {len(state.jobs)} jobs "
          f"({count[0]} ready, {count[1]} leased, {count[2]} dead), {len(state.keys)} keys")
    print(f"state sha256 {hashlib.sha256(state.encode(lsn)).hexdigest()}")
    return 0


def promote(disk: RealDisk, unsynced: bool) -> int:
    """Append EPOCH(epoch + 1) and sync it (DESIGN.md 13). Run it on one node only: two promotes diverge."""
    try:
        if unsynced:
            print(f"duraq: refused: this follower may lack acknowledged records ({UNSYNCED} exists)", file=sys.stderr)
            return 1
        engine = open_engine(disk, Config())
        engine.promote()
        engine.commit()
    finally:
        disk.close()
    print(f"duraq: promoted to epoch {engine.state.epoch} at LSN {engine.wal.durable_lsn} (from epoch "
          f"{engine.state.epoch - 1}); start it with serve")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m duraq", epilog=__doc__.split("\n\n", 1)[1],
                                     formatter_class=argparse.RawDescriptionHelpFormatter)  # the exit codes
    commands = parser.add_subparsers(dest="command", required=True)
    inspecting = commands.add_parser("inspect", help="list, verify and hash a data directory without changing it")
    serving = commands.add_parser("serve", help="recover a data directory and serve it")
    promoting = commands.add_parser("promote", help="make a stopped follower a leader in a new epoch")
    for sub in (inspecting, serving, promoting):
        sub.add_argument("--dir", required=True, help="the data directory; it must exist")
    serving.add_argument("--port", type=int, required=True, help="0 picks a free port; the first line printed names it")
    serving.add_argument("--host", default="127.0.0.1", help="IPv4 address to bind (default %(default)s); a container "
                         "needs 0.0.0.0")
    serving.add_argument("--max-attempts", type=int, default=Config.max_attempts,
                         help="leases before a job is dead (default %(default)s)")
    serving.add_argument("--follow", metavar="HOST:PORT", help="be the follower of the leader at HOST:PORT")
    args = parser.parse_args(argv)
    if args.command == "serve" and args.max_attempts < 1:
        serving.error("--max-attempts must be at least 1")
    if args.command == "serve" and args.follow and not re.fullmatch(r"[^:]+:\d+", args.follow):
        serving.error("--follow must be HOST:PORT")
    if not os.path.isdir(args.dir):
        print(f"duraq: {args.dir} does not exist or is not a directory", file=sys.stderr)
        return 2
    if args.command in ("serve", "promote"):
        try:
            lock = os.open(os.path.join(args.dir, "LOCK"), os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # one server per directory; held until the process ends
            unsynced = os.path.exists(os.path.join(args.dir, UNSYNCED))
            if args.command == "promote":
                code = promote(RealDisk(args.dir), unsynced)
            elif unsynced and not args.follow:
                print(f"duraq: {args.dir} is a follower's that may lack acknowledged records; start it with --follow",
                      file=sys.stderr)
                code = 2
            else:
                serve(RealDisk(args.dir), args.port, Config(max_attempts=args.max_attempts), args.host, args.follow)
                code = 0
            os.close(lock)
            return code
        except BlockingIOError:  # before recovery, which would change the files of the server that holds the lock
            print(f"duraq: another process serves {args.dir}", file=sys.stderr)
            return 2
        except Corruption as e:
            print(f"duraq: recovery refuses to start: {e}", file=sys.stderr)
            return 1
        except Stale as e:
            print(f"duraq: stale leader, exiting: {e}", file=sys.stderr)
            return 3
        except Diverged as e:
            print(f"duraq: DIVERGED, exiting: {e}. The operator decides which node keeps its log", file=sys.stderr)
            return 4
        except (OSError, OverflowError) as e:  # before serving, or a port above 65535; a disk error in serve exits 70
            print(f"duraq: {e}", file=sys.stderr)
            return 2
    try:
        return inspect(args.dir)
    except OSError as e:  # an unreadable DIR; 2 keeps exit code 1 for "recovery would refuse"
        print(f"duraq: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
