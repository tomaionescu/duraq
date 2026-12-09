"""The bug zoo: plant a known bug in a copy of the source and check that its named test fails.

Each entry is (id, bug, file, old_text, new_text, test, reason). old_text must occur exactly once.
A bug counts as caught only if the test fails and its output contains reason.
Run `python tests/zoo.py` from the project root to print the table.
"""

import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
CE = "tests/test_crash_wal.py::test_ce_standard_workload"

ENTRIES = [
    ("Z1", "commit returns without calling sync", "duraq/wal.py",
     "            self.disk.sync(self.segment)\n", "", CE, "I1:"),
    ("Z2", "the batch CRC is not checked on recovery", "duraq/wal.py",
     "    if zlib.crc32(data[off + 8:end]) != crc:\n        return None\n", "", CE, "I2:"),
    ("Z3", "a torn tail is not truncated before new appends", "duraq/recovery.py",
     "        disk.truncate(segments[-1], end)\n", "        pass\n", CE,
     "invalid batch followed by a valid batch"),
    ("Z4", "recovery truncates at any bad batch (no later-batch check)", "duraq/recovery.py",
     "(later or i < len(segments) - 1)", "(i < len(segments) - 1)", "tests/test_flip.py::test_flip_every_bit",
     "want ('Corruption'"),
    ("Z5", "no sync_dir after creating the segment", "duraq/recovery.py",
     "        disk.sync_dir()\n", "", CE, "I1:"),
    ("Z6", "a sync error is caught and the sync retried", "duraq/wal.py",
     "            self.disk.sync(self.segment)\n",
     "            try:\n"
     "                self.disk.sync(self.segment)\n"
     "            except OSError:\n"
     "                self.disk.sync(self.segment)\n",
     "tests/test_fault.py::test_fault_every_sync", "failed but the workload went on"),
]
SIM = "tests/test_sim.py::test_sim_seeds"
ENTRIES += [
    ("Z7", "ack and nack ignore the attempt number", "duraq/engine.py",
     "        if job.state != LEASED or job.attempts != attempt:\n", "        if job.state != LEASED:\n", SIM, "H5:"),
    ("Z8", "a reply is released one batch early (gate off by one)", "duraq/engine.py",
     "        return (status, value), self.wal.last_lsn\n", "        return (status, value), self.wal.last_lsn - 1\n",
     "tests/test_crash_queue.py::test_ce_queue_workload", "G1/G2:"),
    ("Z9", "the lease reply is not gated on the sync", "duraq/engine.py",
     '        return self._reply("OK", taken)\n', '        return ("OK", taken), 0\n',
     "tests/test_crash_queue.py::test_ce_queue_workload", "G1/G2:"),
    ("Z10", "the dead-letter threshold is off by one", "duraq/engine.py",
     "        if job.attempts >= self.cfg.max_attempts:\n", "        if job.attempts > self.cfg.max_attempts:\n",
     SIM, "H6:"),
    ("Z11", "backoff ignored (ready_at = now)", "duraq/engine.py",
     "        ready_at = now + self.backoff(job.attempts)\n", "        ready_at = now\n", SIM, "H8:"),
    ("Z12", "an expired lease is released in memory without a RETRY record", "duraq/engine.py",
     "                self._end(job, now, TIMEOUT)\n",
     "                job.state, job.time_ms = READY, now\n"
     "                heapq.heappush(self.ready, (now, job.id))\n",
     "tests/test_engine.py::TestEngineMachine", "replay bytes differ"),
    ("Z13", "expiry fires before the deadline", "duraq/engine.py",
     "        while self.leases and self.leases[0][0] <= now:\n",
     "        while self.leases and self.leases[0][0] <= now + 1000:\n", SIM, "H9:"),
]
CC = "tests/test_crash_compact.py::test_ce_compaction_workload"
ENTRIES += [
    ("Z14", "snapshot renamed before it is synced", "duraq/recovery.py",
     "    disk.sync(tmp)\n    disk.rename(tmp, name)\n", "    disk.rename(tmp, name)\n    disk.sync(name)\n", CC,
     "bad snapshot header"),
    ("Z15", "segments unlinked before the snapshot rename is durable", "duraq/recovery.py",
     "    disk.rename(tmp, name)\n    disk.sync_dir()\n", "    disk.rename(tmp, name)\n", CC,
     "gap: no snapshot or segment holds LSN"),
    ("Z16", "idempotency keys missing from the snapshot", "duraq/state.py",
     "        self.keys = {key: job_id for job_id, key in ids}\n", "", SIM, "H7:"),
    ("Z17", "replay applies the record at the snapshot LSN again", "duraq/recovery.py",
     "            if lsn > snap_lsn:\n", "            if lsn >= snap_lsn:\n", CC, "is not LEASED"),
    ("Z18", "no sync_dir after a roll", "duraq/wal.py",
     "        self.disk.sync(name)\n        self.disk.sync_dir()\n", "        self.disk.sync(name)\n", CC,
     "gap: the segment starts at LSN"),
    ("Z19", "admission is checked after apply", "duraq/engine.py",
     "        if (len(self.state.jobs) >= self.cfg.max_jobs\n"
     "                or self.state.bytes + len(payload) + len(key) > self.cfg.max_bytes):\n"
     "            return self._reply(\"BUSY\")\n"
     "        job_id = self._write(R_ENQUEUE, ENQUEUE.pack(now, len(key)) + key + payload)\n",
     "        job_id = self._write(R_ENQUEUE, ENQUEUE.pack(now, len(key)) + key + payload)\n"
     "        if len(self.state.jobs) > self.cfg.max_jobs or self.state.bytes > self.cfg.max_bytes:\n"
     "            return self._reply(\"BUSY\")\n",
     "tests/test_engine.py::test_bad_request_and_busy_write_nothing", "assert ('BUSY', None) == ('OK', 1)"),
]
SIM2 = "tests/test_sim2.py::test_sim2_seeds"
ENTRIES += [
    ("Z20", "the leader replies before the follower's ack", "duraq/server.py",
     "                if self.engine.state.paired and conn.held[0][0] > self.acked:  # G14: on the follower's disk too\n"
     "                    break\n", "", SIM2, "G14:"),
    ("Z21", "the follower acks before its own sync", "duraq/replica.py",
     "        engine.wal.write(", "        self.send(protocol.frame({\"op\": \"acked\", \"lsn\": lsn + sum(map(len, (r for _, r in raw)))}))\n"
     "        engine.wal.write(", SIM2, "G14:"),
    ("Z22", "an older-epoch leader keeps streaming to a follower with a higher epoch", "duraq/replica.py",
     "        raise Stale(", "        print(", "tests/test_replica.py::test_a_promoted_node_refuses_to_follow_an_older_leader",
     "G14:"),
]
SERVER = "tests/test_server.py::"
ENTRIES += [
    ("Z23", "the server drops the idempotency key", "duraq/protocol.py",
     "        return op, (payload, key.encode())\n", "        return op, (payload, b\"\")\n", SIM, "H7:"),
    ("Z24", "a bad frame does not close the connection", "duraq/server.py",
     "            conn.closing = True\n            conn.inbuf.clear()\n", "            conn.inbuf.clear()\n",
     SERVER + "test_a_bad_frame_gets_bad_request_and_closes",
     "assert (False)"),
    ("Z25", "a frame's length is not bounded before its bytes are buffered", "duraq/protocol.py",
     "    if not 2 + head_len <= total <= 2 + head_len + max_payload:\n", "    if not 2 + head_len <= total:\n",
     "tests/test_protocol.py::test_hostile_lengths_are_refused_from_the_prefix_alone", "DID NOT RAISE"),
    ("Z26", "the client keeps its connection after a timeout", "duraq/client.py",
     "            self.close()\n            raise Unknown", "            raise Unknown",
     SERVER + "test_timeout_gives_unknown_then_a_retry_with_the_same_key_finds_the_job", "c.sock"),
    ("Z27", "a client that stops reading is never dropped", "duraq/server.py",
     " or mono - socks[conn][1] > STALL_MS:", ":",
     SERVER + "test_a_client_that_stops_reading_stalls_no_one_and_is_dropped", "TimeoutError"),
    ("Z28", "one connection's pipeline runs before the next connection gets a turn", "duraq/server.py",
     "                if len(conn.out) + conn.held_bytes <= OUT_HIGH and self._run_one(conn, now):\n",
     "                while len(conn.out) + conn.held_bytes <= OUT_HIGH and self._run_one(conn, now):\n",
     SERVER + "test_batch_limit_leaves_the_rest_in_the_buffer_and_serves_connections_in_turn", "Left contains 4 more items"),
    ("Z29", "the server does not clamp its clock", "duraq/server.py",
     "        now = self.last_now = max(wall_ms, self.last_now)\n", "        now = self.last_now = wall_ms\n",
     SERVER + "test_clock_is_clamped_and_lease_ms_is_relative", "assert ([] == [[1, 1, 500"),
    ("Z30", "a request without an id crashes the server", "duraq/server.py",
     'protocol.reply(header.get("id"), ', 'protocol.reply(header["id"], ',
     SERVER + "test_bad_arguments_get_bad_request_and_the_connection_stays", "KeyError"),
    ("Z31", "one accept per event, so a full listen queue resets connections", "duraq/server.py",
     "        sel.register(sock, selectors.EVENT_READ, conn)\n",
     "        sel.register(sock, selectors.EVENT_READ, conn)\n        return\n",
     SERVER + "test_one_accept_event_takes_every_waiting_connection", "assert 1 == 3"),
    ("Z32", "an op that is a JSON list or object crashes the server", "duraq/protocol.py",
     "    if type(op) is not str or op not in FIELDS:", "    if op not in FIELDS:",
     SERVER + "test_any_json_value_in_any_field_gets_a_reply", "TypeError"),
    ("Z33", "each iteration starts at the first connection, so a full batch starves the last ones", "duraq/server.py",
     "                    self.conns = self.conns[i:] + self.conns[:i]\n", "",
     SERVER + "test_a_full_batch_does_not_starve_the_connections_after_it", "assert False"),
    ("Z34", "a reply is sent before the sync of its records", "duraq/server.py",
     "            while conn.held and conn.held[0][0] <= wal.durable_lsn:\n", "            while conn.held:\n",
     SERVER + "test_a_reply_waits_for_the_sync_of_its_records", "assert (not bytearray"),
]
if sys.platform == "darwin":
    # Not catchable in simulation; only the spy test sees it, and only on macOS.
    ENTRIES.append(("Z0", "RealDisk.sync uses plain fsync", "duraq/disk.py",
                    "fcntl.fcntl(fd, fcntl.F_FULLFSYNC)", "os.fsync(fd)",
                    "tests/test_realdisk.py::test_sync_call", "'fsync'"))


def run_entry(entry) -> tuple[bool, str]:
    """Copy the source, plant the bug, run the named test. Returns (caught, pytest output)."""
    _, _, file, old, new, test, reason = entry
    with tempfile.TemporaryDirectory() as tmp:
        for part in ("duraq", "tests"):
            shutil.copytree(ROOT / part, pathlib.Path(tmp) / part,
                            ignore=shutil.ignore_patterns("__pycache__", ".hypothesis"))
        path = pathlib.Path(tmp) / file
        source = path.read_text()
        if source.count(old) != 1:
            raise ValueError(f"{entry[0]}: old_text occurs {source.count(old)} times in {file}")
        path.write_text(source.replace(old, new))
        result = subprocess.run([sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider",
                                 "--hypothesis-profile=zoo", test],
                                cwd=tmp, capture_output=True, text=True)
    # Exit code 1 means a test failed. 2 or more is a usage or collection error, not a catch.
    # The reason must appear too, so a typo or an unrelated error in the copy is not a catch.
    output = result.stdout + result.stderr
    return result.returncode == 1 and reason in output, output


def main() -> None:
    print("| # | Planted bug | Test | Caught | Case that failed | Seconds |")
    print("|---|---|---|---|---|---|")
    missed = 0
    for entry in ENTRIES:
        began = time.perf_counter()
        caught, output = run_entry(entry)
        seconds = time.perf_counter() - began
        missed += not caught
        case = re.search(r"case (\d+):", output)
        print(f"| {entry[0]} | {entry[1]} | `{entry[5].split('::')[1]}` | {'yes' if caught else 'NO'} "
              f"| {case.group(1) if case else '-'} | {seconds:.1f} |")
    sys.exit(missed and 1)  # a planted bug that no test caught


if __name__ == "__main__":
    main()
