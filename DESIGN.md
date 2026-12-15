# duraq: design

Status: milestones M1 to M6 are built ([CHANGELOG.md](CHANGELOG.md) lists what each added). There is no consensus and no automatic election: failover is a command the operator runs. CI runs on every push. It first ran on 2026-12-08, before M3, and passed. On the M3 commit e111fc1 (run 48151867185) the macOS jobs for Python 3.14 and 3.15 were cancelled and the other four passed; from the M4 commit 9543804 on, all six jobs (Ubuntu and macOS, Python 3.10, 3.14 and 3.15) passed on every commit, the last being f550f08 (run 48282859660). The queue-chaos workflow (section 12) first ran as run 48225927357 on the M5 commit 0172941, and last as run 48282859613 on the final code commit f550f08; the outputs of the last run are under `chaos/results/`. In neither run was any of the 21 runs bad (11.5 item 17). Reviews of M4, M5 and M6 found defects; they are fixed, each with a test (11.4 items 21 to 31, 11.5 items 18 to 21, 11.6 items 26 to 35), except a known limit of the catch-up read (11.6 item 36). Changes made after M6 are 11.6 items 37 to 48. Where the code differs from this text, sections 11.1 (M1) to 11.6 (M6) say what changed and why, and the headings of superseded parts point there. Measured numbers are the informal measurements in section 1.1 and the results in [docs/BENCHMARKS.md](docs/BENCHMARKS.md) and [docs/TESTING.md](docs/TESTING.md), each with its command. Every other number is a limit, a budget or a prediction, and is labelled as such.

## Summary

duraq is a single-node durable job queue written in Python with the standard library only. It owns its storage: an append-only write-ahead log with checksummed batches, group commit, torn-write detection and recovery. Queue state (jobs, leases, retries, dead letters, idempotency keys) is a deterministic state machine rebuilt by replaying that log. The main work of the project is the testing: a simulated disk with a written power-loss model, a test that crashes the system after every I/O step, a seeded simulation with a history checker, and a set of planted bugs that the tests must catch. Every guarantee in section 3 is tied to a named test in section 9. Durability claims hold under the simulated disk model. They are not verified against real power loss, because that cannot be produced on the development laptop.

```
 client / worker                         simulator (tests)
       |  TCP (M4)                             |  seeded events, simulated clock
       v                                       v
   server.py  ------------------------->  Engine  (policy: admission, which job
   (one thread, selectors loop)             |      to lease, backoff, dead-letter)
                                            |
                      append(record)        |        apply(record)
                 +--------------------------+--------------------------+
                 v                                                     v
               Wal  (batches, group commit)                     State  (no clock,
                 |                                                      no config,
                 v                                                      no I/O)
          Disk interface
           /          \
     RealDisk        SimDisk (tests)
   (F_FULLFSYNC)   (crash model, crash points, fault injection)

   recovery.py:  files on Disk  ->  State + Wal      (also: snapshot, compaction)
```

One rule shapes the code: the core does no I/O and reads no clock. Disk is an interface. Time is an argument. There are no threads and no randomness in the core. The real server and the simulator drive the same `Engine`.

---

## 1. Context

### 1.1 Measured facts

Measured on the development laptop (MacBook, Apple silicon, macOS), informally, before this design. Benchmark B0 (section 10) republished the sync costs on 2026-12-08 with raw samples ([docs/BENCHMARKS.md](docs/BENCHMARKS.md#b0-what-a-sync-costs), `bench/results/b0-2026-12-08.json`, `python bench/sync_bench.py`): plain `fsync` p50 22 to 88 µs and `F_FULLFSYNC` p50 3.1 to 3.7 ms, depending on the write size (4 KiB to 1 MiB). The table below is the earlier measurement and is kept as it was.

| Fact | Value |
|---|---|
| `fsync()` median | about 47 microseconds |
| `fcntl(F_FULLFSYNC)` median | about 4.9 milliseconds |
| Durable syncs per second that follow from it | about 200 |
| Trivial Python event loop | about 2.6 to 3.6 million events per second |
| Less trivial event-loop model | about 1.6 million events per second |

Consequences:

- On macOS only `F_FULLFSYNC` asks the drive to flush. Plain `fsync` does not. So one durable sync per request caps the queue near 200 requests per second. Batching is forced.
- Killing a process does not lose page-cache data. A kill test cannot find a missing sync. Real power loss cannot be produced on this laptop. Missing-sync bugs are therefore tested in simulation only.
- Python garbage-collection pauses near 100 ms are reported during heap growth. B7 measured the server holding 100,000 jobs: no generation-2 pass ran in any 10 s window, and the longest pass was 9.5 ms ([docs/BENCHMARKS.md](docs/BENCHMARKS.md#b7-the-garbage-collector)).

### 1.2 Goals

1. A single-node durable job queue whose only storage is its own log and snapshot files.
2. Every guarantee is numbered and has a named test that can fail.
3. A test harness that is shown to fail: each planted bug must be caught, and the table of results is published, including bugs that are not caught.
4. Published numbers always name the sync call, the sample count and the percentiles.
5. Small enough to explain line by line. Budget: about 1,700 lines of source and about 800 lines of test harness, under 2,500 together (planned, checked by a script in CI). M6 raised the limit to under 3,400 (11.6 item 24) and the review after it to under 3,450 (11.6 item 47).

### 1.3 Non-goals

- Exactly-once delivery. Ordering of any kind.
- Several queues per data directory (run one process per queue), priorities, delayed enqueue, lease extension, long-poll.
- Consensus, leader election, automatic failover.
- Repairing corrupted data. It is only detected.
- Backlogs larger than memory.
- Authentication, TLS, Windows.
- Speed compared with systems written in C, Go or Rust.
- Any claim about real power loss.

---

## 2. Failure model

"Crash" below means any disk state that this model allows after a stop.

| Failure | Status | How |
|---|---|---|
| Process killed at any point, including during recovery and compaction | Handled. Tested in simulation and CE, also inside recovery, and with a real kill loop (M4), which kills during commits, rolls and compactions but never during recovery | Recovery, section 7.1. The kill loop tests recovery logic only |
| Power loss | Handled in design. **Simulated only** | SimDisk crash model below |
| `write` or `sync` returns an error | Fail-stop. The process exits and sends nothing. The sync is never retried. **Simulated only** | Section 7.2 step 5 |
| Bit flip in synced data | **Detected only**, simulated only | Checksums. The server refuses to start. One stated gap: damage with no intact batch after it is truncated (G4) |
| Disk full | Fail-stop like any write error. Restart recovers. No reserve is kept | Stated limit |
| Worker crash, worker paused longer than its lease, duplicate or late ack | Handled | Leases and attempt numbers |
| Client retry, lost reply | Handled | Idempotency key; stale attempt gets `STALE` |
| Wall clock jumps forward | Leases expire early. Extra deliveries, which at-least-once allows | Simulated |
| Wall clock jumps backward | The server uses `max(wall, last_now)` within one run, so server time stands still until the wall clock passes `last_now`. For that long no lease expires and no backoff ends. Times written during a forward jump (enqueue time, `ready_at`, deadline) delay those jobs by the jump, also after a restart. After a restart, leases may expire late | Simulated with jumps of up to 2 s |
| Network loss, delay, duplication, reordering, partition (M4 onward) | Handled by client retry with key. Simulated: requests and replies are lost, delayed and cut, requests of different connections are reordered, and duplicates come from clients that send again (the network itself never duplicates a frame, 11.4 item 13). A real partition is exercised only by the outside checker (M5) | |
| A drive that reports a flush it did not do; misdirected writes; old blocks reappearing; corruption that keeps a valid CRC-32; memory corruption; hostile clients; an operator who promotes both nodes; unsynced bytes that happen to form a batch with a valid CRC | **Out of scope** | Stated in [docs/TESTING.md](docs/TESTING.md#the-crash-model) |

### 2.1 The simulated disk model

This model is an assumption about the file system and the drive. It is chosen to be more hostile than the documented behaviour it is based on (section 14), except for a rename (below) and after a failed sync (last bullet).

- Bytes of a file that were covered by a returned `sync` survive intact.
- Each operation on a file since its last `sync` (an append or a truncate) is pending. After a crash:
  - any prefix of the pending operations may have been applied;
  - the next pending append may be partly present, cut at any byte;
  - the missing part of that append may be absent, or present as zeros, or present as garbage (the file length may be anything between the synced and the written length);
  - any 512-byte sector inside a pending append may be garbage while later bytes are present;
  - an earlier pending append may be garbage while a later one is present.
  - Garbage never contains a segment header or a batch whose CRC matches. A stale valid batch from an old file counts as an old block reappearing, which is out of scope. Recovery step 7 depends on this (7.1).
- Directory operations (create, unlink, rename) are durable only after `sync_dir`. After a crash, a prefix of the unsynced directory operations survives, in issue order. From M3, every subset of them is part of the model too, not only prefixes (11.3 item 14): CE over roll and compaction enumerates the subsets, and a random subset is sampled by seed. G6 depends on the subsets (11.3 item 24).
- A rename leaves the file under its old name or its new one, never both. Here the model may be gentler than a real file system: the rename(2) page on macOS promises only that an instance of the new name always exists, which does not rule out both names after a crash. In duraq that state is a snapshot under its `.tmp` name and its final name, and recovery step 1 deletes the `.tmp`. `test_a_snapshot_under_both_names` builds that state by hand; the model does not produce it.
- Syncing a file does not make its directory entry durable.
- A `sync` that returns an error discards that file's pending operations. This models a kernel that drops dirty pages after a failed flush. It is not what Linux ext4 does: there the failed pages stay readable and are marked clean, so a second write and sync of the same batch would succeed and write it twice. The model cannot show that case. `Wal` covers it instead: after a failed `append` or `sync` it refuses every later `commit` (11.1).

---

## 3. Guarantees

Preconditions for all of them: sync mode `full` (the default), a disk that behaves within section 2, one server process per data directory. `python -m duraq serve` enforces the last one with a lock (11.4 item 21).

| # | Guarantee |
|---|---|
| G1 | **Durable enqueue.** If `enqueue` returned `OK(job_id)`, then after any number of crashes and recoveries the job is in exactly one of: ready, leased, dead, completed (acked, or dropped from the dead list by an operator). |
| G2 | **Durable ack.** After `ack` returned `OK`, the job is never leased again. |
| G3 | **Prefix recovery.** The recovered log is a prefix of the log as written, cut at a batch boundary. It contains every batch whose sync returned. No record is altered or invented. Recovering twice gives the same result as recovering once. |
| G4 | **Corruption is reported, not hidden.** An invalid batch that is followed by any valid batch, a damaged header in a segment that holds data, or a damaged snapshot makes the server refuse to start, with file and offset. Stated limit: damage with no intact batch after it cannot be told from a torn write and is truncated without a report. This covers damage inside the last batch, and damage that starts earlier and reaches the last batch: every batch from the first damaged one is lost. FLIP checks single bit flips only. |
| G5 | **Deterministic replay.** State is `fold(apply, records)`. Replaying the log gives the same canonical bytes as the live state. Snapshot plus the records after it gives the same bytes as a full replay. Replay does not depend on the clock or on configuration. |
| G6 | **Crash-safe maintenance.** A crash at any I/O step of recovery, segment roll or compaction, followed by recovery, keeps G1 to G5. |
| G7 | **One lease at a time (server view).** A job is leased again only after its previous lease ended: by a nack, or by expiry processed at or after the deadline on the server clock. Not guaranteed: that two workers never run the same job at once. A paused worker can outlive its lease. |
| G8 | **Fencing.** Attempt numbers of a job are strictly increasing and never reused, including across crashes. An `ack` or `nack` whose attempt is not the current lease's attempt returns `STALE` and changes nothing. |
| G9 | **At-least-once.** A job under G1 is never dropped silently. If the server stays up and workers keep leasing, it is eventually acked or dead. |
| G10 | **Bounded attempts and backoff.** A job is leased at most `max_attempts` times. Then it is dead: kept, listable, never leased. Lease k+1 is not granted before (end of lease k) + `min(base * 2^(k-1), cap)`. The bound is for a fixed `max_attempts`. After it is lowered across a restart, a job that already has that many attempts gets one more lease, then it is dead. |
| G11 | **Idempotent enqueue.** Acknowledged enqueues with the same key return the same `job_id` and create one job, while the job is live or among the last 65,536 completed keyed jobs. Holds across crashes and compaction. |
| G12 | **Admission.** Over a limit, `enqueue` returns `BUSY` and changes nothing. The limits of section 7.7 hold after every command. `ack`, `nack` and expiry are never refused for capacity. After a limit is lowered across a restart below the live count, the count stays above it: `enqueue` returns `BUSY` and `lease` returns no jobs until the count falls below the limit. |
| G13 | **Simulation determinism.** The same seed gives a byte-identical history, also under a different `PYTHONHASHSEED`. |
| G14 | **Replicated durability (M6).** A reply implies the record is durable on the leader and on the follower. After a manual promote of the follower, the new leader holds every acknowledged record, if the operator keeps the rule of section 13: promote only a follower without `UNSYNCED` whose epoch is the one the last promote printed (11.6 item 28). |

Explicit non-guarantees: no ordering; a lost `lease` reply uses up one attempt; `enqueue` without a key can create a second job on retry.

---

## 4. Architecture

### 4.1 Rules

- **Decide, then apply.** `Engine` holds all policy: admission, which job to lease, backoff, the dead-letter threshold. It writes records that describe outcomes. `State.apply` has no policy, no clock and no configuration. Replay calls only `apply`.
- **Apply early, reply late.** A command is applied to memory at once and its records are buffered. Its reply is held until `wal.durable_lsn >= gate_lsn`, where `gate_lsn` is `wal.last_lsn` at the moment the reply was computed. This covers every reply, including `lease`, `STALE`, `BUSY` and `stats`. No client ever sees state that is not durable.
- **One thread.** The server loop reads requests, runs them, commits one batch with one sync, and sends replies. Requests that arrive during the sync wait in socket buffers and form the next batch.
- **Fail-stop.** Any `OSError` from the disk ends the process. Nothing is replied and nothing is retried.
- **Determinism.** `state.py`, `engine.py`, `wal.py` and `recovery.py` import none of `time`, `random`, `os`, `socket`, `threading`. They never iterate a `set` and never use `id()` or `hash()`. A test checks the imports.

### 4.2 Layout and line budget (planned; actual counts: `python3 tools/line_budget.py`, 11.6 item 24)

```
duraq/
  disk.py        Disk interface, RealDisk                         90   M1
  wal.py         batch format, scan_segment, Wal                 220   M1
  recovery.py    recover (M1), snapshot and compact (M3)         230   M1, M3
  state.py       Job, State.apply, canonical encode/decode       200   M2
  engine.py      Engine: policy, heaps, admission, commit        220   M2
  protocol.py    wire frames                                      60   M4
  server.py      selectors loop                                  200   M4
  client.py      blocking client                                 130   M4
  replica.py     follower stream, epochs, promote                250   M6
  __main__.py    serve, inspect, promote                          80   M3-M6
tests/
  simdisk.py     simulated disk and crash model                  200   M1
  crashenum.py   crash-point enumeration                         100   M1
  zoo.py         planted-bug runner and table                     80   M1
  sim.py         seeded scheduler, clock, actors                 220   M2
  checker.py     history checker                                 220   M2
  test_*.py      (not counted)
bench/
  sync_bench.py, wal_bench.py, ...   results/ holds raw JSON
```

### 4.3 Interfaces (planned; as built)

```python
# disk.py: a flat directory. The only module that touches the OS.
class Disk(Protocol):
    def names(self) -> list[str]: ...
    def read(self, name: str) -> bytes: ...               # whole file
    def create(self, name: str) -> None: ...              # empty file; error if it exists
    def append(self, name: str, data: bytes) -> None: ... # loops on short writes
    def sync(self, name: str) -> None: ...                # F_FULLFSYNC on macOS, os.fsync elsewhere
    def truncate(self, name: str, size: int) -> None: ...
    def unlink(self, name: str) -> None: ...
    def sync_dir(self) -> None: ...
    def rename(self, old: str, new: str) -> None: ...     # added in M3

class RealDisk:                                           # implements Disk
    def __init__(self, root: str, sync: str = "full") -> None: ...
        # "full" | "fsync" | "none". The last two exist for benchmarks only.
    def close(self) -> None: ...                          # added in M1: closes the descriptors it keeps (11.1)

# wal.py
class Corruption(Exception): ...                          # carries file name and offset
def seg_name(base_lsn: int) -> str: ...
def encode_header(base_lsn: int) -> bytes: ...
def decode_header(data: bytes) -> int | None: ...         # base_lsn, or None if invalid
def encode_batch(first_lsn: int, records: list[tuple[int, bytes]]) -> bytes: ...
def decode_batch(data: bytes, off: int, expect_lsn: int
                 ) -> tuple[list[tuple[int, bytes]], int] | None: ...
    # (records, next offset), or None if the bytes at off are not a valid batch
def scan_segment(data: bytes, base_lsn: int
                 ) -> tuple[list[tuple[int, int, bytes]], int, bool]: ...
    # ((lsn, rtype, payload) in order, offset of first invalid byte,
    #  True if a valid batch exists after that offset)

class Wal:
    last_lsn: int        # highest LSN handed out
    durable_lsn: int     # highest LSN whose sync returned
    pending_bytes: int
    def __init__(self, disk: Disk, segment: str, next_lsn: int) -> None: ...
    def append(self, rtype: int, payload: bytes) -> int: ...   # buffers only; returns the LSN
    def commit(self) -> int: ...   # one batch, one disk.append, one disk.sync; returns durable_lsn

# recovery.py
def recover(disk: Disk, apply: Callable[[int, int, bytes], None]) -> Wal: ...
    # M1 and M2. Calls apply(lsn, rtype, payload) for each recovered record.
    # From M3 it loads the snapshot first and returns (State, Wal).
def compact(disk: Disk, state: "State", wal: Wal) -> None: ...   # M3

# state.py
@dataclass(slots=True)
class Job:
    id: int; payload: bytes; key: bytes; state: int; attempts: int; time_ms: int
    # time_ms is ready_at for READY and the deadline for LEASED

class State:
    jobs: dict[int, Job]
    keys: dict[bytes, int]                 # live and recently completed keys -> job_id
    done: deque[tuple[int, bytes]]         # completed (job_id, key), FIFO, at most 65,536
    def apply(self, lsn: int, rtype: int, payload: bytes) -> None: ...
        # raises Corruption if a record contradicts the state
    def encode(self, last_lsn: int) -> bytes: ...          # canonical snapshot bytes
    @staticmethod
    def decode(data: bytes) -> tuple["State", int]: ...

# engine.py: every method returns (reply, gate_lsn)
class Engine:
    def __init__(self, state: State, wal: Wal, cfg: Config) -> None: ...  # rebuilds the heaps
    def enqueue(self, payload: bytes, key: bytes, now: int) -> tuple[Reply, int]: ...
    def lease(self, n: int, lease_ms: int, now: int) -> tuple[Reply, int]: ...
        # Reply holds a list of (job_id, attempt, deadline_ms, payload)
    def ack(self, job_id: int, attempt: int) -> tuple[Reply, int]: ...
    def nack(self, job_id: int, attempt: int, now: int) -> tuple[Reply, int]: ...
    def dead_list(self) -> tuple[Reply, int]: ...
    def dead_drop(self, job_id: int) -> tuple[Reply, int]: ...
    def stats(self) -> tuple[Reply, int]: ...
    def tick(self, now: int) -> int | None: ...   # expire leases; returns the next deadline
    def commit(self) -> int: ...                  # wal.commit, then roll or compact if due (M3)
```

Statuses: `OK`, `DUP`, `BUSY`, `STALE`, `GONE`, `BAD_REQUEST`, and `NOT_LEADER` from M6.

Identifiers: `job_id` is the LSN of the job's ENQUEUE record. The fencing token is the job's attempt number.

---

## 5. Data formats

All integers are little-endian and packed with `struct`. The checksum is `zlib.crc32`. Times are milliseconds since the Unix epoch, `u64`. LSNs start at 1 and are never reused.

### 5.1 Files

| Name | Meaning |
|---|---|
| `seg-<base_lsn, 20 digits>.log` | Log segment. The highest `base_lsn` is the active one. Others are sealed and never change. |
| `snap-<last_lsn, 20 digits>.snap` | Snapshot of the state after every record up to `last_lsn` (M3). |
| `*.tmp` | Snapshot in progress. Removed at recovery. |

### 5.2 Segment header: 24 bytes, `<8sHHQI`

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic `DURAQSEG` |
| 8 | 2 | version = 1 |
| 10 | 2 | reserved = 0 |
| 12 | 8 | `base_lsn`: LSN of the first record in this file |
| 20 | 4 | `header_crc` = crc32(bytes 0..20) |

### 5.3 Batch: the unit of write, sync and recovery

Header, 24 bytes, `<4sIIIQ`:

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | magic `DQB1` |
| 4 | 4 | `crc` = crc32(bytes 8..24 of the header + body) |
| 8 | 4 | `body_len` (1 to 4 MiB) |
| 12 | 4 | `count` (at least 1) |
| 16 | 8 | `first_lsn` |

Body: `count` records, each `rtype u8 | len u32 | payload[len]`. Record i has LSN `first_lsn + i`.

A batch is valid if and only if all of these hold:

1. the magic matches;
2. `1 <= body_len <= 4 MiB`, and header plus body fit inside the file;
3. `crc` matches;
4. `count >= 1`, and the records parse to exactly `count` records and exactly `body_len` bytes, each with `rtype != 0`;
5. `first_lsn` equals the expected next LSN.

A batch never spans two segments. The engine stops adding commands to a batch once `pending_bytes` reaches `max_batch_bytes` (1 MiB). One record is at most 64 KiB plus a small header, so a body stays under 4 MiB. `Wal.append` asserts it.

### 5.4 Record types

| Type | Name | Payload | `apply` |
|---|---|---|---|
| 1 | ENQUEUE | `now_ms u64, key_len u8, key, payload (rest)` | Create job with `id = lsn`, READY, `time_ms = now_ms`, `attempts = 0`. If the key is not empty, `keys[key] = lsn`. |
| 2 | LEASE | `job_id u64, attempt u32, deadline_ms u64` | Require READY and `attempt == attempts + 1`. Set LEASED, `attempts = attempt`, `time_ms = deadline_ms`. |
| 3 | ACK | `job_id u64` | Require LEASED. Remove the job. If it has a key, push `(job_id, key)` on `done`; if `done` is longer than 65,536, pop the oldest and delete its key if it still maps to that job. |
| 4 | RETRY | `job_id u64, ready_at_ms u64, reason u8` (0 nack, 1 timeout) | Require LEASED. Set READY, `time_ms = ready_at_ms`. |
| 5 | DEAD | `job_id u64, reason u8` | Require LEASED. Set DEAD. |
| 6 | DROP | `job_id u64` | Require DEAD. Remove the job; key handled as in ACK. |
| 7 | EPOCH (M6) | `epoch u32, paired u8` (11.6 item 15) | Require `epoch >= state.epoch` and paired 0 or 1. Set `state.epoch` and `state.paired`; if the epoch rose, `state.epoch_lsn = lsn`. |

A record whose requirement fails during replay raises `Corruption`: the log contradicts itself.

### 5.5 Snapshot (M3)

Header, 48 bytes, `<8sHHIQIIIQI`:

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic `DURAQSNP` |
| 8 | 2 | version = 1 |
| 10 | 2 | reserved = 0; since M6 `paired`, 0 or 1 |
| 12 | 4 | `body_crc` = crc32(body) |
| 16 | 8 | `last_lsn` |
| 24 | 4 | `epoch` (0 until M6; the state's epoch since) |
| 28 | 4 | `job_count` |
| 32 | 4 | `done_count` |
| 36 | 8 | `body_len` |
| 44 | 4 | `header_crc` = crc32(bytes 0..44) |

Body: `job_count` job entries sorted by `job_id`, then `done_count` done entries in FIFO order.

- Job entry: `job_id u64 | state u8 (0 ready, 1 leased, 2 dead) | attempts u32 | time_ms u64 | key_len u8 | payload_len u32 | key | payload`. 26 fixed bytes.
- Done entry: `job_id u64 | key_len u8 | key`.

The encoding is canonical: equal states give equal bytes. Tests compare states by comparing these bytes. The engine's heaps are not stored. They are rebuilt from the job table. No pickle is used: it is not canonical and not safe to load.

### 5.6 Wire frame (M4)

`u32 total_len | u16 header_len | header (UTF-8 JSON) | payload bytes`.

- Request header: `{"id": 7, "op": "enqueue", "key": "order-17"}`.
- Reply header: `{"id": 7, "status": "OK", "job_id": 4821}`.
- Ops: `enqueue`, `lease`, `ack`, `nack`, `dead_list`, `dead_drop`, `stats`.
- A `lease` reply lists `job_id`, `attempt`, `lease_ms` and `payload_len` per job in the header and concatenates the payloads. Lease time is relative because client clocks differ.
- Replies on one connection come back in request order. Requests may be pipelined. That is how one client gets batching.
- A frame larger than 64 KiB payload plus 64 KiB header gets `BAD_REQUEST` and the connection is closed.

---

## 6. Client-visible semantics

| Operation | Success | Other replies |
|---|---|---|
| `enqueue(payload, key?)` | `OK(job_id)`; `DUP(job_id)` if the key is known | `BUSY`, `BAD_REQUEST` |
| `lease(n, lease_ms)` | list of `(job_id, attempt, deadline_ms, payload)`, possibly empty (11.2 and the client) | |
| `ack(job_id, attempt)` | `OK` | `STALE` (the job exists, wrong attempt or not leased), `GONE` (no such job) |
| `nack(job_id, attempt)` | `OK(retry)` or `OK(dead)` | `STALE`, `GONE` |
| `dead_list()` | dead jobs with payloads | |
| `dead_drop(job_id)` | `OK` | `STALE`, `GONE` |

Retrying after a timeout or a lost connection:

| Operation with unknown outcome | Safe to retry | What the retry returns |
|---|---|---|
| `enqueue` with key | Yes | `DUP` with the same `job_id` |
| `enqueue` without key | No. It may create a second job | The client library generates a key by default |
| `ack` | Yes | `GONE`: the job is finished (acked, or dead and dropped). `STALE`: the lease ended before the ack ran; the job runs again or is dead |
| `nack` | Yes | `STALE` or `GONE`: the lease is over, by this nack or by expiry; which one is not known |
| `lease` | Nothing to retry | The jobs come back after `lease_ms`. One attempt is used up |

A lease starts when its LEASE record is written, before the reply is sent: the reply waits for the commit (D3), and on a paired leader also for the follower's ack (11.6 item 9). So a worker has `lease_ms` minus the time its reply took, which is the queueing before the request ran plus one commit, and a compaction pause at worst (B5). `lease_ms` must be well above that, or the lease can end before the worker sees it. The `lease_ms` in the reply is the requested value; it does not show this delay.

To protect an external system, a worker passes `(job_id, attempt)` with its write. The external system rejects an attempt lower than the highest it has seen for that job. G8 makes this correct.

---

## 7. Algorithms

### 7.1 Recovery

Steps 2, 3 and 4 are no-ops before M3 (no snapshot, one segment).

1. Sync the directory (since the M6 review, 11.6 item 33). List names. Unlink every `*.tmp`.
2. Take the snapshot with the highest `last_lsn`. Verify both CRCs. If it fails, raise `Corruption`: a snapshot gets its final name only after its sync, so under the model it cannot be torn. Unlink lower snapshots. Call its LSN S (0 if there is none).
3. Sort segments by `base_lsn`. Unlink every segment whose successor has `base_lsn <= S + 1` (this finishes an interrupted compaction).
4. If a segment remains and the first one has `base_lsn > S + 1`, raise `Corruption` (gap).
5. Check each segment header. For the last segment only: a bad header with file size at most 24 bytes is a torn creation; unlink it and treat the previous segment as last. A bad header anywhere else, or on a file longer than 24 bytes, raises `Corruption`.
6. Scan each segment with `scan_segment`. Apply records with LSN greater than S. Between segments, require `next.base_lsn == last LSN so far + 1`.
7. At the first invalid batch, at offset X:
   - in a segment that is not the last: raise `Corruption(file, X)`;
   - in the last segment, if a valid batch with `first_lsn >=` the expected LSN exists after X (search for `DQB1` with `bytes.find`, then validate): raise `Corruption(file, X)`. Do not truncate;
   - otherwise it is a torn tail: truncate the segment to X; step 10 syncs it.
8. If the log ends below S, raise `Corruption`.
9. If no segment remains, create one with `base_lsn = next_lsn`: `create`, append the header, `sync`, `sync_dir`.
10. Sync the last segment, whether or not step 7 truncated it (since the M6 review, 11.6 item 33). Return a `Wal` at the validated end with `durable_lsn = last_lsn`.

Why steps 1 and 10 sync. A killed process keeps the page cache: a batch it appended but never synced, or a name it created but never synced with `sync_dir`, is read by the next recovery as if it were durable, and a reply can then depend on it (a `DUP`, or a follower's copy). A power loss before the next sync would remove it. The two syncs make what recovery read durable before anything rests on it. They cost two syncs per start.

Why step 7 is sound. A batch is written with one `append` and then synced. Batch N+1 is written only after the sync for batch N returned. A new segment is created only after the last batch of the old one was synced. So under the model only the last batch of the log can be torn, and a valid batch after an invalid one proves the invalid one was once durable. That is corruption. This rests on the model's rule that garbage never forms a batch with a valid CRC (2.1). If it did, recovery could accept an invented record or refuse a legal state.

Known limits of step 7:

- Damage with no intact batch after it is truncated (the G4 limit). That includes damage that starts before the last batch and reaches it.
- If a torn last batch carries a payload that contains a complete valid batch with `first_lsn` at or above the expected LSN, recovery refuses to start. This is a refusal, not data loss. Any payload that contains a copy of a batch with a high enough LSN is enough, for example a job that carries a copy of another queue's log. Crash enumeration produces it when such a payload is in the workload.
- The search costs one CRC per `DQB1` candidate whose claimed body fits in the file. A crafted torn tail of fake batch headers, each claiming a body that runs to the end of the file, makes it quadratic in the tail's size. Measured with the command below (Python 3.15.2, this laptop): 256 KiB 0.06 s, 1 MiB 0.82 s, 2 MiB 3.2 s, 4095 KiB 12.58 s. A CRC over the batch header fields alone would let recovery trust `body_len` and skip the bytes of a torn batch. That removes this cost and the refusal above, but changes the format of 5.3. Not done in M1.

```
uv run --no-project python -c "
import struct, time
from duraq.wal import encode_header, scan_segment
k = 1024 * 1024 // 24  # 1 MiB of fake batch headers
tail = b''.join(b'DQB1' + struct.pack('<IIIQ', 0, 24 * (k - i - 1), 1, 1) for i in range(k))
t = time.perf_counter(); scan_segment(encode_header(1) + tail, 1); print(time.perf_counter() - t)"
```

### 7.2 Group commit (one loop iteration)

1. Wait for requests with a timeout equal to the time until the earliest lease deadline (`engine.tick` returns it).
2. Read ready sockets. Take complete requests in arrival order until `max_batch_records` is reached or `wal.pending_bytes >= max_batch_bytes`. Leave the rest in the buffers.
3. `now = max(wall_clock_ms, last_now)`. Call `engine.tick(now)`.
4. For each request call the engine method. It decides, appends records with `wal.append`, applies them to `State`, and returns `(reply, gate_lsn)`. Hold the reply.
5. `engine.commit()`: if anything is pending, encode one batch, one `disk.append`, one `disk.sync`. On any `OSError`: log it and `os._exit(70)`. Send nothing. Never retry the sync.
6. Send every held reply with `gate_lsn <= durable_lsn`, in request order per connection.
7. From M3: roll the segment if it is full (7.4), then compact if due (7.5).

There is no commit timer. Whatever arrives during one sync forms the next batch, so batch size follows load.

In tests there is no loop. A test calls engine methods, then `commit`, and treats a reply as sent only after `commit` returned. The crash enumerator can stop between the `append` and the `sync` because they are separate disk operations.

### 7.3 Lease, expiry, ack

The engine keeps two heaps: `ready` of `(ready_at, job_id)` and `leases` of `(deadline, job_id, attempt)`. Both use lazy deletion: an entry is ignored unless it matches the job's current state. A heap is rebuilt when it is longer than twice the live count plus 1,024.

`tick(now)`:
1. While the top of `leases` has `deadline <= now`: pop it. Skip it if the job is gone, not LEASED, or on another attempt.
2. If `job.attempts >= max_attempts`: write DEAD(reason = timeout).
3. Otherwise write RETRY(`ready_at = now + backoff(attempts)`, reason = timeout).
4. Return the next deadline, or `None`.

`backoff(k) = min(base * 2^(k-1), cap)`. Defaults: 1 s and 5 min. No jitter.

`lease(n, lease_ms, now)` (`lease_ms` below 1 gets `BAD_REQUEST`):
1. While fewer than n are taken, `leased < max_leased`, and the top of `ready` has `ready_at <= now`: pop; skip if stale; write LEASE(`job_id, attempts + 1, now + lease_ms`).
2. The reply is gated like every other reply. The LEASE record is durable before the worker sees the job.

`ack(job_id, attempt)`: if the job is LEASED on that attempt, write ACK. Otherwise `STALE` or `GONE`. `ack` does not look at the clock: a lease ends when its RETRY or DEAD record is written, not when the deadline passes. A late ack that arrives before the expiry is processed succeeds.

`nack(job_id, attempt, now)`: the same test, then step 2 or 3 of `tick` with reason = nack.

`enqueue(payload, key, now)`: if the key is in `keys`, reply `DUP` with that `job_id`. Otherwise check admission (7.7); `BUSY` on failure; otherwise write ENQUEUE.

`dead_drop(job_id)`: if the job is DEAD, write DROP.

### 7.4 Segment roll (M3)

Runs after a commit, when the active segment is at least `segment_bytes` (16 MiB). Everything in it is already synced.

1. `disk.create(seg_name(last_lsn + 1))`.
2. Append the header. `disk.sync` the new file. `disk.sync_dir()`.
3. Switch appends to the new file. The old one is sealed.

A crash after step 1 or during step 2 leaves a missing, empty or torn-header last segment. Recovery steps 5 and 9 handle each case.

### 7.5 Snapshot and compaction (M3)

Runs right after a roll, when the bytes logged since the last snapshot are at least `max(segment_bytes, 2 * last_snapshot_bytes)`. At that moment the active segment is empty and `L = durable_lsn = last_lsn`, so the state in memory is exactly the fold of records up to L.

1. `disk.create("snap-L.tmp")`. Append `state.encode(L)` in 1 MiB chunks. `disk.sync` it.
2. `disk.rename` to `snap-L.snap`. `disk.sync_dir()`.
3. Unlink the old snapshot and every segment below the active one. `disk.sync_dir()`.

Invariant at every step: the directory holds one valid snapshot S and segments that cover every LSN after S. The loop is blocked while this runs. The pause is measured (B5).

### 7.6 Clock

The server reads the wall clock once per loop iteration and clamps it: `now = max(wall, last_now)`. `last_now` is not persisted. After a backward jump, server time stands still until the wall clock passes `last_now`: for the length of the jump no lease expires and no backoff ends. Times written during a forward jump (enqueue time, `ready_at`, deadline) delay those jobs by the same amount, also after a restart. G9 still holds; the delay is not bounded by `lease_ms`. Only the engine sees `now`. Records carry the times they need (`ready_at`, `deadline`), so replay never reads a clock.

Replication uses a separate monotonic clock for heartbeats and silence on the link. The server supplies both clocks to `Server.iterate`. SIM2 supplies its simulated elapsed time. For callers that pass only wall time, the loop uses clamped server time for both.

### 7.7 Limits and admission

| Resource | Default limit | Effect at the limit |
|---|---|---|
| Live jobs (ready + leased + dead) | `max_jobs` = 100,000 | `enqueue` returns `BUSY` |
| Live payload + key bytes | `max_bytes` = 64 MiB | `enqueue` returns `BUSY` |
| Leased jobs | `max_leased` = 10,000 | `lease` returns fewer jobs |
| Payload | 64 KiB | `BAD_REQUEST` |
| Key | 64 bytes | `BAD_REQUEST` |
| Batch | `max_batch_bytes` = 1 MiB, `max_batch_records` = 4,096 | The loop stops reading; TCP pushes back |
| Idempotency window | 65,536 completed keyed jobs (format constant) | Oldest key is forgotten |

The admission check runs before any record is written. These are the built defaults. B6 measured about 390 bytes of Python overhead per job beyond its payload and key, and about 529 bytes per remembered key ([docs/BENCHMARKS.md](docs/BENCHMARKS.md#b6-memory-per-job-and-per-key)).

---

## 8. Decision records

Each record gives the decision, the rejected alternatives, the reason, and what would show the decision is wrong.

**D1. One thread. A batch is whatever arrived during the last sync.**
Rejected: a WAL thread plus an asyncio main thread; a commit timer.
Why: the request order is the test input, so the simulator can drive the same code with no locks to model. The 4.9 ms sync is already a batching window. A WAL thread would let the server read sockets during the sync, but it adds a lock and a hand-off that the simulation does not cover.
Wrong if: benchmark B3 shows batch size staying near 1 with 64 pipelined clients, or loop time outside the sync exceeds the sync time.

**D2. `F_FULLFSYNC` on every commit. No weaker default.**
Rejected: plain `fsync` (47 µs median here); periodic flush.
Why: on macOS plain `fsync` does not ask the drive to flush. A queue that replies before the drive has the data cannot state G1.
Wrong if: nothing in simulation can show it. One test spies on `RealDisk.sync` and asserts the call. Modes `fsync` and `none` exist in benchmarks only and every output line labels them "not power-safe" and "page cache only".

**D3. No reply leaves before everything it was computed from is durable. This includes `lease` replies and errors.**
Rejected: reply to `lease` before the sync and fence with a restart epoch; send error replies at once.
Why: one rule and one gate. An attempt number from a lost LEASE record would be handed out again after a crash. An error can depend on records that are not yet durable.
Wrong if: planted bug Z9 (lease reply not gated) passes the simulation. Then the rule buys nothing that a test can see. Cost to measure: every lease waits one sync. Since M4, Z9 does pass SIM, because the server commits before it releases any reply (11.4 item 16); CE over the queue workload, which releases replies after every disk operation, still catches it, so the rule stays visible to a test.

**D4. The batch is the framed unit, with one CRC over header fields and body.**
Rejected: a frame and CRC per record; a CRC chained to the previous record; separate header and body CRCs.
Why: the batch is already the unit of write, sync, reply and recovery, and one framed write per sync is what makes D5 sound. Per-record frames allow a valid record after a torn one inside the same unsynced write, which breaks D5. A chained CRC makes a later batch impossible to validate after a damaged one, which D5 needs. Separate header and body CRCs were rejected as not needed. That reason was wrong: a header CRC would let recovery skip a torn batch's bytes, which avoids the refusal and the quadratic search listed under 7.1 known limits (11.1).
Wrong if: the D5 falsifiers trip, or profiling shows batch encoding matters and a per-record format would be simpler to explain.

**D5. Torn tail or corruption is decided by one question: is there a valid batch after the invalid one?**
Rejected: always truncate at the first bad batch of the last segment; treat the last `max_batch_bytes` of the log as a tail window; a separate durable-offset file.
Why: always truncating drops acknowledged data after mid-log damage without a word. A fixed tail window does the same for the last megabyte. An offset file costs another sync per commit. This rule needs no extra I/O and follows from the commit order (7.1).
Wrong if: crash enumeration produces a legal crash state that recovery calls corruption, except when a payload in the torn batch contains a complete valid batch (7.1 known limits), or the bit-flip sweep finds a flip outside the last batch that starts cleanly.

**D6. CRC-32 from `zlib`.**
Rejected: CRC-32C (not in the standard library); SHA-256 or BLAKE2.
Why: standard library, runs in C. The checksum has to catch torn writes and bit flips, not an attacker.
Wrong if: the bit-flip sweep finds undetected damage, or the checksum is a large share of commit CPU in the B1 profile. In the second case there is nothing better in the standard library and the finding is published.

**D7. The log records outcomes, not requests. Expiry, retry and dead-lettering are records.**
Rejected: store a timestamp in every record and derive expiry during replay; log the raw command and re-run the policy.
Why: replay cannot change when the backoff formula, `max_attempts` or the clock changes. Derived expiry needs either a configuration record or a promise never to change settings, and it needs a proof that advancing time in different steps gives the same state. Here `apply` is a few lines per record type and the log is a complete history that a checker can read.
Cost: each expiry writes a record, so an idle queue with expiring leases still syncs.
Wrong if: RETRY and DEAD records are a large share of log bytes in a normal run (B4 reports bytes by record type).

**D8. Wall clock for deadlines, clamped to be monotonic within one run.**
Rejected: a monotonic "queue time" that stops while the server is down; logical ticks.
Why: deadlines in records must mean something after a restart, and no extra state is needed.
Wrong if: simulated clock jumps break any of G1 to G12. They may only cause extra deliveries or late expiry.

**D9. `job_id` is the LSN of the ENQUEUE record. The fencing token is the per-job attempt number.**
Rejected: token = LSN of the LEASE record; random identifiers; a separate job counter.
Why: both are unique, ordered and free. The attempt counter is already needed for G10, so the token adds no field. A random identifier needs randomness in the core. A counter is more state to snapshot.
Wrong if: any history shows an attempt number handed out twice for one job (checker rule H4).

**D10. A lease ends when its RETRY or DEAD record is written. A late ack wins if it arrives first.**
Rejected: reject any ack after the deadline.
Why: fewer needless redeliveries, and lease intervals are defined by records, which makes G7 a check on log order. The strict rule would need `ack` to read the clock.
Wrong if: checker rule H5 fails with paused workers.

**D11. The idempotency window is a count: the last 65,536 completed keyed jobs.**
Rejected: a time window after the ack; keeping keys forever.
Why: a time window needs a clock in `apply`. A count is deterministic and bounds memory.
Wrong if: measured memory per key makes the window too costly (B6), or a real workload needs a window measured in time.

**D12. All live jobs and payloads are in memory. The snapshot is a full dump.**
Rejected: payloads on disk with an in-memory index of (segment, offset).
Why: with an index, an old segment stays alive while one job in it is live, and compaction must copy live records forward. With payloads in memory, compaction is "write the state, delete files". Admission bounds the size.
Wrong if: the intended use needs a backlog over `max_bytes`. That would be a different design, not a setting.

**D13. Compaction runs inline, blocking, right after a roll. One snapshot is kept.**
Rejected: a compactor in a second process that replays sealed segments; `fork` with copy-on-write; two snapshot generations.
Why: the smallest version. No second process sharing the directory, no interleaving to simulate, and the snapshot point is exact because the active segment is empty. Under the model a renamed snapshot is fully synced, so a second generation only helps against bit rot, which is detect-only here.
Wrong if: the measured pause at `max_bytes` (B5) is longer than the client timeout. The fallback is the second-process compactor.

**D14. Any I/O error is fail-stop. A sync is never retried.**
Rejected: retry; switch to read-only.
Why: after a failed sync the state of the written pages is unknown.
Wrong if: planted bug Z6 (sync retried) is not caught.

**D15. Admission refuses only `enqueue`. There is no disk-space reserve.**
Rejected: refuse everything when full; keep a reserved segment or a free-space check so acks can still be written on a full disk.
Why: a full queue must be able to drain, so `ack` and `nack` are never refused. A reserve adds a call to the disk interface and a capacity model to the simulated disk. Disk full is treated as any write error.
Wrong if: the "full queue drains" simulation test stalls, or disk-full turns out to be a common way to fail in use.

**D16. The crash model is hostile: unsynced data is arbitrary per sector and directory operations need `sync_dir`.**
Rejected: a prefix-only model (fewer states, weaker).
Why: it follows the cited assumptions (section 14) and goes further.
Wrong if: a real power-loss test on other hardware shows synced data lost. That cannot be run here and the README says so.

**D17. Crash points are enumerated by running the workload again up to operation k.**
Rejected: deep-copy the disk at every step.
Why: less code, and it exercises determinism as a side effect.
Wrong if: the enumeration of the standard workload is too slow for CI (B8). Then enumerate fully at night and sample by seed on each commit.

**D18. Planted bugs are exact text replacements applied to a copy of the source.**
Rejected: named `if BUG_X:` guards in the core; subclass overrides in the test code.
Why: the shipped core has no fault switches and needs no seams made for tests. Each entry is `(file, old_text, new_text, expected_failing_test)`. The runner requires `old_text` to occur exactly once, so a stale entry fails loudly.
Wrong if: entries break on refactors so often that the table is left red.

**D19. No separate reference model of the queue.** (Reversed in M2, 11.2 item 34: `tests/test_model.py` and `tests/test_random_crash.py` are plain reference models.)
Rejected: a naive list-based queue used as a differential oracle.
Why: the history checker and the canonical-bytes comparisons already judge behaviour from outside the engine. A model would be a second implementation to keep in step.
Wrong if: a planted semantic bug (Z7 to Z12) passes both the checker and the property tests.

**D20. Wire format: a length-prefixed frame with a JSON header and a raw payload.**
Rejected: one JSON object per line with base64 payloads; a fully binary header.
Why: readable in a hex dump, standard library only, and the payload stays binary.
Wrong if: JSON encoding is more than about a third of loop time outside the sync (B3 profile).

**D21. Replication is synchronous primary-backup with one follower and a manual promote.**
Rejected: Raft; asynchronous log shipping.
Why: two nodes cannot fail over safely on their own, and from-scratch Raft stores are already common. Asynchronous shipping loses acknowledged data on promote. A leader that never replies alone cannot split from a promoted follower.
Wrong if: the two-node simulation finds an acknowledged record missing after a promote.

**D22. The outside checker comes before replication.**
Rejected: replication first.
Why: the checker needs only the server. Replication is the first thing to cut.

**D23. One queue per data directory. No ordering promise.**
Rejected: named queues, priorities, FIFO.
Why: it keeps the state machine small.
Wrong if: a real need cannot be met by running a second process.

Open, to be decided by measurement: whether to leave the garbage collector on, call `gc.freeze()` after recovery, or disable it (B7). Correctness does not depend on it.

---

## 9. Test plan

### 9.1 Test harness interfaces

```python
# tests/simdisk.py
class Crash(Exception): ...
class SimDisk:                                   # implements Disk
    ops: int                                     # mutating calls so far
    crash_at: int | None                         # raise Crash when ops reaches this
    fail_sync_at: int | None                     # that sync raises OSError and drops pending writes
    def crash_states(self) -> Iterator[tuple[str, "SimDisk"]]: ...   # a fixed set of cut points from the model, labelled
    def crash_random(self, rng: random.Random) -> "SimDisk": ...
    def flip(self, name: str, offset: int, mask: int) -> None: ...   # damage durable bytes

# tests/crashenum.py
def enumerate_crashes(workload: Callable[[Disk], Iterator[Acked]],
                      check: Callable[[Disk, list[Acked]], None]) -> int: ...
    # returns the number of crash states checked
```

`crash_states()` yields, for the file with pending operations:

- every prefix of its pending operations (this includes "drop all" and "keep all");
- the next pending append cut at byte offsets 1, 23, 24, 25, half, length-1, and the first and last 512-byte boundary;
- each cut again with the missing part present as zeros, and as seeded garbage;
- the full append with its first, middle or last sector replaced by garbage;
- one earlier pending append replaced by garbage while later ones are kept;
- each of the above combined with every prefix of the unsynced directory operations.

### 9.2 Test kinds

- **CODEC** (hypothesis). Batch and snapshot encode/decode round trips. `scan_segment` on arbitrary bytes never raises; it only reports "invalid at X".
- **CE: crash-point enumeration.** Run a deterministic workload once and count N mutating disk operations. For each k in 0..N, run again and crash at operation k. For each state from `crash_states()`: recover, check the invariants below, continue the workload to the end, restart without a crash, check again. Crashes inside recovery itself are enumerated one level deep.
- **FLIP: bit-flip sweep.** Flip each byte of a small log (and snapshot, from M3). The expected outcome is computed from the rule in 7.1: flip in the last batch → that batch is truncated; anywhere else → `Corruption`.
- **FAULT.** `fail_sync_at` on each sync of a workload. Expected: the process stops and nothing after the failed sync was acknowledged.
- **DIFF.** The same random operation sequences on `RealDisk` and `SimDisk` read back the same bytes when no crash occurs.
- **PROP** (hypothesis stateful, M2). Random command sequences against `Engine` on a `SimDisk`. After every command: the limits of 7.7 hold; `BUSY` left the canonical bytes unchanged; replaying the log gives the live canonical bytes.
- **SIM: seeded simulation (M2).** One `random.Random(seed)`, an event heap ordered by `(time_ms, seq)`, a simulated clock. Actors: producers that retry with keys and sometimes lose a reply; workers that ack, nack, crash, or pause past the lease; tick events; crash-and-restart events through `crash_random`; clock jumps; from M4 a simulated network. Every run ends with a phase without faults in which the queue must drain. A failing run prints its seed and `pytest --seed N` repeats it.
- **HC: history checker (M2).** Input: the client-side history (invoke, ok, error, unknown) with times and crash markers. Output: the list of broken rules. Rules are in 9.3. The checker has its own tests: one hand-written bad history per rule must fail.
- **DET.** The same seed in two subprocesses with different `PYTHONHASHSEED` gives the same history hash. The import test of section 4.1.
- **KILL (M4).** A real server, `kill -9` in a loop, restart, run HC. Labelled "process crash only": it cannot find a missing sync.
- **JUDGE (M5).** The outside checker, section 12.
- **ZOO.** Section 9.5.

Invariants checked by CE at the log level (M1):

| # | Invariant |
|---|---|
| I1 | Every record whose `commit` returned before the crash is in the recovered log, byte for byte. |
| I2 | The recovered records are a prefix of the records appended, in order, with LSNs 1, 2, 3, ... and cut at a batch boundary. |
| I3 | Recovering again changes neither the records nor the file bytes. |
| I4 | After recovery, new appends and commits work, LSNs continue without a gap, and a later restart returns everything. |
| I5 | No modelled crash state makes recovery raise `Corruption`, unless a payload in the torn batch contains a complete valid batch (7.1 known limits). |

From M2, CE also checks at the queue level: every acknowledged operation is reflected, and the recovered canonical bytes equal the state machine applied to a prefix of the operation history that contains all acknowledged operations.

### 9.3 History checker rules

| # | Rule |
|---|---|
| H1 | No loss: every job with an `OK` enqueue is, at the end, acked, in the dead list with its payload, or still live. After the drain phase: acked or dead. |
| H2 | No phantom: every leased `(job_id, payload)` matches an enqueue that returned `OK` or whose outcome is unknown. |
| H3 | No lease reply for a job is invoked after an `OK` ack for it completed. |
| H4 | The attempts seen in lease replies for one job are strictly increasing. None repeats, also across crash markers. |
| H5 | No `OK` ack or nack for attempt a, if a lease reply with a higher attempt for that job completed before the ack was invoked. |
| H6 | No attempt above `max_attempts`. A job seen in the dead list is never leased afterwards. |
| H7 | All `OK` and `DUP` enqueue replies for one key carry one `job_id` (within the window). A leased job that carries the payload sent with a key is that key's job. |
| H8 | Lease k+1 of a job is not granted before (nack invoke time, or deadline of lease k) + `backoff(k)`. |
| H9 | Every redelivery has a cause: lease k+1 is granted before the deadline of lease k only if a nack for attempt k returned `OK` or has an unknown outcome. |

### 9.4 Guarantee to test

| Guarantee | Tests |
|---|---|
| G1 | CE (I1; queue-level check from M2), FAULT, SIM + H1, KILL, JUDGE (`lost`) |
| G2 | CE over queue workloads, SIM + H3 |
| G3 | CE (I1 to I4), CODEC |
| G4 | FLIP, CE (I5: no false refusal) |
| G5 | PROP (replay bytes equal live bytes), CE with compaction (snapshot + suffix equals full replay), DET import test |
| G6 | CE inside recovery, roll and compaction |
| G7 | SIM with paused workers + H9, PROP |
| G8 | SIM with crashes and paused workers + H4 and H5 |
| G9 | SIM drain phase + H1 |
| G10 | SIM + H6 and H8, unit tests on `backoff`, CE (attempts across a crash) |
| G11 | SIM with duplicate enqueues around crashes and compaction + H7, PROP |
| G12 | PROP (limits after every command; `BUSY` changes no bytes), SIM "full queue drains" |
| G13 | DET |
| G14 | SIM with two nodes, partitions and promote + H1 to H9 |

### 9.5 Bug zoo

Each entry is a text replacement (D18). CI applies each one to a copy of the source, runs the named test, and requires it to fail. The zoo table ([docs/TESTING.md](docs/TESTING.md#the-bug-zoo)) lists, per bug: the catching test, how many crash points or seeds it took, and the time. A bug the suite does not catch stays in the table marked "not caught" with the reason.

| # | Planted bug | Must be caught by | Milestone |
|---|---|---|---|
| Z1 | `commit` returns without calling `sync` | CE, I1 | M1 |
| Z2 | The batch CRC is not checked on recovery | CE garbage variants, I2 | M1 |
| Z3 | A torn tail is not truncated before new appends | CE continue-and-restart, I4 and I5 | M1 |
| Z4 | Recovery truncates at any bad batch (no later-batch check) | FLIP | M1 |
| Z5 | No `sync_dir` after creating the segment | CE directory variants, I1 | M1 |
| Z6 | A sync error is caught and the sync retried | FAULT | M1 |
| Z7 | `ack` ignores the attempt number | SIM with late acks (paused workers, restarts, clock jumps), H5 | M2 |
| Z8 | A reply is released one batch early (gate off by one) | CE over queue workloads | M2 |
| Z9 | The `lease` reply is not gated on the sync | SIM with crash, H4 (as built: CE over the queue workload, 11.4 item 16) | M2 |
| Z10 | The dead-letter threshold is off by one | SIM, H6 | M2 |
| Z11 | Backoff ignored (`ready_at = now`) | SIM, H8 | M2 |
| Z12 | An expired lease is released in memory without a RETRY record | PROP replay bytes, G5 | M2 |
| Z13 | Expiry fires before the deadline | SIM, H9 | M2 |
| Z14 | Snapshot renamed before it is synced | CE of compaction | M3 |
| Z15 | Segments unlinked before the snapshot rename is durable | CE of compaction, I1 | M3 |
| Z16 | Idempotency keys missing from the snapshot | SIM with compaction and restart, H7 | M3 |
| Z17 | Replay applies the record at the snapshot LSN again | CE with compaction | M3 |
| Z18 | No `sync_dir` after a roll | CE at the roll, I1 | M3 |
| Z19 | Admission is checked after `apply` | PROP, G12 | M3 |
| Z20 | The leader replies before the follower's ack | Two-node SIM, G14 | M6 |
| Z21 | The follower acks before its own sync | Two-node SIM, G14 | M6 |
| Z22 | An older-epoch leader keeps streaming to a follower with a higher epoch | Two-node SIM, G14 (built: a scripted two-node test, 11.6 item 18) | M6 |
| Z0 | `RealDisk.sync` uses plain `fsync` | **Not catchable in simulation.** A spy test asserts the `F_FULLFSYNC` call. Listed as such | M1 |

---

## 10. Measurement plan

B0 to B12 are measured: the tables, methods and commands are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md), the raw files in `bench/results/`. B9 is the zoo table in [docs/TESTING.md](docs/TESTING.md#the-bug-zoo), and B11 is `chaos/results/`. The rest of this section is the plan as written.

Rules for every published number:

- A script in `bench/` writes JSON to `bench/results/` with machine, OS version, Python version, commit, date, power source, load average, sample count and raw samples. The tables in docs/BENCHMARKS.md are printed from those files by each script's `--table`.
- State the sync mode: `full`, `fsync` ("not power-safe on macOS") or `none` ("page cache only"). Show them side by side, so the reader sees what the drive costs and what Python costs.
- Report p50, p99 and max. Never a mean alone. At least 5 runs; report the median run and the range.
- Report records per sync and syncs per second with every throughput figure.
- Latency under load uses an open-loop generator (fixed arrival times), so slow replies do not hide queueing. Closed-loop numbers are labelled as such.
- No comparison with another system unless it ran on the same laptop with the same durability.

| ID | Question | Method | Milestone |
|---|---|---|---|
| B0 | What does a sync cost here | `fsync` and `F_FULLFSYNC`, at least 1,000 samples each, write sizes 4 KiB, 64 KiB, 1 MiB. Also: does `F_FULLFSYNC` succeed on a directory descriptor? If not, `sync_dir` uses `fsync` on the directory and the README says so | M1 |
| B1 | Does group commit work at the log level | `Wal` in process. 1 to 1,024 records per commit (powers of two), payloads 100 B and 1 KiB, three sync modes. Reports records/s, syncs/s, commit latency | M1 |
| B2 | CPU ceiling of the engine | Enqueue → lease → ack in process, sync `none`. ops/s and `cProfile` top functions | M2 |
| B3 | Server throughput and latency | Loopback. 1 to 256 pipelined clients, closed loop; then open loop at 50%, 80%, 95% of the closed-loop maximum. Batch-size histogram. Lease latency | M4 |
| B4 | Recovery | Replay records/s and total time against log size, with and without a snapshot. Log bytes by record type | M3 |
| B5 | Snapshot pause | Loop stall against live job count, up to `max_jobs` and `max_bytes` | M3 |
| B6 | Memory | Bytes per live job and per remembered key (`tracemalloc`, peak RSS) | M3 |
| B7 | Garbage collector | Loop-time histogram with GC on, frozen after recovery, and off | M4 |
| B8 | Test cost | Crash states per second, wall time of the full CE run, simulated events per second with the real engine (the bare loop measured 1.6 to 3.6 million per second; the real figure will be far lower). Measured: 401,223 events per second over the 200 SIM seeds (Python 3.14.0) | M1, M2 |
| B9 | Do the tests fail | The zoo table of 9.5 | every milestone |
| B10 | A plain alternative | A `sqlite3` queue table with `PRAGMA fullfsync=ON`, same clients and payloads as B3. Published whatever it shows | M4 |
| B11 | Outside verdict | The outside checker's output per fault and seed | M5 |
| B12 | Replication cost | B3 with a follower on loopback. Both nodes share one drive, so this is not a two-machine result | M6 |

Predictions to check. These are not results:

- One record per commit in mode `full`: about 200 commits per second (1 / 4.9 ms), whatever the code does.
- N closed-loop clients: about 200 × N operations per second until the CPU ceiling from B2. Latency between one and two sync periods.
- A single client that does not pipeline cannot pass about 200 operations per second on this drive.

---

## 11. Milestones

Hours assume about 8 per week and are guesses.

### M1. A write-ahead log that survives every simulated crash point

Size: one or two sittings. Worth publishing alone: a small log with group commit, a written crash model, a test that crashes it at every I/O step, and a table showing the test catching six planted bugs.

Scope limits: one segment, no roll, no snapshot. `Disk.rename` is not yet present. Recovery is steps 1 and 5 to 10 of section 7.1.

Files and functions:

| File | Contents |
|---|---|
| `duraq/disk.py` | `Disk` (protocol: `names`, `read`, `create`, `append`, `sync`, `truncate`, `unlink`, `sync_dir`); `RealDisk.__init__(root, sync="full")` and the eight methods |
| `duraq/wal.py` | `Corruption`; `seg_name`; `encode_header`; `decode_header`; `encode_batch`; `decode_batch`; `scan_segment`; `Wal.__init__`, `Wal.append`, `Wal.commit`; attributes `last_lsn`, `durable_lsn`, `pending_bytes` |
| `duraq/recovery.py` | `recover(disk, apply) -> Wal` |
| `tests/simdisk.py` | `Crash`; `SimDisk` with the eight `Disk` methods, `ops`, `crash_at`, `fail_sync_at`, `crash_states`, `crash_random`, `flip` |
| `tests/crashenum.py` | `enumerate_crashes(workload, check)` |
| `tests/zoo.py` | `ENTRIES` (Z1 to Z6); `run_entry(entry) -> bool` (copy the source, replace the text, run the named test in a subprocess) |
| `tests/test_codec.py` | CODEC for headers and batches |
| `tests/test_crash_wal.py` | CE with invariants I1 to I5; crashes inside recovery |
| `tests/test_flip.py` | FLIP over a small log |
| `tests/test_fault.py` | FAULT with `fail_sync_at` |
| `tests/test_realdisk.py` | DIFF; the spy test for `F_FULLFSYNC` (Z0) |
| `tests/test_zoo.py` | each of Z1 to Z6 must fail its named test |
| `bench/sync_bench.py` | B0 |
| `bench/wal_bench.py` | B1 |
| `README.md`, `DESIGN.md` | crash model, what is simulated only, zoo table, B0 and B1 tables |

The CE workload: 20 commits of 1 to 5 records each, with record sizes from a seeded generator that cross 512-byte boundaries; plus small hypothesis-generated workloads.

Done when:

1. CE passes on the clean build for every state from `crash_states()`, including one level of crashes inside recovery.
2. FLIP, FAULT, CODEC and DIFF pass.
3. Each of Z1 to Z6 makes its named test fail, and CI asserts it. Z0 is listed as not catchable.
4. B0 and B1 results are committed with raw samples, and B0 says whether `F_FULLFSYNC` works on a directory.
5. The README states the crash model, states that real power loss is untested, and shows the zoo table with crash states checked and wall time.
6. CI is green on macOS and Ubuntu runners. On Linux `RealDisk.sync` uses `os.fsync`.

Stop condition: if CE cannot be made to catch Z1, Z2 and Z3, the test approach is wrong and nothing later should be built on it.

### 11.1 M1 as built: changed decisions and precisions

Each item says what the design said, what was built, and why.

1. **`fail_sync_at` counts sync calls.** The design put it next to `ops` without a unit. Built: `SimDisk.syncs` counts `sync` calls, and `fail_sync_at = s` makes sync call number s (from 0) fail. Why: FAULT loops over the syncs of a workload; counting all operations would need a list of which operations are syncs.
2. **`enumerate_crashes(workload, check, start=None)`.** The design had two arguments. Built: an optional `start` holds the files of the starting disk. Why: crashes inside recovery are enumerated by running recovery alone on a post-crash disk, crashing it after each of its operations. A post-crash disk has no pending operations, so its files are copied as plain bytes. No disk with pending operations is ever copied (D17 holds).
3. **`run_entry(entry) -> (caught, output)`.** The design returned a bool. Built: it also returns the pytest output, and each entry carries an id, a description and the expected failure text: `(id, bug, file, old_text, new_text, test, reason)`. A bug counts as caught only when pytest exits with code 1 (a test failed) and its output contains `reason`. Code 2 or more is a collection or usage error and does not count. Without `reason`, a typo in the planted text (an `AttributeError`) counted as a catch. Why: the zoo table needs the case at which the test failed. `tests/test_zoo.py` also runs each named test on an unchanged copy and requires it to pass, so a test that fails in the copy for an unrelated reason cannot count as a catch.
4. **Recovery refuses more than one segment.** The design limits M1 to one segment and lists recovery steps 1 and 5 to 10. Built: if two or more `seg-*` files exist, `recover` raises `Corruption`. Why: M1 cannot create a second segment, and reading only one of two would drop the other's records without a word.
5. **`Wal.append` raises `ValueError`.** The design said it asserts that the body stays within 4 MiB. Built: `ValueError` for a body over 4 MiB and for a record type outside 1 to 255. Why: `assert` is removed by `python -O`, and an oversize batch would be written and then read back as a torn tail.
6. **Z0 runs in the zoo on macOS.** Z0 is still not catchable in simulation. Built: on macOS the zoo plants it, and the spy test `test_sync_call` fails. On Linux the entry is skipped, because `RealDisk` uses `os.fsync` there anyway.
7. **Sectors are file sectors.** Built: cut points at "the first and last 512-byte boundary" are the first and last file offsets that are multiples of 512 strictly inside the pending append. A garbage sector replaces only the bytes of the append inside that sector. Bytes covered by a returned sync are never changed.
8. **An empty append is a no-op** in `SimDisk`. It is counted as an operation but adds no pending operation.
9. **Random subsets of directory operations** (`crash_random`) apply create and unlink by file identity: an unlink removes the name only if it still names the same file object.
10. **"Continue the workload to the end"** in CE means: commit the batches of the fixed workload that are not in the recovered log. After the restart the log must then equal the whole workload, record for record. This is how I4 is checked.
11. **FLIP flips every bit** of every byte (8 flips per byte), not one flip per byte.
12. **`sync_dir` uses `F_FULLFSYNC` on macOS.** B0 found that `F_FULLFSYNC` succeeds on a directory descriptor on this machine, so the fallback of section 10 (B0) and section 15 is not needed here.
13. **Test-cost numbers (B8, M1 part)** come from the output of the CE test and of `python tests/zoo.py`, not from a JSON file in `bench/results/`. A B8 script is still planned. Later: `bench/sim_bench.py` (M3).
14. **Extra tests from mutation experiments.** One-line breaks were planted in a copy of the source (not part of the zoo), and the suite without the zoo was run on each. Tests were added for every break that changed behaviour and was missed: the LSN gap and header checks, rule 4 of 5.3 and the header version and reserved fields with a correct CRC, the 4 MiB limit in `Wal.append` on both sides, both sides of `first_lsn >=` in step 7, an empty `commit`, `pending_bytes` after a commit, `*.tmp` removal, two segments, the sync mode check, short writes, which file each sync reaches, and the crash model itself (`tests/test_simdisk.py`). The current zoo table is in [docs/TESTING.md](docs/TESTING.md#the-bug-zoo).
15. **Found gap, not fixed: the sync after the torn-tail truncate.** Removing `disk.sync` after `disk.truncate` in recovery step 7 changes no recovered record. Under the model, pending operations survive as a prefix, so the truncate always becomes durable before or with the next synced append. A real file system may not keep that order. The code keeps the sync, as step 7 says. The break now fails CE only because the number of crash states changes (item 20), which is not a check of the sync.
16. **`Wal` refuses to continue after a failed commit.** The design said only that any `OSError` ends the process. Built: if `disk.append` or `disk.sync` raises inside `commit`, every later `commit` raises `OSError`. Why: on Linux ext4 a failed page stays readable (2.1), so a caller that retried `commit` would write the batch twice and acknowledge it. The next restart would then refuse to start. SimDisk cannot show this, so the latch is tested directly.
17. **`Wal.append` copies the payload** with `bytes(payload)`. Why: the caller may reuse a mutable buffer between `append` and `commit`, and the log must hold the bytes that were applied (G5). For a `bytes` argument CPython returns the same object, so the copy costs nothing then.
18. **`RealDisk` keeps one descriptor per file and has `close()`.** The design did not say how files are opened. Built: `create` or the first `append` opens the file with `O_APPEND`. `append`, `sync` and `truncate` use that descriptor until `unlink` or `close`. Why: on Linux a writeback error can be lost if no descriptor is open when it happens and the inode is evicted. This is reasoning only; it cannot be produced on this laptop. It also removes two open and close pairs from each commit.
19. **D4's reason was wrong.** D4 said a header CRC would only save a search. It would also let recovery trust `body_len` and skip a torn batch's bytes, which removes two known limits of 7.1. The format is unchanged in M1.
20. **CE checks the exact number of crash states** (2,431 inside recovery and 580 after workload operations for the standard workload; 2,407 inside recovery since the M3 review, 11.3 item 24). A gentler crash model gives fewer states. Some of those gentler models hid real recovery bugs while the old check (more than zero states) passed. The numbers must be updated on purpose when the workload or the model changes.

### M2. The queue state machine, in process

Scope: `state.py`, `engine.py` (without roll, compaction or admission by bytes of log), `tests/sim.py`, `tests/checker.py`. `recover` is called with `state.apply`. The log is still one segment and grows without bound. The README says so.

Done when:

- PROP passes: limits hold, replay bytes equal live bytes.
- CE over queue workloads passes the queue-level check (G1, G2).
- SIM + HC passes 200 seeds in CI, each ending with a drained queue.
- The checker's own bad-history tests pass, one per rule H1 to H9.
- DET passes (G13).
- Z7 to Z13 are caught or listed as not caught.
- B2 and the simulator part of B8 are published.

### 11.2 M2 as built: changed decisions and precisions

Each item says what the design said, what was built, and why. Results are in docs/TESTING.md and docs/BENCHMARKS.md.

1. **Admission limits are built in M2.** Section 11 put "limits of 7.7" in M3, and M2 excluded only admission by bytes of log. Built: `max_jobs`, `max_bytes` (live payload and key bytes), `max_leased`, and `BAD_REQUEST` for a payload over 64 KiB or a key over 64 bytes. Why: PROP must show "limits hold" in M2. The batch limits (`max_batch_bytes`, `max_batch_records`) belong to the server loop and come with it (M4).
2. **`Config.max_attempts` defaults to 5.** The design named the setting but gave no default.
3. **`State` keeps two counters**, `bytes` and `leased`, which 4.3 does not list. Why: admission and `lease` would otherwise scan every job. They are derived from the jobs, so they are not encoded, and PROP checks them against a recount after every command.
4. **`State.encode(last_lsn)` writes the snapshot format of 5.5 now**, and is the canonical encoding that tests compare. `State.decode` is not built; it is M3. `keys` is not encoded: it is the keys of the live jobs and of `done`. PROP compares `keys` separately.
5. **A contradicting record raises `Corruption(f"record {lsn}", 0, reason)`.** `Corruption` carries a file name and an offset, and `apply` knows neither. The record's LSN takes the place of the name.
6. **A record with a valid CRC but a malformed payload raises `struct.error`, not `Corruption`.** Only the engine writes records, and damage that keeps a valid CRC is out of scope (section 2).
7. **The ready heap has no lazy deletion and is never rebuilt.** 7.3 said both heaps use lazy deletion and are rebuilt when too long. Built: every READY job has exactly one `ready` entry, and only `lease` takes a job out of READY, by popping that entry. So `ready` never holds a stale entry. The `leases` heap keeps entries of leases that ended by ack or nack, skips them in `tick`, and is rebuilt in `tick` when longer than twice the leased count plus 1,024.
8. **Replies are `(status, value)` tuples.** `enqueue`: the job id for `OK` and `DUP`. `lease`: a list of `(job_id, attempt, deadline_ms, payload)`. `nack`: `"retry"` or `"dead"`. `dead_list`: a list of `(job_id, payload)`. `stats`: a dict of `jobs`, `leased`, `bytes`. Every other value is `None`.
9. **`open_engine(disk, cfg)`** is added: a new `State`, `recover(disk, state.apply)`, then `Engine`. Tests, the simulation and B2 use it.
10. **The engine does not clamp time.** `now = max(wall, last_now)` (7.6) is the caller's job. The simulation does it, and resets `last_now` on restart. No checker rule can see whether the caller clamps: with the clamp removed, or with `last_now` kept across a restart, SIM still passes, because H8 uses the nack invoke time, which bounds the server time without the clamp.
11. **The simulated server runs each request when it arrives**, not at the start of a loop iteration as in 7.2 step 2. It reads the clock for that request, holds the reply, and commits on its own steps every 1 to 5 ms. Why: rule H8 needs a lower bound on the server's time at a nack, and the client knows only its invoke time. When the server reads the clock at the invoke, its time is at least the invoke time even when the wall clock jumps back. If requests waited in an inbox, a backward jump between the invoke and the next step would make H8 fail on a correct history. M4 must revisit this: over a network the invoke time is on another clock.
12. **History times are the host's wall clock, which jumps.** H8 and H9 compare server times taken from lease replies (grant = deadline − `lease_ms`), and the nack invoke time as a lower bound. Expiry needs `deadline <= now` on the server clock and a lease needs `ready_at <= now`, so these comparisons hold across restarts that move the clock back.
13. **H9 never fails alone.** With a backoff above zero, a lease granted before the previous deadline without a nack also breaks H8. Both are kept, because they name different causes, and Z13 is reported as H9.
14. **H1 is checked in its drained form only.** Every simulated run ends with the drain phase and a last `dead_list`. "Still live" cannot be read from a client-side history without such a listing. A `GONE` reply counts as a removal only after an ack or drop of that job whose outcome was lost.
15. **H2 also accepts the payload of an enqueue that returned `DUP`**, besides `OK` and unknown outcomes, because a `DUP` reply does not say which payload the job holds. A job id from an `OK` reply must carry exactly that enqueue's payload.
16. **H4 orders attempts by the completion of the lease replies.** A crash marker needs no special case: an attempt seen twice is a repeat whatever happened between.
17. **The simulation has an operator** that lists dead jobs and drops about half of them. Why: dead jobs count toward `max_jobs`, and with `max_jobs` 5 a run could fill up with dead jobs and never drain. This also exercises DROP and the dead-list rule of H6.
18. **Faults in the simulation.** A server crash happens only at a server step: before, inside or after its commit. Lost replies are a fault of the delivery, not of a network model; the network is M4. Clock jumps are a random walk of up to 2 s per jump. Settings are drawn per seed (docs/TESTING.md, SIM). The first settings rarely caught Z9, so the crash rate and the load were raised. Each fault is counted where it is injected, and the SIM test requires every count to be above zero over the 200 seeds, so a fault that is switched off by mistake fails the test.
19. **`pytest --seed N`** is an option defined in `tests/conftest.py`. `test_sim_seeds` then runs only that seed.
20. **Z7 is planted in the check that `ack` and `nack` share**, so it breaks both. The design described it for `ack`. One shared check is smaller than two copies, and a zoo entry must match its text exactly once.
21. **Z8 is caught by a reply driver that releases early when it can.** In CE over the queue workload, held replies are released whenever `durable_lsn` reaches their gate, checked after every operation, not only after a commit. If replies were released only after a commit, every gate up to `last_lsn` would pass and a gate one too low could not show.
22. **Z13 makes expiry fire up to 1 s early** (`deadline <= now + 1000`). The design did not say how early.
23. **CE over the queue workload is one fixed workload of 22 operations** that writes every record type and gets the replies `OK`, `DUP` and `GONE` (not `STALE`, `BUSY` or `BAD_REQUEST`; PROP and the unit tests cover those). It does not crash inside recovery, which M1 enumerates for the same `recover`, and it does not continue the workload after recovery. It checks 173 crash states. The count is printed, not pinned: the crash model it would guard is pinned by the M1 test.
24. **The DET import test is an allowlist.** The four core files may import only `struct`, `zlib`, `heapq`, `collections`, `dataclasses`, `typing` and `duraq`. That is stricter than the list of forbidden modules in 4.1: a denylist let `datetime`, `uuid` and `open()` through. The test also forbids set literals and calls to `set()`, `frozenset()`, `id()`, `hash()`, `open()`, `__import__()`, `eval()` and `exec()`. That is stricter than "never iterate a set", and simpler to check. DET also pins the history hashes of seeds 3, 11 and 42, so a change that alters every run the same way fails it.
25. **B2 measures cycles**: k enqueues, commit, one lease of k, commit, k acks, commit, for k = 1, 16, 256, with 200,000 jobs per run. **B8 counts events of the simulation's event heap.** Server steps are events too, so events per second describes this mix only.
26. **Mutation rounds.** As in M1, one-line breaks were planted in copies of the source, with scripts that are not in the repository. Tests were added for the breaks that changed behaviour and were missed. The tests that came from this are in items 27 to 33 and in docs/TESTING.md.
27. **`lease` and `tick` pop a heap entry only after its record is written.** The first build popped first. If the write raised (a deadline that does not fit in `u64`, or a batch over 4 MiB), the job stayed READY or LEASED in `State` but had left its heap: it was never leased again, or its lease never expired, until a restart (G9). Built: the pop comes after the write, and `lease_ms` below 1 gets `BAD_REQUEST`. Checking the type and the upper bound of `lease_ms` is left to the protocol (M4). Test: `test_a_write_that_raises_strands_no_job`.
28. **H7 also checks leased payloads.** A retry after a lost enqueue reply is the main case for keys, and the checker did not see it: the first job's id was never in a reply. Built: a leased job whose payload was sent with a key must be that key's job. This assumes each key is sent with one payload of its own, which holds in the simulation. An engine that forgets the key of a completed job now fails SIM.
29. **Unit tests for replies no other test reached**: `DUP` before `BUSY` when the queue is full, `OK(dead)` for a nack on the last attempt, and `DUP` for the key of an acked or dropped job.
30. **Three checker tests**: H5 for a nack, a `STALE` nack that explains nothing (H8, H9), and a job known only from a `DUP` reply (H1).
31. **PROP commits only in a rule.** The first build committed in the invariant after every rule, so a restart never lost a record. Built: a `commit` rule. The invariant replays the log and then the records not yet committed, and compares with the live bytes.
32. **G10 and G12 hold for a fixed configuration.** D7 allows the configuration to change across a restart. Lowering `max_attempts` gives a job that already has that many attempts one more lease. Lowering a limit below the live count leaves the count above it until it drains. G10 and G12 now say so. The code alternative, a DEAD record written from READY in `lease`, would change 5.4 and was not built.
33. **The retry meanings in section 6 were wrong.** An ack retry can get `GONE` when the first ack never ran (the lease expired, the job went dead and was dropped), and a nack retry can get `STALE` when the first nack never ran (the lease expired). Section 6 now says what the replies prove.
34. **D19 is revisited: a reference model test exists.** D19 rejected a separate model of the queue. A review asked for one, so `tests/test_model.py` was added: a dict of jobs written from 5.4, 7.3 and 7.7, sharing no code with `sim.py` or `checker.py`. It runs random commands, a clock that also jumps back, commits and crashes through `SimDisk.crash_random`, with the key window patched to 3, and compares every reply, gate and the job table with the engine. It is a test file, so it is outside the harness budget of 4.2. Three checker tests were added in the same review: H1 uses the last `dead_list`, a nack of an earlier attempt explains no redelivery (H8, H9), and the H9 boundary at the deadline.

### M3. Segments, snapshot, compaction, admission

Scope: `Disk.rename`; roll (7.4); `State.encode`/`decode` in the snapshot format; `compact` (7.5); full recovery (all steps of 7.1); limits of 7.7; `python -m duraq inspect --dir DIR` (list files with LSN ranges, verify, print the canonical-state hash).

Done when:

- CE covers roll and compaction (G6). FLIP covers the snapshot and sealed segments (G4).
- Snapshot plus suffix gives the same bytes as full replay in CE and SIM (G5).
- SIM "full queue drains" passes (G12).
- Z14 to Z19 are caught or listed as not caught.
- B4, B5, B6 are published.

### 11.3 M3 as built: changed decisions and precisions

Each item says what the design said, what was built, and why. Results are in docs/TESTING.md and docs/BENCHMARKS.md.

1. **`recover(disk, apply, load=None) -> Wal`.** 4.3 said that from M3 `recover` loads the snapshot and returns `(State, Wal)`. Built: the caller passes `load(data, name)`, which fills its state from the snapshot and returns the snapshot's LSN, and `recover` still returns only the `Wal`. `open_engine` passes `state.apply` and `state.decode`. Why: recovery stays independent of `State`, and the recovery tests use a one-line loader instead of real snapshots.
2. **`State.decode(data, name) -> last_lsn` fills a new `State`.** 4.3 had a static method that returns `(State, int)`. Why: it fits `load` above, and it needs the file name for `Corruption`.
3. **`decode` checks more than the two CRCs.** 7.1 step 2 said: verify both CRCs. Built: also the magic, version 1, reserved 0, epoch 0, `done_count` at most 65,536 (the window; a longer list would never shrink back to it), `body_len` equal to the rest of the file, job ids strictly increasing and at most `last_lsn`, job state at most 2, no empty key in a done entry, and entries that end exactly where the body ends. Offsets are 0 for the header, 48 for the body, and the entry's offset for an entry. So any bytes `decode` accepts encode back to themselves. Why: damage that keeps a valid CRC is out of scope (section 2), but a writer bug is not, and a snapshot that loads into a state `encode` cannot write breaks G5 silently. Not checked: states that `encode` can write but no sequence of `apply` calls reaches, such as a done id above `last_lsn`, a done id equal to a live job's id, many done entries with one key, or a LEASED job with 0 attempts. Only a writer that is wrong in a way the CRC cannot see could produce them, and that is out of scope like damage with a valid CRC. `keys` is rebuilt: each key maps to the highest job id that holds it, as `apply` leaves it.
4. **Recovery step 2 also checks the name.** The LSN in the snapshot must match its file name, or recovery raises `Corruption`. Not in 7.1. Why: a copied or renamed snapshot would otherwise be taken as newer or older than it is.
5. **Recovery step 5 refuses a short file with a valid header for another LSN.** 7.1 said a bad header on a last segment of at most 24 bytes is a torn creation. Built: only a header that does not decode counts as torn and is unlinked. A valid header that names another LSN raises `Corruption`. Why: a torn creation cannot produce a valid header for the wrong LSN.
6. **The M1 refusal of two segments is gone** (11.1 item 4). `test_more_than_one_segment_is_refused` still passes: its second segment now fails the gap check of step 6.
7. **The `Wal` counts file bytes.** Built: `size` (the active segment), `sealed` (the valid bytes of the other segments) and `snap_bytes` (the last snapshot). Recovery sets all three for an existing directory. After a restart `snap_bytes` is the size of the loaded snapshot.
8. **Roll uses `durable_lsn + 1` and the failure latch.** 7.4 said `seg_name(last_lsn + 1)`. The two are equal right after a commit, which is when the engine rolls. With records still pending, they go into the new segment (`test_roll_with_pending_records`). A failed roll sets the same latch as a failed commit (11.1 item 16): a new segment may exist, and a later commit to the old one would put records behind it.
9. **The engine rolls and compacts inside `Engine.commit`.** 7.2 step 7 puts this in the server loop, which is M4. Built: `commit` commits, then rolls if the active segment is at least `segment_bytes`, then compacts if due. A segment of exactly `segment_bytes` rolls.
10. **The compaction trigger uses `wal.sealed`.** 7.5 said: the bytes logged since the last snapshot are at least `max(segment_bytes, 2 * last_snapshot_bytes)`. Built: `wal.sealed >= max(segment_bytes, 2 * wal.snap_bytes)`, checked right after a roll. In normal running the two are the same. After a restart or a compaction in the middle of a segment, `sealed` also counts records older than the snapshot that are still on disk. Why: the bound that matters is the bytes on disk.
11. **`compact` writes the snapshot with one append.** 7.5 said: in 1 MiB chunks. Why: `Disk.append` already loops on short writes, chunks do not shorten the pause, and the encoded bytes are in memory anyway. B5 measured the pause.
12. **`compact` may run in the middle of a segment.** 7.5 runs it only right after a roll. Built: it refuses pending records (`ValueError`) and otherwise works at any commit boundary. It unlinks every other snapshot and every segment except the active one, so the active segment can hold records at or below the snapshot's LSN. Recovery applies only records above it (step 6). The CE workload calls it once in the middle of a segment, which is how Z17 is caught.
13. **Admission by log bytes is not built.** M2 left it to M3, and the M3 scope listed the limits of 7.7. Built: no `BUSY` for log size. Compaction bounds the log instead. After every commit returns, the segment files hold fewer than `max(segment_bytes, 2 * snap_bytes) + segment_bytes` bytes. The snapshot is bounded by `max_jobs`, `max_bytes` and the key window. PROP checks the bound after every command. A crash inside a roll or a compaction can leave the log above the bound until the next roll compacts it. The batch limits of 7.7 belong to the server loop and stay in M4 (11.2 item 1).
14. **`SimDisk.rename`, and every subset of directory operations.** Built: `rename` is a directory operation, durable only after `sync_dir`, applied by file identity like create and unlink (11.1 item 9). `crash_states(subsets=True)` lets every subset of the unsynced directory operations survive, not only prefixes in issue order. The compaction CE uses it. Why: Z15 unlinks the old segments before the rename is durable. With prefixes only, an unlink that survives implies that the rename before it survived, so Z15 cannot show. POSIX does not order directory operations that were not synced.
15. **CE over roll and compaction is one fixed workload.** 30 operations with 120-byte segments: four rolls, two compactions after rolls, and one explicit compaction in the middle of a segment. Every state checks the replies (G1, G2), snapshot plus suffix against a full replay (G5), a second recovery (I3), and continuing then restarting (I4). Then each state's own recovery is crashed after each of its operations, with subsets too. The counts are pinned, as in 11.1 item 20: 403 states after workload operations and 1,636 inside recovery (1,780 before item 24).
16. **Z14 and Z18 fail with a refusal, not a lost record.** Z14 (rename before sync) leaves a torn snapshot under its final name, and recovery refuses it. Z18 (no `sync_dir` after a roll) can lose the new segment while the next one survives, and recovery refuses the gap. 9.5 expected I1 for Z18. Both are G6 failures: the server would not start.
17. **SIM draws `segment_bytes`** from 150, 400 and 1,500 bytes, so every seed rolls and most compact. A crash now lands 0, 1, 2 or 3 to 12 disk operations into the step, so it can hit a roll or a compaction. New counts: rolls, compactions, crashes inside a roll or a compaction after the batch was synced, crashes inside a compaction alone (added in the review: without it, a crash offset that never reaches a compaction passed every count), restarts from a snapshot, `BUSY` replies. `torn_tails` is renamed `recovery_repairs`. At each restart SIM checks that recovery ends at or after the last commit that returned and includes no record that was never written, and that snapshot plus suffix gives the bytes of a full replay of those records (G5). The DET hashes changed with this on purpose and are pinned again.
18. **SIM "full queue drains"** is a second mode: `max_jobs` 2 and `max_bytes` 20, over 100 seeds. Each seed must get at least one `BUSY`, drain, and break no rule.
19. **The zoo runs hypothesis without shrinking.** The `zoo` profile in `tests/conftest.py` keeps the explicit, reuse and generate phases. Why: Z19 took 10.5 s, most of it shrinking a failure that only needs to be seen.
20. **`python -m duraq inspect --dir DIR`** (`--dir` since the changes after M6) lists each file with its size and LSN range, or why it is invalid. It then copies the files to a temporary directory and runs recovery there, so `DIR` is never changed. It prints the counts and the SHA-256 of the canonical state, or the reason recovery refuses, and then exits with 1. `serve` and `promote` are M4 and M6.
21. **Mutation round.** As in M1 and M2, 52 one-line breaks were planted in copies of the M3 code with scripts that are not in the repository. 44 failed a test at first. Each miss was either redundant code, which was removed (two length checks in `decode`, a name check in recovery step 5), or a missing test, which was added: the snapshot name check, `body_len`, a roll with pending records, a segment of exactly `segment_bytes`, and the descriptor that `RealDisk.rename` closes when it replaces a file.
22. **Line budget.** The core is 777 lines against 1,040 planned for these files (4.2); `disk.py` is 99 lines against 90. The harness is 834 lines against 820: `zoo.py` is 129 against 80 and `sim.py` 287 against 220. Neither was cut, because each line is a zoo entry or a fault the SIM counts require.
23. **Only exact names count** (from a review). 5.1 said `*.tmp`, and recovery took every name that starts with `seg-` or `snap-`. A backup copy such as `seg-00000000000000000001.log~` was read as segment 1: step 3 unlinked the real segment 1, step 5 unlinked the copy as a torn creation, and every acknowledged job was gone while `inspect` said "verify: ok". Built: recovery, `compact` and `inspect` use only names that are exactly `seg-<20 digits>.log`, `snap-<20 digits>.snap` and `snap-<20 digits>.tmp`. Every other file is left alone, so recovery no longer deletes a user's `notes.tmp` either. Test: `test_files_with_other_names_are_left_alone`.
24. **Step 5 syncs the directory after it unlinks a torn new segment** (from a review). 7.1 lists no `sync_dir` there. Without it, a later roll's create could survive a crash while the unlink did not: the empty segment came back in front of the new one and recovery refused a legal state (G6), in subset mode only. The other unlinks of recovery are harmless if they come back, because recovery removes them again. Test: `test_unlink_of_a_torn_new_segment_is_synced`. The pinned CE counts changed with it: 2,407 inside recovery for the standard workload (was 2,431) and 1,636 for the compaction workload (was 1,780).
25. **Step 7 truncates only after step 8 passed** (from a review). 7.1 truncates the torn tail inside step 7. If step 8 then refused, the damaged bytes were already gone and the error named the snapshot. Built: the truncate and its sync run after every check. Only the last segment can reach that point. Test: `test_a_refusal_truncates_nothing`. Zoo entry Z3 now removes these two moved lines.
26. **`segment_bytes` must be above 24.** The design gave no lower bound. With a segment of 24 bytes or less, a commit with nothing new rolled onto the active segment's own name, the roll failed, and the latch stopped every later commit, also after a restart. Built: `Engine` raises `ValueError`.
27. **Z19 is caught by a unit test, not by PROP.** 9.5 named PROP. With Z19 planted, PROP passed in about 2 runs out of 100, because hypothesis did not always reach a limit in 300 examples, so CI would fail at random. The unit test `test_bad_request_and_busy_write_nothing` fails every time. PROP still checks that `BUSY` changes nothing.
28. **B5 times the commit that rolls and compacts.** The first B5 timed `compact` alone, at one LSN, with no sealed segment to unlink. In use, compaction runs inside the commit, after a roll, and unlinks sealed segments of about twice the snapshot. B5 now times that commit too, after other jobs were enqueued, leased and acked until the compaction was due. Results are in docs/BENCHMARKS.md.
29. **Tests added in the review**: the step 8 boundary (a log that ends one record before the snapshot), a damaged snapshot and a damaged segment header in `inspect`, rename and unlink by file identity in subset mode, more done entries than the window, and the reference model test with segments of 100 and 300 bytes so that it restarts from snapshots with a full key window.

### M4. Server and client

Scope: `protocol.py`, `server.py` (the loop of 7.2 with `selectors`), `client.py` (blocking; 5 s default timeout; on timeout it closes the connection and reports an unknown outcome), a simulated network in SIM for lost and duplicated requests and replies, the KILL test.

Done when:

- SIM passes through the protocol layer.
- 1,000 `kill -9` cycles on the real disk show no HC violation. The result is labelled "process crash only".
- B3, B7 and B10 are published.

### 11.4 M4 as built: changed decisions and precisions

Each item says what the design said, what was built, and why. Results are in docs/TESTING.md and docs/BENCHMARKS.md.

1. **The server loop has no sockets in it.** `Server.iterate(wall_ms)` runs steps 2 to 6 of 7.2 on `Conn` objects: bytes in `inbuf`, held replies, bytes ready in `out`. `serve()` is the `selectors` loop around it. SIM calls the same `iterate` with simulated bytes and a simulated clock, so SIM and the real server run the same code. 7.2 reads `now` after taking requests; built: `now` is read once at the start of the iteration, then `tick(now)`, then the requests. Nothing happens in between, so this is the same.
2. **Requests are taken one per connection per round.** 7.2 said "in arrival order". Built: the loop takes one complete request from each connection in turn, until no connection has one or a batch limit is reached. Why: one client with a long pipeline would otherwise fill the batch and others would wait. Z28 checks this. When a batch limit stops an iteration, the next one starts at the connection where it stopped (item 25).
3. **The batch limit also counts requests that write nothing.** 7.7 counts records and bytes. Built: an iteration stops at `max_batch_records` requests run or records pending, whichever is larger, or at `max_batch_bytes` pending. Why: without it, one iteration ran 8,000 pipelined `stats` requests and took up to 290 ms on the busy test machine, and other clients timed out.
4. **The loop wakes at least every 100 ms** (`WAKE_MS`). 7.2 step 1 waits until the earliest lease deadline. Built: at most 100 ms, and 0 if the last iteration stopped at a batch limit. Why: a lease granted in this iteration has a deadline that the previous `tick` did not know.
5. **Per-connection bounds** (not in the design). At most 256 KiB of unread request bytes per connection (`IN_MAX`): the server stops reading it and TCP pushes back. No new request runs for a connection whose unsent bytes plus the replies it already holds in this iteration are over 1 MiB (`OUT_HIGH`, item 24). A connection whose unsent bytes have not moved for 10 s (`STALL_MS`, on the monotonic clock, item 27) is closed. At most the descriptor limit minus 64 connections are kept (`MAX_CONNS`, item 23). So one connection holds at most `IN_MAX + OUT_HIGH` and one more reply (up to 16 MiB for 256 jobs of 64 KiB), and the server at most `MAX_CONNS` times that. Why: a client that stops reading must not hold memory or the loop. Its requests that ran stay run; their replies are dropped, as for any closed connection.
6. **The wire frame.** 5.6 as designed, with these precisions. `total_len` counts the bytes after itself. A reply carries `"value"` (a job id, `"retry"` or `"dead"`, or the stats object) instead of `"job_id"`, because one field serves every op. A lease job is `[job_id, attempt, lease_ms, payload_len, deadline]`: the deadline on the server's clock was added, because the checker needs the server's grant time (deadline − `lease_ms`) for H8 and H9. A `dead_list` job is `[job_id, payload_len]`.
7. **Two kinds of bad request.** A frame that cannot be read (lengths out of bounds, a header that is not a JSON object, an `id` that is not null or an integer from 0 to 2^63 − 1) gets `{"id": null, "status": "BAD_REQUEST"}` and the connection is closed after it. The lengths are checked from the 6-byte prefix alone, so a hostile length never makes the server buffer more than one maximum frame. A readable frame with bad arguments (unknown op, an op that is not a string, a missing or out-of-range field, a payload on an op that takes none) gets `BAD_REQUEST` with its own id, and the connection stays. A header without an `id` is run and answered with id null. 5.6 said only that an oversized frame gets `BAD_REQUEST` and a close.
8. **List limits.** `lease` takes `n` from 1 to 256 (`LIST_MAX`) and `lease_ms` from 1 ms to one day. A `dead_list` reply lists at most 256 jobs; the operator drops some and lists again. Why: a reply must fit the client's frame limit (256 × 64 KiB).
9. **The listen queue.** `serve` takes every waiting connection at each turn and asks for a backlog of 1,024. On the test machine the queue held 129 connections whatever backlog was asked for, and the 130th connect was reset (a listener that never accepts, measured once). B3 with 256 clients hit that before the fix. The server does not accept while it is inside a commit, so a burst of more than 129 connects can still be reset, also after the client's connect returned. B3's load generators therefore retry a connection until a first `stats` request on it is answered. A connection reset before the server set `TCP_NODELAY` is closed instead of ending the process (`setsockopt` gives `EINVAL` on macOS). Test: `test_one_accept_event_takes_every_waiting_connection` (Z31).
10. **`serve` binds 127.0.0.1 only** and takes the disk and an optional `Config`. There is no option for another address yet. `python -m duraq serve` exits with 0 after SIGTERM or SIGINT, 1 if recovery refuses, 2 if the directory cannot be read, another process serves it (item 21) or the port cannot be bound, and 70 after an I/O error while serving.
11. **The client.** `Client(host, port, timeout=5.0)`. The timeout applies to each socket operation, not to the whole call. `pipeline(calls)` sends several requests before it reads the replies, so they can share one commit. On a timeout or a broken connection the client closes the socket and raises `Unknown(op, args, replies)`, naming the first call without a reply and holding the replies to the calls before it (item 28); `call(e.op, *e.args)` retries it with the same key. Any other exception inside a call, such as one raised by a signal handler, also closes the socket (item 28). A refused connection raises `OSError`: nothing was sent. Without a key, `enqueue` makes one from the host name, process id, start time and a counter, so a retry with `Unknown.args` cannot make a second job. A payload over 64 KiB returns `BAD_REQUEST` without sending: the server would close the connection, and the outcome would look unknown.
12. **The reply gate in the server.** The server releases a reply only when `durable_lsn` reaches its gate (7.2 step 6). But each iteration commits everything it ran before it releases anything, so the check is always true in use. Removed on a copy, the full suite passed (then 215 tests, the zoo deselected). It stays, because it states the rule and protects a later change that commits less than everything. Since the M4 review, `test_a_reply_waits_for_the_sync_of_its_records` replaces the commit by one that syncs nothing and requires the reply to wait (Z34). Z8 still covers the gate values in the engine.
13. **SIM runs through the protocol.** Each actor has its own simulated connection with frames of `protocol.py`. The network keeps each connection in order, as TCP does, but delays each frame by 0 to 5 ms, and 3% of frames by 50 to 2,000 ms, so frames on different connections overtake each other. 2% of requests and 2% of replies are cut, also inside a frame, and the connection is closed. A client that gets no reply within 1,000 ms closes its connection and records the outcome as unknown; its requests still on the way arrive and run, and the server sees the close after them. TCP does not duplicate frames inside a connection, so duplicates come from the actors: producers send a second enqueue with the same key on purpose, and every unknown outcome is retried. Each seed also draws the batch limits (1, 3 or 4,096 records; 100 bytes or 1 MiB), so the limits are hit often. New counts: timeouts, requests that arrived after their client gave up, cut requests, cut replies, requests and replies cut in the middle of a frame (counted per direction since the review), reordered requests, deferred clock jumps, iterations stopped at a limit. The network never duplicates a frame and never reorders frames within one connection, as TCP. The DET hashes changed with this on purpose and are pinned again.
14. **Clock jumps wait while a nack is on its way.** H8 bounds the server's time at a nack by the nack's invoke time. With network delays, a clock jump between the invoke and the arrival broke that bound, and H8 failed on a correct server. SIM now defers a jump while a nack frame is in flight or any request bytes wait in the server. This keeps the checker sound; the server does not need it. Removed on a copy, 2,000 seeds still passed, so the case is rare, but the rule would be wrong without it.
15. **H4 changed.** 9.3 said: the attempts seen in lease replies for one job are strictly increasing. With network delays, two lease replies can arrive in the opposite order of their grants. Built: no attempt repeats, and a lease reply that completed before another lease was invoked carries a lower attempt. An attempt handed out twice still fails it.
16. **Z9 is caught by CE over the queue workload, not by SIM.** The server commits everything before it releases any reply, so the planted bug (the lease gate not waiting for the sync) can no longer reach a client in SIM. CE over the queue workload releases replies after every disk operation and still catches it (G1/G2).
17. **Zoo entries for M4.** The design assigned none. Added: Z23 the server drops the idempotency key (SIM, H7), Z24 a bad frame does not close the connection, Z25 a frame's length is not bounded before its bytes are buffered, Z26 the client keeps its connection after a timeout, Z27 a client that stops reading is never dropped, Z28 one connection's pipeline runs before the next connection gets a turn, Z29 the server does not clamp its clock, Z30 a request without an id crashes the server, Z31 one accept per event. Z29 closes the M2 gap that no rule saw the clamp: `test_clock_is_clamped_and_lease_ms_is_relative` sees it. The review added Z32 an op that is a JSON list or object crashes the server, Z33 each iteration starts at the first connection, and Z34 a reply is sent before the sync of its records.
18. **KILL** is `tests/kill.py`: 2 producers, 3 workers (5% pause past the lease, 10% nack) and an operator, in threads, with the real client, against `duraq.server.serve` in a subprocess on the real disk (not through the command line, so not through its lock). It is killed with SIGKILL after 0.05 to 0.5 s, 20 times per round, and restarted on the same port; then the queue drains and HC checks the history. It uses its own `Config` (4 attempts, backoff 20 to 200 ms, 4 KiB segments, so it rolls and compacts) through `python -c`, because `serve` takes no options for these. `tests/test_kill.py` runs one round of 20 kills in the suite. Labelled "process crash only": with Z1 planted (no sync), 3 rounds of 20 kills passed on a copy, as expected. KILL never kills during recovery: a restart waits for the server's first line, which comes after recovery. Since the review each round also counts `lost_replies` (enqueues that ran but lost their reply to a kill: no reply for the key was `OK`, and one was `DUP`) and `stale_acks` (acks answered `STALE` because the lease had ended: the worker paused past it, or kills delayed the ack). `test_kill_cycles` requires both above zero, more than 50 jobs (a round made 199 to 1,018, depending on load) and a snapshot file at the end, so a loop that sends SIGTERM, never pauses or never compacts fails it (each checked on a copy).
19. **B10 implements a subset.** `bench/sqlite_engine.py` has `enqueue` with a key, `lease`, `ack`, `tick` and `stats` over one sqlite3 table, one transaction per loop iteration, `PRAGMA fullfsync=ON` and `synchronous=FULL`, journal modes WAL and DELETE. No `nack`, no dead letters, no window of completed keys. It runs behind the same server loop, protocol and load generators as B3.
20. **Line budget.** `tools/line_budget.py`, run by CI, counts `duraq/` and the harness (simdisk, crashenum, zoo, sim, checker, kill) and fails at 2,500 lines or more. 4.2 planned 60 lines for `protocol.py` (built 109), 200 for `server.py` (217), 130 for `client.py` (104) and 80 for `__main__.py` (106). The harness is 1,183 lines against about 800 planned: `sim.py` grew from 287 to 396 lines with the network, and `kill.py` (187) was not in the plan. Together 2,418 after the review (2,361 before it).

The M4 review found the defects in items 21 to 28. Each got a test that failed before the fix (run on the unfixed code) and passes after it.

21. **One server per directory is enforced.** Section 3 makes it a precondition, and nothing checked it. A second `serve` on the same directory ran recovery on the live files: on another port both servers acknowledged job 1, and after a restart one of them was gone (G1); on the same port the second one deleted the first one's snapshot in progress before it failed to bind. Built: `python -m duraq serve` opens `DIR/LOCK` and takes an exclusive `flock` without waiting, before recovery. If another process holds it, it prints `another process serves DIR` and exits with 2 without touching a file. The lock ends with the process, also after SIGKILL. `serve()` itself takes no lock; the tests and benchmarks call it on directories of their own. Recovery and `inspect` ignore `LOCK` (11.3 item 23). Test: `test_a_second_server_on_the_same_directory_exits_with_2_and_changes_nothing`.
22. **An op that is not a string is a bad request.** A header with `"op": []` or `"op": {}` raised `TypeError` (a list cannot be a dict key) and ended the server with exit code 1. Built: `request_args` refuses any op that is not a string, so the reply is `BAD_REQUEST` and the connection stays (item 7). Test: every field of every op set to each JSON type gets one reply (Z32).
23. **A connection cap.** Idle connections took the descriptors that a roll, a compaction or a sync of the directory needs, so the next roll failed with `EMFILE` and the server exited with 70. Built: the server keeps at most the soft descriptor limit minus 64 connections (`MAX_CONNS`); it accepts and closes the others at once. Such a client sees a close, and its first call raises `Unknown`. Test: a server limited to 128 descriptors, 150 idle connections, then enqueues through two rolls and a compaction.
24. **`OUT_HIGH` counts this iteration's replies.** The check saw only replies of earlier iterations, so 64 pipelined `dead_list` requests on one connection put 64 MiB into its buffer in one iteration (700 MB of memory on the server with larger jobs). Built: `Conn.held_bytes` counts the replies held in this iteration, and no request runs while unsent plus held bytes are over 1 MiB. The bound is per connection (item 5).
25. **The connections are rotated.** Each iteration started its rounds at the oldest connection. When the batch limit stopped it, the connections after that point got nothing, again and again: with 20 connections that keep pipelines of 60 KB requests, the last two never ran. Built: when a limit stops an iteration at a connection, the list is rotated so the next iteration starts there (Z33). The DET hashes changed with this and are pinned again.
26. **A half-closed connection gets its replies.** On end of stream the server dropped the connection with its unread requests and its replies that were already durable: a client that sent 20,000 requests and then shut down its sending side got 16,384 replies. Built: end of stream marks the connection as closing, like a bad frame. Its complete requests run, an incomplete tail is dropped, and the connection is closed once its replies are sent. A reset still drops it at once.
27. **The stall timer uses the monotonic clock.** It used the wall clock, so a forward jump of 11 s dropped a reader that paused for 1 s. Built: `_accept` and `_send` get `time.monotonic_ns()`. The engine still gets the wall clock (7.6).
28. **The client closes its connection on any exception inside a call.** An exception that is not an `OSError`, for example from a signal handler, left the socket open with a reply on its way, so the next call read that reply, failed on its id and raised `Unknown` for a call that never had a problem. And `Unknown` threw away the replies of a pipeline that did arrive before a missing one, so a lease reply could be lost to the caller. Built: any other exception closes the connection and is raised again, and `Unknown.replies` holds the replies before the missing one.
29. **Lease time.** A lease reply can arrive after its deadline when the commit is slow (one sync, and a compaction at worst). Section 6 now says that a worker has `lease_ms` minus the time its reply took. No code change: this follows from D3.
30. **SIM changes from the review.** (a) `partial_frames` is split into `partial_requests` and `partial_replies`, so that cuts in the middle of a frame that stop in one direction fail the counts. (b) The drain also waits until the server holds no connection whose client end is closed, so a leaked server connection never drains. (c) When a crash is drawn for a step whose commit will roll and compact, it is put 6 to 12 disk operations into the step, inside the compaction. Before, `compaction_crashes` was about 2 per 200 seeds and one block of 200 seeds had none, so any change to the random stream could fail the counts for no reason. With (c), seeds 0 to 3,999 in blocks of 200 had 7 to 19 per block. (d) The SIM test also counts jobs whose enqueue ran but lost its reply (`lost_enqueues` in `tests/checker.py`) and requires it above zero. The DET hashes changed with (c) and item 25 and are pinned again.
31. **Tests for breaks that passed.** The review planted one-line breaks on copies; these passed the suite and now each fails a test: the client's reply id check, a broken reply frame escaping as `FrameError`, `Unknown` naming the first call of a pipeline, the client buffer kept after a reconnect, a closed server end that makes the client spin, a generated key without its counter, a payload of exactly 64 KiB refused, the id bound at 2^64 − 1, `dead_list` replies not cut to 256 jobs, `MAX_REPLY` of one payload, requests that write nothing left out of the batch limit, the byte limit off by one, no `WAKE_MS` cap, idle connections dropped after `STALL_MS`, the listener bound to every address, a client without a timeout, and a connection cut inside a frame never closed. Two of these used to hang instead of failing; the SIGSTOP test now sends SIGCONT after 5 s, the taken-port case runs `serve` in a subprocess with a timeout, and pytest prints every stack after 120 s in one test (`faulthandler_timeout`). One break is caught only on Python 3.10: without the `RecursionError` catch, 60,000 nested brackets still fail there, while newer `json` does not recurse.
32. **Benchmark fixes from the review.** The open-loop rows of B3 and B10 showed the offered rate as Jobs/s, also when the server fell behind; they now divide the jobs completed by the server's measured time and show that time. Result files are named with the UTC time of the run and opened with mode `x`, so a rerun on the same day cannot replace a published file. B3, B7 and B10 were run again after the review; the current tables are in docs/BENCHMARKS.md.

### M5. The outside checker

Section 12.

Done when: its output for every applicable fault and at least 3 seeds is committed unedited, including any failure. Each failure is either fixed or documented with its timeline. The limits in section 12 are stated next to the results.

### 11.5 M5 as built: changed decisions and precisions

Each item says what the design said, what was built, and why. Results are in docs/TESTING.md and docs/BENCHMARKS.md. The harness was read again at the pinned commit d9b99426f2cb1d92f1c0fa6fdfea179f3e590ff1 (queue-chaos 1.1.1, checker version 0.6, MIT or Apache-2.0) on 2026-12-09: `README.md`, `docs/QUICKSTART.md`, `chaos.py`, `action.yml`, `.github/workflows/selftest.yml`, `run_matrix.sh`, `run_partition.sh` and the adapters for arq and huey.

What the harness requires:

1. **Adapter calls.** As section 12 said: `adapter enqueue START END WORK_MS` enqueues the ids START to END − 1 and exits, and `adapter work WORKER_ID` runs until it is killed. The harness runs the adapter path as an executable. A worker gets its own process group; its standard output is read line by line, and its standard error goes to `worker-<id>.stderr`. If `enqueue` exits with an error, the harness logs `ENQ_RETRY` and calls it again after 1 s, up to 120 times. Duplicates and overlaps of those ids are then excused. Section 12 did not mention this.
2. **Lines.** `START`, `END` or `CANCEL`, then job id, worker id and Unix time in ms: exactly four fields. Other lines are ignored. A run lasts from `START` to `END`, or to `CANCEL`, or to its worker's `KILL` or `EXIT`, or to the end of the run.
3. **Environment.** `CHAOS_URL`, `CHAOS_CONCURRENCY`, `CHAOS_STUCK_MS` and `CHAOS_GRACE_MS`, as section 12 said, and also `CHAOS_BACKEND`. The producer gets the broker's own address; with `partition` or `mix` the workers get Toxiproxy's.
4. **Brokers.** The broker comes from the fixed table `BACKENDS` in `chaos.py`: image, host port, container port, environment, URL and a readiness probe. `--backend` accepts only its keys. There is no option for another image: confirmed. The harness runs the image with `docker run -d -p HOST:CONTAINER`, waits until the probe passes, then 2 s more. A probe of `None` means a TCP connect from the host, as for Faktory.
5. **Faults.** `kill`: SIGKILL to the worker's process group, then a new worker. `term`: SIGTERM to the group, SIGKILL if it has not exited after `--grace-s` + 3 s, then a new worker. `pause`: SIGSTOP for `--pause-s`, then SIGCONT. `broker-restart`: `docker restart` of the broker; the producer is held off while it runs. `partition`: a Toxiproxy `timeout` toxic with timeout 0, in both directions, between the workers and the broker, for `--partition-s`. `mix`: each fault is drawn by seed from `--mix` (default kill, term, pause, broker-restart and partition). With `--faults N`, exactly N faults at seeded points, one in each equal part of the window; with `--fault none` the planned times are never used, so such a run lasts the whole window plus the drain.
6. **Verdict.** `analyze()` in `chaos.py`. `lost`: a job with no `END`. `dup_complete`: two or more `END`s. `dup_unexplained`: a duplicate that none of these explains: a kill, exit or pause of the first worker or a broker restart or partition between the two `START`s; a pause of the second worker from one lease before the first `START` to its own; a run that started just after its worker was frozen for longer than a lease. `concurrent`: two runs of a job overlap and neither worker was paused or partitioned for longer than `--stuck-ms`. The exit code is 2 for a run in which nothing was enqueued or nothing completed, else 1 for `lost` or `concurrent`, else 0. Section 12 listed `dup_unexplained` as failing: the harness's exit code does not fail on it; its GitHub Action does, and so does `chaos/summary.py` here.

What was built, and where it differs from section 12:

7. **A patch, not an upstream option.** `chaos/queue-chaos.patch` adds 7 lines to `chaos.py`: a `duraq` entry in `BACKENDS` (image `duraq:chaos`, host port 7740 to container port 7711, URL `tcp://127.0.0.1:7740`, readiness by TCP connect), its Toxiproxy port 7745, and a copy of `docker logs -t` of the broker into the run's output directory before the harness removes the container. The last one is not about a custom backend: without it the server's own output is lost with the container, and a failure in CI could not be read from its files. CI applies the patch with `git apply`. The request for a generic option is a draft outside this repository; it was not sent.
8. **The image.** Section 12 said the Dockerfile runs `python -m duraq serve --dir /data --port 7711`. Built: `chaos/Dockerfile`, on `python:3.14-slim` pinned by digest, with `--host 0.0.0.0` and `--max-attempts 1000` added and `STOPSIGNAL SIGKILL`. `--host` is needed because the server bound 127.0.0.1 only (11.4 item 10), which Docker's port mapping and Toxiproxy cannot reach. `STOPSIGNAL SIGKILL`: `docker restart` sends the stop signal, and the server exits cleanly on SIGTERM, so `broker-restart` would have tested only a clean stop. With SIGKILL it is a process crash, as in KILL. `.dockerignore` cuts the build context to `duraq/`. Since the review the server runs as a system user `duraq` that owns `/data`, not as root.
9. **`serve --host HOST` and `serve --max-attempts N`.** `serve()` takes a host (default 127.0.0.1, so nothing else changes). The first line prints the address really bound. `--max-attempts` sets `Config.max_attempts` (default 5) and refuses a value below 1. Why: the checker counts a dead job as lost (section 12, plan step 3). No other `Config` value got an option: the runs did not need one (backoff stays 1 s doubling to 5 min).
10. **The adapter**, `chaos/adapter.py`, uses `duraq/client.py`. As planned: key = the harness's job id, so a retried enqueue cannot make a second job; `lease_ms` = `CHAOS_STUCK_MS`; `START`, sleep, `END`, then ack. Precisions: the payload is `"JOB_ID WORK_MS"`. It has 94 lines against about 60 planned, because of the thread per job and the SIGTERM grace path. Each job runs in a thread, so `END` is printed on time while the main thread waits for the server; the main thread makes every call, because the client is not thread-safe. Any ack reply ends the ack (`OK`, `STALE` or `GONE`). A failed call is tried again on the next turn, every 20 ms. The client timeout is 1 s, not 5, so a cut-off worker notices sooner. `enqueue` sends its whole range as one pipeline and retries it for up to 30 s after an unknown outcome or a refused connection; the keys make that safe. Since the review the 30 s is measured with the monotonic clock: it counted 300 tries of 0.1 s, and a try that times out takes 1 s or more, so a server that accepted connections and never answered kept it retrying for more than 2 minutes (measured on a copy) while the harness held off restarts. duraq is found through `PYTHONPATH`.
11. **SIGTERM in the adapter.** Section 12 said: nack the jobs in flight and print `CANCEL`. Built: stop leasing, let the running jobs finish and be acked for up to `CHAOS_GRACE_MS`, then print `CANCEL` for the rest and nack them. `CANCEL` comes before the nack, so the job cannot `START` elsewhere while its first run still counts as running. With the harness's defaults (grace 1 s, jobs of 300 ms) the jobs finish, so `CANCEL` is rare.
12. **Settings.** The harness's own study (`run_matrix.sh`): `--rate 20 --faults 3 --workers 3 --concurrency 4 --stuck-ms 10000 --pause-s 15 --fault-window 30 --drain 60`, and `--partition-s 15` (`run_partition.sh` used 5 and 15; 15 is longer than the lease). Faults: none, kill, term, pause, broker-restart, partition and mix, seeds 1 to 3, as planned. `diskfull`, `clockskew`, `clockjump` and `cmdhold` need the Postgres or Redis images and do not apply.
13. **The workflow.** `.github/workflows/chaos.yml`: Ubuntu only, by hand or on a push that changes `chaos/` or the workflow; no schedule. It builds the image, runs a smoke test (enqueue 3 jobs, `docker restart`, 3 jobs still there), runs the 21 runs, writes each run's output unedited to `chaos-out/<fault>/seed<N>/stdout.txt` with the harness's own files beside it, prints a table to the job summary with `chaos/summary.py`, and uploads `chaos-out/`. It fails if any run has no verdict or no exit code, an exit code other than 0, `lost`, `concurrent` or `dup_unexplained` above zero, a fault that failed to inject (`FAULT_ERROR`) or fewer faults than `--faults` asked for, or an `ENQ_RETRY` line. The table ends with the limits of section 12, so they stand next to the results. A push that changes only `chaos/results/` does not start the workflow. For such a run the log shows its output, the broker's log, the workers' standard error and the timeline of its first bad jobs.
14. **A local check without Docker.** Docker does not run on the development laptop. `chaos/local_check.py` runs the harness's own `main()` against a local `python -m duraq serve` and replaces only its Docker calls: the broker is a subprocess, and `docker restart` is SIGKILL and a restart on the same directory and port, as `STOPSIGNAL SIGKILL` does in the image. Kill, term and pause are the harness's own code. `partition` needs Toxiproxy and is not emulated. `tests/test_chaos_local.py` runs a short form (item 21). The runs need the harness: CI checks out the pinned commit and applies the patch; without `QUEUE_CHAOS` they are skipped. Each server's first line goes to stderr, so a restart shows the LSN it recovered. On SIGTERM it stops its workers and servers before it exits with 1.
15. **What the harness cannot see in duraq.** Found by planting bugs on copies and running `local_check.py` ([docs/TESTING.md](docs/TESTING.md#the-outside-checker-queue-chaos)): the idempotency key, a missing sync, and a recovery that forgets acks. The harness never retries an enqueue whose outcome is unknown: the producer is held off during a broker restart, and partitions do not cut it. So with Z23 planted (the server drops the key) the runs passed. A restart is a process crash, so with Z1 planted (no sync) they passed too. A replay that skipped every ACK record made acked jobs run again after each restart, 376 duplicates in one run, and none was counted as unexplained: a duplicate around a broker restart is excused by the rule of item 6. SIM, KILL and CE remain the tests for these.
16. **Line budget.** `chaos/` is glue to an outside checker and is not counted (`tools/line_budget.py` says so). The source grew by 6 lines, all in `__main__.py`: 1,241 lines. The M4 figures in 11.4 item 20 were one line short (`client.py` was 104 lines, not 103), so the source was 1,235 before M5. The review of M5 added one line to `tests/kill.py` (item 18): 2,425 with the harness.
17. **Status of the done condition.** The outputs of the CI runs are not committed yet: CI has not run this workflow. Until then the results were the local runs, without Docker and without partitions. Later: the outputs of run 48225927357 (2026-12-09, commit 0172941, the M5 code) were committed under `chaos/results/`; none of its 21 runs was bad. The latest run, 48282859613 (2026-12-09, the final code commit f550f08), replaced them; none of its 21 runs was bad either ([docs/TESTING.md](docs/TESTING.md#the-outside-checker-queue-chaos)).

A review of M5 found the defects in items 18 to 20 and the weak tests in item 21. Each fix got a test that failed before it (run on the unfixed code, or for a weak test on a copy with the break planted).

18. **The adapter kept its running jobs by job id only.** A worker whose lease ran out could lease the same job again (attempt 2), and the entry of attempt 2 replaced that of attempt 1. When attempt 1 ended, the worker printed `END` for attempt 2 and acked it, before attempt 2 had done its work. This needs a job longer than the lease plus the 1 s backoff, which the study settings (300 ms jobs, 10 s lease) never make, but `--long-every` and a long `SIGSTOP` do. Built: `running` is keyed by (job id, attempt). Test: `test_a_worker_that_leases_its_own_job_again_acks_only_its_own_run` (a 1 s lease, a 2.5 s job, one worker); before the fix the job was gone 0.5 s into attempt 2. The same review also found that a server start whose first line does not match made `tests/kill.py` and the `start` helper of `tests/test_server.py` read stderr of a server that still ran, so a break of the default host hung the suite; both now kill the server first.
19. **`chaos/summary.py` passed runs that did not test what they claim.** A run whose faults failed to inject (the harness logs `FAULT_ERROR` and goes on: every local partition run) passed with `faults=0`. A run whose producer stalled on failed enqueues passed with fewer jobs, and the harness excuses duplicates of those jobs. A run with no `exit_code` file ended `summary.py` with a traceback. Built: such runs are bad (item 13), and a missing `exit_code` is a bad row. The review proposed to compare the jobs enqueued with rate × window; not built, because the producer also waits during each `docker restart`, which takes longer in a container than locally, so a correct run can enqueue fewer than planned. `ENQ_RETRY` is the harness's own sign of a failed enqueue. Test: `test_summary_fails_a_run_that_did_not_test_what_it_claims`, three cases.
20. **The workflow ran again on its own results.** `chaos/**` matched `chaos/results/**`, so committing the outputs of a run would start a new run, whose outputs differ. Built: `!chaos/results/**`. Not tested by a run: the workflow has not run. Later: the workflow first ran as run 48225927357, and committing its outputs in 1d0ca91 started no chaos run (the Actions history shows none). The latest run is 48282859613, on the final code commit f550f08.
21. **Weak tests.** Breaks planted on copies passed the short form. It now has six runs of the harness and one run without it: (a) the mix run also requires that each restart starts a server whose recovered LSN is above 0, one per `BROKER_DOWN`, and that a worker had more than one and at most `CHAOS_CONCURRENCY` jobs at once (caught now: a restart that does nothing, a restart on an empty directory, a worker that runs one job at a time); (b) a run without faults must complete each job exactly once (caught now: an ack of the wrong attempt); (c) a `term` run with 1 s jobs and no grace time must print `CANCEL` and recover each job in less than its 5 s lease (caught now: no `CANCEL`, no nack); (d) a `partition` run must count no fault (caught now: a partition that silently does nothing); (e) SIGTERM to `local_check.py` must stop its server and workers (caught now: no SIGTERM handler; before, a test that timed out left them running); (f) the planted adapter bug, as before. In `tests/test_server.py`, `serve` without `--host` must bind 127.0.0.1, and `--max-attempts 0` is refused in a subprocess with a timeout, so a broken check fails instead of hanging. Still not caught, as the review reported for breaks on copies: an enqueue key that changes between retries, a client without a timeout, a worker that leases more jobs than its slots when the jobs end together, an ack dropped after `Unknown`, a grace time that is ignored, a restart by SIGTERM instead of SIGKILL or without waiting for the old process, a missing `--max-attempts 1000` in the local check, and a changed default of `--max-attempts`. Several of these need partitions or a retried enqueue, which only CI or SIM can make.

### M6. Replication to one follower (first to cut)

Section 13.

Done when: two-node SIM with crashes, partitions and promote passes H1 to H9 and G14 over 1,000 seeds; canonical bytes match on both nodes at equal LSN; Z20 to Z22 are caught; the double-promote scenario reports `DIVERGED`; B12 is published; the consistency statement and its limits are in the README.

### 11.6 M6 as built: changed decisions and precisions

Each item says what the design said, what was built, and why. Results and commands are in docs/TESTING.md and docs/BENCHMARKS.md. The model is section 13's: one leader, one follower, roles from the command line, failover by hand. There is no consensus and no automatic election: nothing in duraq decides by itself which node leads.

The stream:

1. **The follower's hello.** Section 13 step 1: `(epoch, first_lsn and crc of its last batch)`. Built: `{"op": "follow", "epoch", "lsn", "first", "crc"}`, where `lsn` is the follower's durable LSN, and `first` and `crc` are 0 for an empty log. Frames use the wire format of 5.6 (`duraq/replica.py` lists them). Why: the leader needs the end of the follower's log, not only the start of its last batch, to tell a prefix from a log that goes further.
2. **The leader sends a batch after its own sync, not before.** Step 4 said: append locally, send, sync locally, wait for the ack. Built: the leader commits (append and sync), then sends the batch bytes exactly as it wrote them, then waits for the ack. Why: then a follower's log is always a prefix of its leader's synced log in that epoch, so the case "the follower is ahead by one batch after a leader crash" of step 3 cannot happen, and the follower never needs a wipe for it. The cost is latency: the two syncs run one after the other instead of side by side. B12 measures it.
3. **Which logs are a prefix.** Step 3 compared the epoch and the follower's last batch. Built: the leader decides whether the follower's log is a prefix of its own (`ours` in `replica.attach`): the follower's LSN is at most the leader's durable LSN, and either the epochs are equal, or the follower is one epoch behind and its LSN is below the record that began the leader's epoch (`State.epoch_lsn`). Then the follower's last batch must be the leader's batch at that LSN: the same CRC and the same last LSN. Why: comparing only the last batch is not enough. In SIM2 two histories of different epochs held a byte-identical batch at the same LSN (two ACK records of the same job id, written after a failover), and a follower streamed onto the wrong history and recovery found a log that contradicts itself (seeds 281, 327, 724 and 725 of an early version). The rule holds while each epoch has one leader, which is the rule the operator must keep (section 13, last row of the table).
4. **What a follower behind by an epoch gets.** Step 3: a lower epoch wipes and resyncs. Built: a follower one epoch behind whose log ends before the new epoch began streams from where it is; any other follower that is not a prefix gets the snapshot. `epoch_lsn` is not in the snapshot: after a compaction past the start of the epoch it is 0, and such a follower gets the snapshot too. Why: the common failover case (the old leader comes back as a follower and held nothing unacknowledged) then costs no full copy; the snapshot is always safe, only slower.
5. **A follower ahead in the same epoch is DIVERGED, not wiped.** Step 3 put it with "wipe and resync". Built: a follower whose LSN is above the leader's in the same epoch, or whose last batch differs from the leader's, gets `DIVERGED`. Why: with item 2 a follower cannot be ahead of a leader of the same epoch, unless the leader lost synced records (outside section 2) or two nodes led in one epoch. Wiping would throw away the only copy of records that may have been acknowledged.
6. **After DIVERGED only the follower stops.** Step 3: both sides stop. Built: the leader sends `{"op": "diverged"}`, prints `DIVERGED` with both positions, closes that connection and keeps running; the follower exits with code 4 and changes nothing on its disk. Why: a leader that is paired (item 9) replies to nobody without a follower anyway, so it acknowledges nothing more; one that is not paired was promoted alone and is serving by the operator's choice. The operator decides which log to keep (README).
7. **A stale leader exits.** Step 3: a leader that sees a higher epoch answers `NOT_LEADER` to everything until it is restarted as a follower. Built: it raises `Stale` and the process exits with code 3. Why: the same effect, one fewer mode in the server. Test: `test_a_promoted_node_refuses_to_follow_an_older_leader`.
8. **Catch-up.** Step 3: snapshot and segments when compacted past. Built: the leader sends the batches the follower lacks from its segments (`replica.read_from`), at most about 1 MiB unsent at a time; if a compaction removed the batch the follower needs next, the leader closes the connection, and at the next hello the follower gets a snapshot frame with the whole state (one frame, at most 2 GiB) and then the stream. The follower writes the snapshot as compaction does (temporary name, sync, rename, sync of the directory) after it has removed its own files, and recovers from it. Why: one path for every case; the snapshot is the state the leader already holds in memory.
9. **The gate and the paired mode.** Step 5: the gate is the minimum of both durable LSNs. Built: as designed, but only while the leader is **paired**, which is replicated state. The first time a follower attaches, the leader writes EPOCH(epoch, paired=1); `promote` writes EPOCH(epoch + 1, paired=0). A paired leader releases a reply only when its own sync and the follower's ack both reach the reply's gate; a paired leader with no follower attached holds every reply (step 5 and the first row of the table, as designed), except that since the review it answers `lease` with no jobs and writes nothing (item 34). The leader pairs once per iteration, after it has answered every hello (item 26). The last ack is kept across reconnects; after a snapshot it is 0 until the follower acks. A leader that never had a follower replies alone, as before M6. Why: the gate must not drop to the leader's own LSN when the follower goes away, or a reply could be sent for a record only one disk holds, and the promoted follower would lack it.
10. **Promote is a command on a stopped node.** Section 13 described promote as turning a running node into a leader. Built: `python -m duraq promote --dir DIR` on a directory no process serves (it takes the lock): it recovers DIR, appends EPOCH(epoch + 1, 0), syncs, and exits. Then the operator starts DIR with `serve`. Why: the single-threaded server has no admin channel, and a stopped node cannot serve while it changes roles. Promoting the leader to let it reply alone means stopping it first; replies it held are lost, and clients see `Unknown` and retry with the same key.
11. **A follower that is not in sync cannot be promoted.** Section 13 said promote on the follower is safe because every acknowledged record is on it. That holds only for a follower that has caught up. Built: a follower creates the file `UNSYNCED` in its directory (synced, with a sync of the directory) at every start and before it wipes or installs a snapshot, and removes it once its durable LSN reaches the leader's durable LSN at the welcome and the leader is paired. It creates it again when a leader of another epoch welcomes it, before it writes any batch of that epoch (its leader was promoted, perhaps alone, and may have replied without it; since the review, item 27). `promote` refuses a directory with `UNSYNCED` (exit 1), and `serve` without `--follow` refuses it (exit 2). Why: a follower that restarted, or is still catching up, may lack acknowledged records, and nothing else on its disk says so. Tests: `test_promote_refuses_a_follower_out_of_sync`, `test_a_follower_leaves_sync_when_its_leader_is_promoted`.
12. **A follower out of sync whose directory does not recover is wiped.** Not in section 13. Built: if `UNSYNCED` existed before the start and recovery raises `Corruption`, the follower removes its files and starts empty. A follower in sync that does not recover refuses to start (exit 1; tested since the review, item 35). Since the review a follower in sync syncs each batch alone, so a legal crash leaves it a directory that recovers (item 32). Why: a snapshot install that a crash interrupted can leave a directory that is neither the old log nor the new snapshot; such a follower holds nothing the leader lacks.
13. **What the follower runs.** As designed it answers every client request with `NOT_LEADER` and the leader's address. Built also: it does not run `tick`, so no lease expires on it; its loop only writes, syncs, applies and acks. It validates each batch with `decode_batch` at the expected LSN and drops the connection on anything a leader does not send, also a frame that does not parse (since the review, item 30). The leader repeats its welcome every second on a link with nothing else to send, and a follower that hears nothing for 3 s closes the link and connects again (item 30).
14. **`stats` does not show the follower's lag.** The table of section 13 said a slow follower is visible in `stats`. Not built. Why: kept small; the lag shows as reply latency (B12).
15. **Record and snapshot formats.** 5.4 gave EPOCH the payload `epoch u32`. Built: `epoch u32, paired u8` (`<IB`), with paired 0 or 1; an EPOCH record with a lower epoch or paired above 1 raises `Corruption`. 5.5: the reserved field at offset 10 now holds `paired` (0 or 1), and the epoch field holds the state's epoch. `tests/test_state.py` changed for this, on purpose: one of its malformed snapshots had epoch 1, which is now valid; it was replaced by one with paired 2. A record of type 7 with a short payload raises `Corruption`, so `test_contradicting_record_is_corruption` passes unchanged. 11.3 item 3 listed epoch 0 among the checks of `decode`; it now accepts any epoch.
16. **Exit codes.** `serve` exits with 3 when a follower has a higher epoch (item 7) and 4 when this follower diverged (item 6); `promote` with 1 when DIR is not in sync or does not recover, 2 when it cannot be read or another process serves it.

The tests:

17. **SIM2.** `tests/sim2.py` subclasses the simulation of `tests/sim.py`: the same clients, workers, network and faults, and two nodes with a `SimDisk` each. The follower's connection goes through the simulated network with the same delays. Faults added: crashes of the follower (also inside a write, a snapshot install and recovery), partitions of the replication link for 0.1 to 3 s (clients still reach the leader), and an operator that fails over in half the leader crashes when the follower's directory has no `UNSYNCED` and its epoch is the one the last promote printed, the rule of item 28 (stop the follower, promote its disk, also with a crash inside promote, start it as the leader on the clients' address, start the old leader as its follower), and that sometimes promotes a paired leader whose follower is away so that it replies alone. The operator never promotes both nodes. Clients reach only the node the operator names. Checks: H1 to H9 on the whole history across failovers; G5 at every start of either node; **G14** in two halves: a paired leader releases a reply only if the other node's synced records reach the reply's gate and equal its own, and a promoted node holds every record a released reply covered; at the end both nodes hold the same canonical bytes at the same LSN. Section 13 put G14 in the history checker. Built: G14 is checked by SIM2 against each node's list of synced records, because the client-side history cannot show which disk holds a record; H1 to H9 then show that no acknowledged operation was lost across a promote. The suite runs 300 seeds; the long form is `python tests/sim2.py FIRST END`.
18. **The zoo.** Z20 (the gate ignores the follower's ack) and Z21 (the follower acks before its sync) are caught by SIM2. Z22 (an older-epoch leader keeps streaming to a follower with a higher epoch, instead of exiting as stale) is caught by a scripted two-node test, `test_a_promoted_node_refuses_to_follow_an_older_leader`, not by SIM2: SIM2's operator never starts an old leader as a leader after a failover, because that breaks the rule of one leader per epoch, so the random simulation never offers the stale stream. 9.5 named the two-node SIM for all three.
19. **The double promote.** `test_promote_on_both_nodes_is_reported_as_diverged`: both nodes are promoted from the same epoch and each acknowledges a job alone; when one follows the other again, the leader reports `DIVERGED`, the follower exits, and neither wipes anything. Detection depends on the logs differing at the follower's last batch or on LSNs (item 3); two promoted nodes that wrote byte-identical batches would not be told apart, and the operator rule is what prevents it. It also needs the leader to hold the follower's last batch and the follower to have one: since the review (item 29) a follower whose last batch cannot be compared gets a snapshot, so a double promote is then not reported and the follower's writes of that epoch are replaced.
20. **KILL2.** `tests/kill2.py`: KILL with a leader and a follower as two real processes on loopback. Each cycle sends SIGKILL to one of them at random; a killed follower restarts; after a killed leader, when the follower's directory has no `UNSYNCED` within 2 s, the operator fails over the first time and then in half the cases (SIGTERM to the follower, `python -m duraq promote --dir`, then it serves on the leader's port, and the old directory starts as its follower). After the drain the checker judges the history, and both directories must hold the same canonical state at the same LSN. Process crash only, as KILL. `tests/kill.py` changed only to let `kill2.py` reuse it: the kill step and the stop are methods, and the server snippet takes an optional `--follow` address; `tests/test_kill.py` is unchanged.
21. **What the tests do not cover.** A partition between the clients and the leader in SIM2 (only the replication link is cut); a half-open link, a closed client connection with held replies and two hellos in one iteration in SIM2 (unit tests only, item 36); a split brain in which the old leader keeps serving clients after a failover (the operator rule; README); two machines with their own drives; real power loss.

The rest:

22. **`Wal.write`.** New: the follower appends and syncs bytes that are already batches, and sets its LSNs. `Engine.commit` is now `Wal.commit` followed by `Engine.maintain` (roll and compaction), which the follower calls after it applied a write. `Server(..., leader=ADDRESS)` is the follower's server; `leader` is keyword-only so that the M4 test that replaces `Server.__init__.__defaults__` still works.
23. **What was cut first.** 15 said replication is first to cut if the line budget is passed. It was built anyway, as milestone M6, and the budget was raised instead (item 24).
24. **Line budget.** The limit of 1.2 rises from under 2,500 to under 3,400 lines. `replica.py` is 250 lines (250 planned), and M6 added about 170 lines to `server.py`, `__main__.py`, `engine.py`, `state.py` and `wal.py`: the source is 1,660 lines, under its own budget of about 1,700. The harness grew by `tests/sim2.py` (403) and `tests/kill2.py` (98), `tests/kill.py` by 7 lines, `tests/zoo.py` by 12 (Z20 to Z22) and `tests/sim.py` by 1: 1,705, from 1,184. Deletions were looked for first; the new code has no option or mode nobody uses, and the second simulation reuses the first instead of copying it. Together 3,365. After the review (items 26 to 36): source 1,680 (`replica.py` 255, `server.py` 318, `__main__.py` 158, `recovery.py` 112), harness 1,712 (`tests/kill2.py` 105), together 3,392; the limit stays under 3,400.
25. **Breaks outside the zoo.** Outside the zoo, eight one-line breaks of the M6 code were planted on copies with a script outside the project, and `tests/test_replica.py` and `tests/test_sim2.py` were run on each: no `UNSYNCED` when the leader was promoted alone; no epoch-start check for a follower one epoch behind; in sync without the leader being paired; the last ack kept across a snapshot; no `UNSYNCED` at a follower's start; a leader that never pairs; the follower applies before it syncs; no CRC comparison at the hello. Each made a test fail. The first passed at first; `test_a_follower_leaves_sync_when_its_leader_is_promoted` was added for it.

A review of M6 found the defects in items 26 to 34 and the weak tests in item 35. Each fix got a test that failed before it, on the unfixed code; for a weak test, on a copy with the break planted (`tests/test_replica.py` unless named).

26. **Two hellos in one leader iteration.** `attach` wrote EPOCH(paired=1) in memory at the first hello; a second hello in the same iteration got a snapshot encoded from that memory, with paired 1 at a durable LSN that does not hold the record. The follower called itself in sync; a leader crash before its next commit left the leader unpaired, replying alone, and `promote` on the follower was accepted and lost those replies. Built: `lead` pairs once, after every hello is answered, so the record is committed in the next iteration before any later attach. Test: `test_two_hellos_in_one_iteration_send_no_unsynced_pairing`.
27. **A crash window before `UNSYNCED`.** The follower created `UNSYNCED` after it had synced and applied the batch that holds its leader's EPOCH(paired=0). A crash between the two left a directory at the new epoch, without `UNSYNCED`, that lacked a job the leader acknowledged alone (4 of 25 crash states). Built: a welcome from a leader of another epoch creates `UNSYNCED` before any batch is written (item 11). Test: `test_the_follower_leaves_sync_before_it_writes_a_newer_epoch`, every crash state of that receive.
28. **A follower one epoch behind is promoted.** Not fixable on the follower alone: a follower whose link was cut while its leader was promoted alone (README, "Failover by hand") has no `UNSYNCED` and does not know it is behind, and promoting it loses every reply its leader sent alone. SIM2 avoided the case only because its operator also required the follower's epoch to equal the last promote's, a rule the README did not state; without it, on the fixed code, 14 of seeds 0 to 299 failed (`python tests/sim2.py 0 300` on a copy with the epoch condition removed): 12 promoted a node that lacked records a reply had covered, and 2 ended in `DIVERGED`. Built: `inspect` prints the epoch and the paired flag in its verify line, and `promote` prints the epoch it started from. The rule is stated in the README, in G14 and in section 13: promote only a follower without `UNSYNCED` whose epoch is the one the last promote printed (or, when it can be read, the dead leader's). SIM2's operator now checks only these two things, as a real operator can. `tests/test_inspect.py` changed for this, on purpose: its pinned verify line now has `epoch 0, paired 0`. Test: `test_inspect_and_promote_print_the_epoch`.
29. **A last batch that cannot be compared.** If the leader had compacted exactly at the follower's last LSN, or the follower's log ended with its snapshot (after a compaction or an install), the leader compared nothing and streamed, so after a double promote the follower mixed two histories and could call itself in sync. Built: a follower with records whose last batch the leader cannot compare gets a snapshot. It costs one copy after a follower restart that follows a compaction. The DIVERGED check also lost a clause that never changed the outcome: the batch CRC covers `count` and `first_lsn`, so equal CRCs mean equal last LSNs. Test: `test_a_follower_whose_last_batch_cannot_be_compared_gets_a_snapshot`, both cases.
30. **A half-open link and a bad frame.** A follower that lost its leader's FIN (a power loss of the leader's host, a long partition) never connected again, so a restarted paired leader held every write. A frame whose header is not JSON raised `FrameError`, which the follower did not catch, and the process ended with a traceback. Built: a heartbeat (item 13): the leader repeats its welcome every `BEAT_MS` (1 s) on a link with nothing to send, the follower notes when it last received bytes, and its loop closes a link that was silent for 3 s and connects again; `FrameError` is caught like `ValueError`. A repeated welcome only moves the follower's target to what it already holds. Tests: `test_the_leader_sends_a_heartbeat_on_an_idle_link`, `test_a_follower_reconnects_after_silence_and_drops_bad_frames` (a real socket on 127.0.0.1). The review's script for this case (two `serve` processes and a relay that stops passing bytes, outside the project) was run again on the fixed code: the follower opened a second connection, and the restarted leader answered an enqueue (`('OK', 3)`).
31. **Closed connections with held replies.** The stall timer of a closed client connection whose replies were held and that had nothing unsent was renewed on every loop, so while the follower was away every client retry kept a descriptor until `MAX_CONNS` refused the returning follower. Built: held replies do not renew the timer, so such a connection is dropped after `STALL_MS` (10 s); its client has already seen `Unknown`. Test: `test_a_closed_connection_with_held_replies_is_dropped_after_the_stall_time`. The review's script for this case (45 clients that time out while the follower is down, outside the project) was run again on the fixed code: the follower returned, its leader answered (`('OK', 39)`), and the follower had no `UNSYNCED`.
32. **One sync per batch on a follower in sync.** A catch-up joined several leader batches into one append and one sync. Garbage in an earlier batch of that append before an intact later one is a legal crash state (2.1), and recovery calls it corruption (7.1 step 7): a follower in sync then refused to start (2 of 30 crash states). Built: a follower in sync writes and syncs each batch alone; one out of sync still joins them, because a refused start of such a follower wipes it (item 12). B12 measures the cost. Test: `test_a_synced_follower_writes_each_batch_alone`, every crash state of a catch-up.
33. **Recovery read unsynced bytes as durable** (from M3). A killed process keeps the page cache, and recovery took an appended but unsynced batch, or an unsynced directory entry of a new segment, as durable. A retried enqueue then got `DUP` for a record that a power loss of the leader could still remove; in a pair, the leader came back below its follower and the next attach reported `DIVERGED` after legal crashes. Built: 7.1 steps 1 and 10 sync the directory and the last segment at every start. Two pinned crash-state counts changed on purpose, because recovery now has two more disk operations to crash at: the standard CE workload from 2,407 to 3,070 states inside recovery and from 580 to 581 after workload operations (the workload's own first recovery), the compaction workload from 1,636 to 2,416 and from 403 to 404. SIM and SIM2 count a recovery as a repair when it does more than its two syncs. Z3 now removes only the truncate of step 7, since the sync after it is the sync of step 10; the gap of 11.3 item 15 is closed by that sync. B4 was rerun after this change, and again on the final code commit f550f08 (`bench/results/b4-2026-12-09T103640.json`); its open runs in sync mode `full`, so its times include the two new syncs. Test: `tests/test_recovery.py::test_recovery_syncs_what_a_process_crash_left_unsynced`.
34. **Leases while the follower is away.** A paired leader without its follower wrote each lease and held its reply, so a worker that kept asking used up every attempt of the ready jobs, and they went dead with no worker having seen them. Built: such a leader answers `lease` with no jobs and writes nothing. Test: `test_a_paired_leader_without_its_follower_leases_nothing`.
35. **Weak tests.** One-line breaks on copies that the suite passed, or that made it hang; each now fails a test: a snapshot install that acks before its sync (`test_a_snapshot_install_acks_nothing_before_its_sync`); a follower ahead in the same epoch wiped instead of `DIVERGED` (`test_a_follower_ahead_in_the_same_epoch_is_diverged_not_wiped`); a follower in sync that does not recover is wiped (`test_a_follower_in_sync_that_does_not_recover_refuses_to_start`); a batch frame with trailing bytes accepted (a new case in `test_the_follower_refuses_bytes_a_leader_does_not_send`); the epoch rule widened to any older epoch (`test_a_follower_two_epochs_behind_gets_a_snapshot`); `batches` skipping the segment that ends at the follower's LSN (`test_a_follower_whose_last_batch_ends_a_sealed_segment_streams`). `test_promote_refuses_a_follower_out_of_sync` runs `serve` in a subprocess with a timeout, so a broken refusal fails instead of serving inside pytest; it also checks that `--follow` without `HOST:PORT` exits with 2 (it raised `ValueError` with exit 1, which means "recovery refuses"). In `tests/kill.py`, `until_definite` stops once the round stops, so a failed drain ends the round instead of hanging. KILL2 failed with no failover in 3 of 14 runs in the review: its kill decisions drew from the generator that the client threads also use. Built: KILL2 has its own generator for them, waits up to 2 s for `UNSYNCED` to go, fails over at the first chance and then in half the cases, and checks before each kill that the follower process still runs.
36. **The catch-up read, and what was not done.** (a) While a follower lags, each call of `pump` reads the segment that holds the next LSN and checks every batch from its start (`read_from`), and `read_from` also summed the sizes of all batches taken so far after each one, which is quadratic. Measured on a 16 MiB segment of 243,148 one-record batches (`RealDisk` in mode `none`, Python 3.14.0, a script outside the project): one call took 842 ms from LSN 1 and 116 ms near the end. Built: a running count of the bytes, so the same calls take 10 ms and 111 ms. The read from the start of the segment is left: keeping the stream position would remove it, but adds state for a case that costs at most about a tenth of a second of the loop per call. It is a known limit ([docs/OPERATIONS.md](docs/OPERATIONS.md#a-leader-and-a-follower)). (b) SIM2 does not model a client connection closed while its replies are held, a half-open link, or a second hello before the leader runs; items 26, 30 and 31 are tested by the unit tests named there instead, which is cheaper in lines than a second network model.

Changes after M6, in commit f550f08 ([CHANGELOG.md](CHANGELOG.md), "Unreleased"):

37. **A silent follower counts as missing.** Item 34 covered only a leader with no follower attached. Built: a paired leader whose follower has not acked for 3 × `BEAT_MS` (3 s) also answers `lease` with no jobs (`silent_at` in `server.py`).
38. **A follower in sync acks at each welcome.** The follower sends its durable LSN when the leader welcomes it, but only while it is in sync: a follower that is not in sync may hold the tail of an older epoch.
39. **A second follower is refused.** While the first follower acks, the leader closes the link of a second one at its hello; the second stays `UNSYNCED`. Why: a second follower would displace the first, which may then lack acknowledged writes.
40. **`UNSYNCED` after recovery.** A follower now creates `UNSYNCED` at start once recovery has succeeded, so a follower in sync whose directory does not recover refuses again at a second start (item 11).
41. **The hello's CRC field must fit 32 bits**; a larger value is refused like any bad hello frame.
42. **The command line.** `inspect` takes `--dir`, like `serve` and `promote`. A `DIR` that is not a directory exits with 2 and `duraq: DIR does not exist or is not a directory`; a port outside 0 to 65535 exits with 2 instead of a traceback. Every message starts with `duraq:`, `DIVERGED` is printed on stderr, exit 70 is described as an I/O error, and `--help` lists the exit codes. `inspect` describes the file `LOCK`.
43. **A follower says what its link does**: one line on stderr when it changes, `in sync with the leader`, `the leader closed the link`, `cannot reach the leader: ...` or `bad frame from the leader: ...`.
44. **A follower's server uses the engine of a snapshot install.** After installing a snapshot the follower builds a new engine, and its server now uses it.
45. **Recovery messages.** A gap between the snapshot and the first segment is reported as `gap: no snapshot or segment holds LSN N`.
46. **`client.Unknown`** has a readable message and can be pickled, so a process pool can send it back from a worker.
47. **The line limit rises again, from under 3,400 to under 3,450.** The fixes of items 37 to 46 and an exit status for `tests/zoo.py` added about 20 lines. The other choice was to drop the `Disk` interface of 4.3 to make room; the interface stayed.
48. **Benchmarks and packaging.** `bench/sqlite_engine.py` runs under the M6 server loop again (B10 was measured with this change); `tests/test_bench_smoke.py` runs every benchmark script at its smallest size; `DURAQ_BENCH_RESULTS` names another results directory; `server_bench.py` takes `--clients`, `--shares` and `--preload`; `pyproject.toml` describes replication, has a `test` dependency group and leaves test and benchmark outputs out of the source package. Line budget after items 37 to 48 (`python3 tools/line_budget.py`): source 1,699, harness 1,715, together 3,414, under the limit of 3,450.
49. **An old tail can be as long as the new log.** After a failover the returning leader may have unacknowledged writes. With the old pairing and an equal or greater LSN it could remove `UNSYNCED` as soon as the new leader welcomed it, before receiving the snapshot. The follower now also checks the epoch of that welcome. The operator must still check the epoch before promotion because a disconnected follower cannot know about a promotion elsewhere.
50. **Time on the link.** A backward adjustment of wall time could stall heartbeats and let the leader grant leases to workers whose replies would then wait for a silent follower. A forward jump could cause the leader to treat a live follower as silent. Both nodes now use monotonic time for the link (7.6).
51. **Catch-up within a segment (item 36).** The leader keeps the segment name, next LSN and byte offset for one connection. It checks the current segment list on each read and resumes only at that exact LSN in that segment. Appends leave the prefix intact. New batches still pass the same LSN and checksum checks. A missing batch after compaction still forces a reconnect. At reconnect the follower keeps only the last batch of its scan to form its hello. Both nodes still read whole segment files.

---

## 12. The outside checker: queue-chaos

The checker is `github.com/biplabku/queue-chaos`. It is independent of this project, which is its value here. It is a small project, so its verdict is an outside opinion, not an authority.

What its README, quick-start and `chaos.py` say, as read on 2026-12-08 (to be re-read as the first step of M5):

- An adapter is an executable called as `adapter enqueue <start> <end> <work_ms>` and `adapter work <worker_id>`.
- Workers print `START|END|CANCEL job_id worker_id unix_ms` on standard output.
- Environment: `CHAOS_URL`, `CHAOS_CONCURRENCY`, `CHAOS_STUCK_MS`, `CHAOS_GRACE_MS`.
- The harness starts the broker itself as a Docker container, chosen from a fixed table of backends. No option for a custom backend is documented.
- Failing verdicts: `lost`, `concurrent`, `dup_unexplained`. Lease overlap and explained redeliveries are reported, not failed.

Plan:

1. A `Dockerfile` that runs `python -m duraq serve --dir /data --port 7711`.
2. Ask upstream for a generic "custom image and port" option, or for a `duraq` entry in the backend table. Until that exists, carry a patch of a few lines against a pinned commit and say so next to the results.
3. An adapter of about 60 lines using the duraq client:
   - `enqueue` uses `key = str(job_id)`, so harness retries cannot create a second job;
   - `work` leases with `lease_ms = CHAOS_STUCK_MS`, prints `START`, sleeps, prints `END`, then acks;
   - on SIGTERM it nacks jobs in flight and prints `CANCEL` within `CHAOS_GRACE_MS`;
   - `max_attempts` is set high, because the checker counts a dead-lettered job as lost.
4. Faults to run: `none`, `kill`, `term`, `pause`, `broker-restart`, `partition`, `mix`, several seeds each. Faults tied to specific backends (disk full, clock skew, command hold) do not apply.
5. Pass condition: `lost=0 concurrent=0 dup_unexplained=0` on every seed.
6. It runs in a GitHub Actions Ubuntu job only. It needs Docker, which the development laptop does not use.

Limits to print next to the results:

- A container restart is a process stop. The page cache survives. The checker cannot find a missing sync.
- In the container the server runs on Linux, so `F_FULLFSYNC` is not used there.
- The checker therefore judges leases, redelivery, reconnection and recovery logic. Durability under power loss rests on crash enumeration alone.

If the harness cannot be pointed at duraq within one sitting, this milestone is cut and the README says so.

---

## 13. Replication (M6; as designed; what was built differs in places, see 11.6)

**Model.** One leader, one follower. Roles come from the command line: `serve` or `serve --follow HOST:PORT`. The follower serves no client requests; it answers `NOT_LEADER` with the leader's address.

**Consistency statement.** "Acknowledged operations are on both nodes' disks. All requests go to the leader. Failover is a manual command. There is no automatic election."

**Stream.**

1. The follower connects with `(epoch, first_lsn and crc of its last batch)`.
2. The leader finds its own batch at that LSN with `scan_segment` and compares.
3. Outcomes:
   - same epoch, same batch: stream from the next batch;
   - follower epoch lower, or follower ahead of the leader in the same epoch, or the leader has compacted past that LSN: the follower wipes its directory and receives the snapshot and segments (as built: a follower one epoch behind whose log ends before the new epoch streams, 11.6 item 4; a follower ahead in the same epoch is `DIVERGED`, 11.6 item 5). A follower can be ahead by one batch when the leader crashed after sending and before its own sync. That batch was never acknowledged, because a reply needs both syncs;
   - same epoch, the follower's LSN exists on the leader, but the batch differs: `DIVERGED`. Both sides stop. The operator decides (as built: only the follower stops, 11.6 item 6);
   - follower epoch higher: the leader is stale. It answers `NOT_LEADER` to everything and must be restarted as a follower (as built: it exits with 3, 11.6 item 7).
4. Per commit the leader does: `disk.append` locally, send the batch bytes, `disk.sync` locally, wait for the follower's ack (as built: the leader sends a batch after its own sync, 11.6 item 2). The follower validates the batch with `decode_batch`, appends, syncs, applies, and replies with its `durable_lsn`.
5. The reply gate becomes `min(leader durable_lsn, follower durable_lsn)` (as built: only on a paired leader, 11.6 item 9).

**Promote.** `python -m duraq promote` on a node appends EPOCH(e+1), commits it locally, and from then on the node is a leader that replies alone, until a follower connects. Run on the follower, this is failover (as built: only on a follower without `UNSYNCED` whose epoch is the one the last promote printed, 11.6 items 11 and 28): it is safe without contacting the old leader, because every acknowledged record of epoch e is on the follower, and the old leader cannot acknowledge anything without it. Run on the leader, it lets the queue continue while the follower is gone. As built (11.6 items 11 and 28) that holds only for a follower without `UNSYNCED` whose epoch is e, the epoch of the last promote: a follower cut off while its leader was promoted alone is one epoch behind, does not know it, and lacks every reply its leader sent alone.

| Failure | Behaviour |
|---|---|
| Follower crash or partition | The leader's replies stall. The operator restores the follower or runs `promote` on the leader |
| Leader crash | Clients get errors until the operator runs `promote` on the follower. An unacknowledged last batch may or may not survive |
| Slow follower | Leader latency follows it. Visible in `stats` (not built, 11.6 item 14) |
| Old leader returns after a promote | Its epoch is lower. Started with `--follow`, it wipes and resyncs (as built: it streams if its log is a prefix, 11.6 item 4) |
| The operator runs `promote` on both nodes in the same epoch | Two histories. Not prevented. Detected as `DIVERGED` at first contact when the logs differ and the leader still holds the follower's last batch; otherwise the follower gets a snapshot and its own writes of that epoch are lost (11.6 item 29). This is one of the two rules the operator must keep, and the README says so; the other is the epoch check before a failover (11.6 item 28) |
| Damage on one node | `inspect` finds it. Reseed from the other node |

---

## 14. Prior art used

What was taken from where. Statements about other systems are limited to what these pages say.

- **SQLite, "Atomic Commit In SQLite"** (sqlite.org/atomiccommit.html). File size may change before content; sector writes are not assumed atomic; the directory is synced after creating a journal; full sync on macOS. Used for the crash model and D2, D16.
- **Apple `fsync(2)` manual page.** `fsync` does not force the drive to write; `F_FULLFSYNC` does. Used for D2.
- **FoundationDB testing documentation** (apple.github.io/foundationdb/testing.html). Deterministic simulation in one process with simulated disk, network and time. `tests/sim.py` is a much smaller version of that idea.
- **TigerBeetle safety documentation** (docs.tigerbeetle.com/concepts/safety). Checksummed, hash-chained data; storage faults that this project puts out of scope; the difficulty of handling a failed sync. Used for D4 (the chain was considered and rejected), D14 and the out-of-scope list.
- **Amazon SQS visibility timeout documentation.** The lease-with-timeout model, redelivery inside at-least-once, dead-letter queues. Used for G7 to G10.
- **queue-chaos** README, quick-start and `chaos.py`. Used for section 12 and checker rule H9.

---

## 15. Risks and cuts

| Risk | Sign | Action |
|---|---|---|
| The simulated disk shares its author's blind spots. A wrong model hides the same bug in the log | Cannot be seen on this laptop | The model is a published table (2.1). DIFF checks the no-crash half. Docs never say "crash-safe" without "under the simulated model". Outside review is invited |
| `F_FULLFSYNC` is refused on a directory descriptor | B0 reports an error | Use `fsync` on the directory and say so |
| Requests cannot be read during a sync, so clients time out under load | B3: batch size or latency grows without bound | Revisit D1 |
| The snapshot pause is too long | B5 above the client timeout at `max_bytes` | Lower `max_bytes` and say so. Then the D13 fallback |
| The simulator is too slow for enough seeds | B8 under about 10,000 events per second | Shrink workloads; run long seed lists at night. Cut seed count before cutting checks |
| CE is too slow for every commit | Full run over a few minutes | Full enumeration at night; seeded sample per commit |
| queue-chaos cannot drive a broker it did not start | Step 2 of section 12 fails | Pinned patch; otherwise cut M5 and say so |
| Python speed makes the numbers look weak | Under about 1,000 enqueues per second at high concurrency | Publish them with the sync ceiling explained. The claim is correctness evidence, not speed |
| Line budget passed | The CI line count goes over 2,500 (3,450 since M6, 11.6 items 24 and 47) | Cut in this order: replication (M6), DROP and the dead-list operations, `stats`, `inspect` |
| M2 takes too long | It runs far past its plan | Publish M2 with fewer seeds and the checker rules that are done; list the rest as open |
| Replication does not converge | M6 not passing its done condition | Ship M1 to M5 as the project. Keep section 13 as a design with its simulation plan |
