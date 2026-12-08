# duraq

duraq is a single-node durable job queue in Python, standard library only, that owns its storage. The storage engine and the queue core are built; the network server is not yet. The design is in [DESIGN.md](DESIGN.md).

## Status

Milestones M1 to M3 are built. M1 is the write-ahead log, its recovery, a simulated disk with a written power-loss model, a test that crashes the log after every disk operation, and a set of planted bugs that the tests must catch. M2 is the queue state machine and its policy, in process: jobs, leases, acks, retries with backoff, dead letters, idempotency keys, a seeded simulation of clients, workers and server crashes, and a history checker. M3 bounds the log: segment roll, snapshots, compaction, recovery from a snapshot and several segments, and `python -m duraq inspect DIR`.

There is no server, no client and no network yet. The queue runs only inside a Python process, driven by tests and benchmarks. Those are milestones M4 to M6 and are planned only.

Where the code differs from DESIGN.md, DESIGN.md sections 11.1 (M1), 11.2 (M2) and 11.3 (M3) list each change.

## What is built

| File | Contents | Lines |
|---|---|---|
| `duraq/disk.py` | `Disk` interface; `RealDisk`. Sync mode `full` uses `F_FULLFSYNC` on macOS and `os.fsync` elsewhere. Modes `fsync` and `none` exist for benchmarks only. Each file stays open from its first write until `unlink` or `close`, and is synced through that descriptor. `rename` keeps the descriptor | 99 |
| `duraq/wal.py` | Segment header and batch format, `scan_segment`, `Wal` (`append` copies and buffers; `commit` is one batch, one append, one sync; `roll` starts a new segment; after a failed commit or roll every later commit raises). The `Wal` counts the bytes of the segments and of the last snapshot | 178 |
| `duraq/recovery.py` | `recover(disk, apply, load)`: all ten steps of DESIGN.md 7.1 (newest snapshot, segments it covers removed, gaps refused, torn tail truncated after every check passed, corruption refused). Only exact duraq file names count; any other file in the directory is left alone. `compact`: write a snapshot, then remove what it covers | 110 |
| `duraq/state.py` | `Job`, `State.apply` for the six record types (a record that contradicts the state raises `Corruption`), the window of 65,536 completed keys, `State.encode` and `State.decode` in the snapshot format (canonical: bytes that `decode` accepts encode back to themselves) | 149 |
| `duraq/engine.py` | `Engine`: enqueue with idempotency key, lease with a deadline, ack, nack, expiry in `tick(now)`, backoff, dead letters, `dead_list`, `dead_drop`, `stats`, admission limits. `segment_bytes` must be above 24, the segment header. `commit` rolls the segment when it reaches `segment_bytes` (16 MiB) and compacts when the sealed segments reach `max(segment_bytes, 2 × snapshot)`. Every method returns `(reply, gate_lsn)`. `open_engine(disk, cfg)` recovers the directory into a new state | 163 |
| `duraq/__main__.py` | `python -m duraq inspect DIR`: list each file with its LSN range, run recovery on a copy, print the counts and the SHA-256 of the canonical state. Exits 1 if recovery would refuse to start. `DIR` is not changed | 78 |
| `tests/simdisk.py` | `SimDisk` and the crash model | 193 |
| `tests/crashenum.py` | `enumerate_crashes` and the standard workload | 77 |
| `tests/zoo.py` | The planted bugs and their runner | 129 |
| `tests/sim.py` | The seeded simulation: scheduler, simulated clock, actors, server crashes, small segments, a count of each fault | 287 |
| `tests/checker.py` | The history checker, rules H1 to H9 | 148 |

The engine reads no clock: time is an argument. `state.py`, `engine.py`, `wal.py` and `recovery.py` import only `struct`, `zlib`, `heapq`, `collections`, `dataclasses`, `typing` and each other. They build no sets and call no `id()`, `hash()`, `open()`, `__import__()`, `eval()` or `exec()`. A test checks this with an allowlist of imports.

A reply must not be sent before the records it was computed from are durable. Each engine method returns the LSN of the last record written so far, and the caller holds the reply until `wal.durable_lsn` reaches it. This covers every reply, including `lease`, `DUP`, `STALE` and `BUSY`. So far the callers are the tests; the server that does the same is M4.

## Guarantees that hold now

Each holds in process, with the engine driven by the tests, under the simulated disk model below. Durability is not tested against real power loss.

| # | Guarantee (DESIGN.md section 3) | Shown by |
|---|---|---|
| G1, G2 | A job whose enqueue was answered survives every crash; an acked job is never leased again | CE over a queue workload; SIM with H1 and H3 |
| G3, G4 | Prefix recovery; corruption is reported, with the limits listed below. Covers the snapshot and sealed segments | CE, FLIP, CODEC, `State.decode` tests |
| G5 | Replaying the log gives the live canonical bytes, and the snapshot plus the records after it gives the same bytes as a full replay | PROP; CE over roll and compaction; SIM at every restart |
| G6 | A crash at any disk operation of recovery, roll or compaction, then recovery, keeps G1 to G5 | CE over the log (with crashes inside recovery) and over roll and compaction (also inside recovery) |
| G7 to G11 | One lease at a time, fencing by attempt number, at-least-once, bounded attempts and backoff, idempotent enqueue, also across compaction | SIM with H2 and H4 to H9 and small segments; PROP; unit tests |
| G12 | Admission: over a limit `enqueue` returns `BUSY` and writes nothing; the limits hold after every command; a full queue still drains | PROP; SIM "full queue drains" (`max_jobs` 2, 100 seeds) |
| G13 | The same seed gives a byte-identical history under a different `PYTHONHASHSEED` | DET |

G10 and G12 hold for a fixed configuration. If `max_attempts` is lowered across a restart, a job that already has that many attempts gets one more lease and is then dead. If a limit is lowered below the live count, the count stays above it until it drains (DESIGN.md G10, G12). G14 is M6.

The log is bounded by compaction, not by admission. After every commit returns, the segment files hold fewer than `max(segment_bytes, 2 × snapshot bytes) + segment_bytes` bytes. PROP checks this after every command. A crash inside a roll or a compaction can leave the log above the bound until the next roll compacts it. The snapshot is bounded by `max_jobs`, `max_bytes` and the key window. There is no `BUSY` for log size (DESIGN.md 11.3 item 13).

A batch is the unit of write, sync and recovery. Recovery decides between a torn write and corruption with one question: is there a valid batch after the first invalid one? If not, the invalid tail is a torn write and is truncated. If so, recovery refuses to start and names the file and byte offset. Damage with no intact batch after it cannot be told from a torn write and is truncated without a report. That covers damage inside the last batch, and damage that starts earlier and reaches the last batch: every batch from the first damaged one is lost (DESIGN.md G4). The bit-flip test checks single bit flips only.

## The crash model

Durability is tested against this model only. **Real power loss is untested.** It cannot be produced on the development laptop, and killing a process does not lose the page cache, so a kill test could not find a missing sync either. Power loss, sync errors and bit flips are simulated only.

After a crash, `SimDisk.crash_states()` yields these disks, at a fixed set of cut points:

- Bytes covered by a sync that returned are intact.
- Each file's operations since its last sync (appends and truncates) are pending. Any prefix of them survives, from none to all.
- The next pending append may be cut at byte 1, 23, 24, 25, half, length - 1, and at the first and last 512-byte file boundary inside it. The missing part is absent, zeros, or seeded garbage.
- The full append with its first, middle or last 512-byte sector replaced by garbage.
- An earlier pending append replaced by garbage while the later operations are kept. The log itself never has two pending operations on one file, so only `tests/test_simdisk.py` reaches this case and the prefixes of several operations.
- Create, unlink and rename are durable only after `sync_dir`. Any prefix of the unsynced directory operations survives, in issue order, combined with every file variant above. Syncing a file does not make its directory entry durable. A rename moves the file object, so a later unlink of the old name does nothing to it.
- SimDisk never leaves a renamed file under both names; some file systems may (the macOS rename(2) page promises only that the new name exists). In duraq that state is a snapshot under its `.tmp` and its final name, and recovery deletes the `.tmp`. A unit test builds that state by hand.
- In subset mode (`crash_states(subsets=True)`), every subset of the unsynced directory operations survives, not only prefixes. This is part of the model, and G6 depends on it. CE over roll and compaction uses it: with prefixes only, an unlink that survived implies the rename before it survived too.
- A sync that returns an error drops that file's pending operations. Linux ext4 does not do this: the failed pages stay readable. So `Wal` refuses every commit after a failed one, and a test checks that directly.
- `crash_random(rng)` samples one disk in which a random subset of the directory operations survived.

Out of scope: a drive that reports a flush it did not do, misdirected writes, damage that keeps a valid CRC-32. Garbage is assumed never to form a segment header or a batch whose CRC matches. A stale valid batch from an old file counts as an old block reappearing, which is out of scope.

Known limits of recovery (DESIGN.md 7.1):

- A torn last batch whose payload contains a complete valid batch with a high enough LSN makes recovery refuse to start. No data is lost. Any payload that contains a copy of such a batch is enough, for example a job that carries a copy of another queue's log. Crash enumeration produces this state when such a payload is in the workload.
- The search for a valid batch after an invalid one is quadratic in the size of a crafted torn tail: 12.58 s for a 4095 KiB tail of fake batch headers (command in DESIGN.md 7.1).

## Tests

All tests run with `uv run --with pytest --with hypothesis pytest -q`. On 2026-12-08 the suite printed `187 passed` on Python 3.10.4 (53.6 s) and 3.14.0 (28.4 s) with `PYTHONHASHSEED=987654`, on a busy macOS machine; CI runs it on Ubuntu and macOS with Python 3.10, 3.14 and 3.15. That includes the zoo. The 120 tests of M1 and M2 are unchanged, except that the pinned DET hashes changed on purpose (DESIGN.md 11.3 item 17) and the pinned crash-state count of the standard CE workload changed with a recovery fix (11.3 item 24).

| Kind | File | What it checks |
|---|---|---|
| CE | `tests/test_crash_wal.py` | Crash after every disk operation of the workload, check every crash state, and crash again after every operation of the recovery of each state. Invariants I1 to I5 of DESIGN.md 9.2 |
| FLIP | `tests/test_flip.py` | Flip every bit of a small synced log. Header or a non-last batch: `Corruption` at that batch's offset. Last batch: truncated. M3: every bit of a directory with a snapshot, a sealed segment and an active segment. A snapshot flip is refused at offset 0 or 48, a sealed segment flip at the batch it hits |
| FAULT | `tests/test_fault.py` | Make each sync fail in turn. The workload must stop with `OSError`, nothing after the failed sync is acknowledged, every acknowledged record survives every crash state. A commit after a failed one raises |
| CODEC | `tests/test_codec.py` | Header and batch round trips, single bit flips rejected, the validity rules of DESIGN.md 5.2 and 5.3, the 4 MiB limit of `Wal.append` on both sides, scanning arbitrary bytes never raises |
| DIFF | `tests/test_realdisk.py` | Random operation sequences, with rename, give the same bytes, names and errors on `RealDisk` and `SimDisk`. A rename keeps the open descriptor and closes the one of a file it replaces. Spy tests: which sync call `RealDisk` makes in each mode and which file it reaches; the file stays open from write to sync. Short writes, unknown sync mode, a log reopened by a new `RealDisk` is appended at its end, a `RealDisk` used after `close` |
| Recovery | `tests/test_recovery.py` | A gap in LSNs, a header that names another LSN, a leftover `*.tmp` file, a full 4 MiB batch, both sides of the LSN test in the later-batch search, a payload buffer changed after `append`. M3: the newest snapshot wins and the files it covers go, a snapshot with no segment, a snapshot whose name does not match its LSN, gaps and overlaps between snapshot and segments, a log that ends before the snapshot (also by one record), a torn tail in a sealed segment, short segment files, a roll with records pending, the unlink of a torn new segment is synced before a later roll, a refused directory keeps its bytes, files with other names (a backup `seg-...log~`, `notes.tmp`) are left alone, a snapshot under both its `.tmp` and its final name |
| CE compaction | `tests/test_crash_compact.py` | A queue workload with 120-byte segments: four rolls, two compactions after a roll and one in the middle of a segment. Crash after every disk operation, with every subset of the unsynced directory operations; then crash inside the recovery of each state. Each state: every reply sent is in the recovered state (G1, G2); snapshot plus suffix equals a full replay (G5); a second recovery changes nothing; continuing and restarting gives the same state |
| Snapshot | `tests/test_state.py` | `encode` then `decode` round trips (hypothesis), keys rebuilt as `apply` builds them, every bit flip and every cut refused, 15 malformed snapshots refused (13 with correct CRCs: wrong header fields or bodies `encode` cannot write; 2 shorter than a header), more done entries than the key window refused, arbitrary bytes raise only `Corruption` |
| Inspect | `tests/test_inspect.py` | The listing and verdict for a directory with a snapshot and two segments; a torn tail is reported and not truncated; a flipped bit exits 1 with the file and offset; a damaged snapshot and a damaged segment header are named; a backup file is listed as not a duraq file; `python -m duraq` in a subprocess |
| Model | `tests/test_simdisk.py` | Each kind of state in the crash model above is produced, including rename and subset mode, and rename and unlink act by file identity, not by name; `flip` damages the synced bytes |
| Power loss | `tests/test_powerloss.py` | 20,000 seeded random workloads on a second implementation of the crash model that shares no code with `SimDisk`: the power is cut at a random disk operation, also inside recovery, up to five times per seed. Every record whose commit returned comes back, in order and unchanged, and no other record appears |
| State | `tests/test_state.py` | Each record type; each requirement of DESIGN.md 5.4 raises `Corruption`; the key window; the canonical bytes |
| Engine | `tests/test_engine.py` | `segment_bytes` above 24, gates, backoff, `BAD_REQUEST`, `BUSY`, `DUP` (also before `BUSY` when full, and for the key of an acked or dropped job), `STALE`, `GONE`, `OK(dead)` on the last attempt, expiry, dead letters, `max_leased`, the reason byte in RETRY and DEAD records, heaps rebuilt after recovery and when mostly stale, a write that raises inside `lease` or `tick` leaves the job leasable or expirable |
| PROP | `tests/test_engine.py` | Hypothesis stateful test, 300 sequences of up to 40 commands (enqueue, lease, ack, nack, tick, dead_drop, commit, restart) with small limits. Only the commit command commits, so a restart loses the records not committed. After every command: replaying the log and then the records not yet committed gives the live canonical bytes and keys; the limits of DESIGN.md 7.7 hold; `BUSY` and `DUP` change nothing. A second machine runs the same with 60-byte segments, so it rolls and compacts: snapshot plus suffix and a full replay both give the live bytes, the file sizes match the `Wal`'s counts, and the log bound above holds |
| CE queue | `tests/test_crash_queue.py` | Crash after every disk operation of a queue workload that writes every record type. Every reply that was sent is in the recovered state (G1, G2), and the recovered canonical bytes equal the state after one of the committed batches |
| MODEL | `tests/test_model.py` | A plain reference model of the queue (a dict of jobs) that shares no code with the simulation or the checker. 300 seeds of 150 random commands, with a clock that also jumps back, commits and crashes through `SimDisk.crash_random`, the key window set to 3, and segments of 100 bytes, 300 bytes or 16 MiB, so that it rolls, compacts and restarts from snapshots. Every reply, gate and the job table must equal the engine's. `python tests/test_model.py FIRST COUNT` runs more seeds |
| RANDOM CRASH | `tests/test_random_crash.py` | A second plain model of the queue, sharing no code with the simulation, the checker, the enumerator or `test_model.py`. 400 seeds of 120 random commands, with segments of 30 to 250 bytes and compactions by hand at random commit boundaries. A crash is armed at a random later disk operation, so it lands inside a commit, a roll, a compaction or a recovery. After each recovery: every reply that was released is in the log, the state equals the model after some prefix of the commands, and a second recovery gives the same state. Every reply and gate must equal the model's. `PYTHONPATH=. uv run --no-project --python 3.10 python tests/test_random_crash.py 0 50000` printed `0 failed` for seeds 0 to 49,999 (248,987 crashes, 5,370 inside recovery, 76,840 inside a compaction, 310,176 rolls, 282,119 compactions), the same on Python 3.10.4 and 3.14.0 |
| HC | `tests/test_checker.py` | A correct history passes; at least one hand-written bad history per rule H1 to H9 fails with that rule |
| SIM | `tests/test_sim.py` | 200 seeds through the simulation and the checker, with segments of 150, 400 or 1,500 bytes. Every run ends drained. At every restart, snapshot plus suffix equals a full replay of what was committed. Each fault below is counted where it is injected, including crashes inside a compaction, and every count must be above zero over the 200 seeds. A disk outside the model that loses the last committed record must fail the restart check. `pytest --seed N tests/test_sim.py::test_sim_seeds` repeats one seed |
| SIM full | `tests/test_sim.py` | 100 seeds with `max_jobs` 2 and `max_bytes` 20. Each seed must get `BUSY` at least once, drain, and break no rule |
| DET | `tests/test_sim.py` | Seeds 3, 11 and 42 in two subprocesses with `PYTHONHASHSEED` 0 and 987654 give the same history hashes, and the hashes are pinned. The import allowlist of DESIGN.md 11.2 item 24 |
| ZOO | `tests/test_zoo.py` | Each planted bug makes its named test fail, and each named test passes on an unchanged copy |

The standard CE workload is 20 commits of 1 to 5 records, sizes 0 to 700 bytes, seed 1. Measured with `uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload`, after the M3 review (it was 2,431 inside recovery before recovery step 5 synced its unlink):

`CE standard workload: 2987 crash states checked {'inside recovery': 2407, 'after workload ops': 580} in 0.4 s`

That is 580 states after the workload's operations and 2,407 states after crashes inside the recovery of those states. The test requires exactly these numbers, so a smaller crash model fails it. The same file also runs 25 small hypothesis-generated workloads through the same enumeration, and 300 `crash_random` states.

The queue workload of CE (`uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_queue.py::test_ce_queue_workload`) printed `CE queue workload: 173 crash states checked in 0.0 s`.

CE over roll and compaction (`uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_compact.py::test_ce_compaction_workload`) printed:

`CE compaction workload: 2039 crash states checked {'inside recovery': 1636, 'after workload ops': 403} in 0.1 s`

The test requires exactly these numbers too. The workload rolls four times and compacts three times, once in the middle of a segment, so a snapshot falls on a record that is still in a segment. Its reply driver sends a held reply as soon as `durable_lsn` reaches its gate, checked after every operation, not only after a commit. Without that, a gate that is too low would never show.

### The simulation and the checker

`tests/sim.py` runs one `random.Random(seed)`, an event heap ordered by `(time, seq)`, and a simulated clock. Each seed draws its settings: `max_attempts` 1 to 4, backoff base 10, 50 or 200 ms (cap 1 s), `max_jobs` 5 or 1,000, `max_leased` 2 or 1,000, `segment_bytes` 150, 400 or 1,500, 1 to 3 producers of 5 to 30 jobs each, 1 to 4 workers. The small segments make every seed roll, and most compact.

- The server runs a request when it arrives, at `now = max(wall clock, last now)`, and holds the reply. Every 1 to 5 ms it runs one step: `tick(now)`, `commit`, send the replies whose gate is durable.
- Producers retry with the same key until `OK` or `DUP`, and send a duplicate request 5% of the time. Each key has a payload of its own.
- Workers lease 1 to 3 jobs with `lease_ms` 100, 300 or 1,000. Per job they ack, nack (10%), or pause past the lease and then ack (10%). A worker crashes and loses its jobs 5% of the time. An ack or nack without a definite reply is retried.
- An operator lists dead jobs and drops about half of them, so that dead jobs cannot fill `max_jobs` for good.
- Faults: a server crash at 2% of the steps, 0, 1, 2 or 3 to 12 disk operations into the step, so before, inside or after the commit, or inside a roll or a compaction; the disk then becomes one state from `SimDisk.crash_random`, and every held reply is lost. 30% of restarts set a crash point inside recovery. Recovery writes only when it repairs something, so in 200 seeds it crashed inside recovery 12 times; CE enumerates these crashes.
- At every restart: recovery must end at or after the last commit that returned and include no record that was never written, and the recovered state must equal a full replay of the records committed so far (G5). 3% of replies are lost on the way. The wall clock jumps by up to 2 s either way every 0.1 to 2 s. `last now` is not kept across a restart.
- After 1 to 5 s of simulated time the faults stop. The run ends when every job is acked, dropped or dead and every client has its answer. A last `dead_list` is the end state for H1.

The checker reads only the client-side history: invoke, reply, refused, lost, and crash markers, with wall-clock times. Rules on time use the server's own times from lease replies (grant time = deadline − `lease_ms`), and the invoke time of a nack, which the server read no earlier. H1 is checked in its drained form. H7 also checks that a leased job with the payload of a key is that key's job, so a retry after a lost reply that made a second job is seen. Since backoff is never zero, H9 never fails without H8 failing too.

Two things the rules cannot see. No rule sees whether the server clamps its clock (`now = max(wall, last now)`): with the clamp removed, SIM still passes, because H8 uses the nack invoke time, which bounds the server time anyway. And a late ack that wins before the expiry is processed (DESIGN.md D10) is shown by the unit test `test_expiry_retries_after_backoff_and_late_ack_wins_before_expiry`. SIM does not aim at that window: it steps every 1 to 5 ms, and paused workers ack 1 to 1,000 ms after the deadline.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_sim_seeds` printed:

`SIM: 200 seeds, {'events': 420946, 'crashes': 2957, 'crashes_unsynced': 119, 'jobs': 6973, 'ops': 64309, 'sim_ms': 998555, 'lost': 946, 'pauses': 401, 'nacks': 758, 'worker_crashes': 157, 'dup_enqueues': 281, 'dup_finishes': 185, 'jumps_back': 242, 'recovery_crashes': 12, 'recovery_repairs': 47, 'busy': 5136, 'rolls': 3121, 'compactions': 904, 'maintenance_crashes': 12, 'compaction_crashes': 2, 'snapshot_restarts': 2494}`

That is 200 seeds, 420,946 events, 2,957 server crashes, 6,973 jobs, 64,309 client operations and 999 s of simulated time, with no rule broken and every run drained. Only 119 of the crashes hit a server with records not yet synced: steps run every 1 to 5 ms and most have nothing pending. The other counts are the faults and what they reached: 946 lost replies, 401 workers paused past their lease, 758 nacks, 157 worker crashes, 281 duplicate enqueues, 185 duplicate acks or nacks, 242 backward clock jumps, 12 crashes inside recovery, 47 recoveries that repaired something, 5,136 `BUSY` replies, 3,121 rolls, 904 compactions, 12 crashes inside a roll or a compaction after the batch was synced (10 inside a roll and 2 inside a compaction), and 2,494 restarts from a snapshot. Crashes inside a compaction are rare here: CE covers them at every disk operation, SIM only twice.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_full_queue_drains` (100 seeds, `max_jobs` 2, `max_bytes` 20) printed 413,457 events, 1,503 server crashes, 3,515 jobs, 11,592 `BUSY` replies, 1,894 rolls and 726 compactions. Every seed got `BUSY`, drained and broke no rule. This mode never crashed inside a compaction (`'compaction_crashes': 0`).

Before M3, `uv run python bench/sim_bench.py --runs 1 --seeds 10000` ran seeds 0 to 9,999 of the M2 simulation, with the checker, in 23.8 s: 20,669,135 events, 151,664 server crashes (7,970 with unsynced records), 350,440 jobs, no rule broken. It was not rerun for M3. The histories of seeds 3, 11 and 42 have the same hashes on Python 3.10.4, 3.14.0 and 3.15.2 (`PYTHONPATH=. uv run --python 3.10 python tests/sim.py 3 11 42`), and DET pins them.

CI is configured in `.github/workflows/ci.yml` (Ubuntu and macOS, Python 3.10, 3.14 and 3.15). Its first run, on 2026-12-08, passed on all six jobs. That was before M3; CI has not run on the M3 code. On Linux, `RealDisk` uses `os.fsync` and the Z0 entry is skipped.

## Bug zoo

Each entry is an exact text replacement applied to a copy of the source (DESIGN.md D18). The named test must fail, and its output must contain the expected failure text, so an unrelated error does not count as a catch. Measured with `uv run --with pytest --with hypothesis python tests/zoo.py` (Python 3.10.4), after the M3 review, on a busy machine (load average about 7):

| # | Planted bug | Test | Caught | Case that failed | Seconds |
|---|---|---|---|---|---|
| Z1 | commit returns without calling sync | `test_ce_standard_workload` | yes | 20 | 0.9 |
| Z2 | the batch CRC is not checked on recovery | `test_ce_standard_workload` | yes | 34 | 0.7 |
| Z3 | a torn tail is not truncated before new appends | `test_ce_standard_workload` | yes | 21 | 0.8 |
| Z4 | recovery truncates at any bad batch (no later-batch check) | `test_flip_every_bit` | yes | 193 | 0.7 |
| Z5 | no sync_dir after creating the segment | `test_ce_standard_workload` | yes | 45 | 0.7 |
| Z6 | a sync error is caught and the sync retried | `test_fault_every_sync` | yes | 2 | 0.6 |
| Z7 | ack and nack ignore the attempt number | `test_sim_seeds` | yes | 2 | 0.7 |
| Z8 | a reply is released one batch early (gate off by one) | `test_ce_queue_workload` | yes | 19 | 0.6 |
| Z9 | the lease reply is not gated on the sync | `test_sim_seeds` | yes | 7 | 0.7 |
| Z10 | the dead-letter threshold is off by one | `test_sim_seeds` | yes | 2 | 0.6 |
| Z11 | backoff ignored (ready_at = now) | `test_sim_seeds` | yes | 1 | 0.6 |
| Z12 | an expired lease is released in memory without a RETRY record | `TestEngineMachine` | yes | - | 0.8 |
| Z13 | expiry fires before the deadline | `test_sim_seeds` | yes | 1 | 0.6 |
| Z14 | snapshot renamed before it is synced | `test_ce_compaction_workload` | yes | 129 | 0.7 |
| Z15 | segments unlinked before the snapshot rename is durable | `test_ce_compaction_workload` | yes | 113 | 0.7 |
| Z16 | idempotency keys missing from the snapshot | `test_sim_seeds` | yes | 7 | 0.6 |
| Z17 | replay applies the record at the snapshot LSN again | `test_ce_compaction_workload` | yes | 167 | 0.7 |
| Z18 | no sync_dir after a roll | `test_ce_compaction_workload` | yes | 304 | 0.7 |
| Z19 | admission is checked after apply | `test_bad_request_and_busy_write_nothing` | yes | - | 0.7 |
| Z0 | RealDisk.sync uses plain fsync | `test_sync_call` | yes | - | 0.6 |

"Case that failed" counts the cases checked up to and including the first failure: crash states of the outer enumeration for CE, bit flips for FLIP, syncs for FAULT, seeds for SIM. PROP is a hypothesis test and has no case number. "Seconds" is the wall time of one run: copy, plant, run pytest in a subprocess.

What made each test fail: Z1 and Z5 broke I1 (a committed record was missing). Z2 broke I2 (a cut batch with zeros was accepted as a record). Z3 made the restart after continuing raise `Corruption` (I4, I5). Z4 truncated where `Corruption` was expected. Z6 kept going after a failed sync. Z7 broke H5 (an OK ack for an attempt older than one already leased). Z8 sent a reply whose record was lost in a crash (G1/G2 in CE). Z9 broke H4 (an attempt number handed out twice across a crash). Z10 broke H6 (an attempt above `max_attempts`). Z11 broke H8 (a lease granted before the backoff ended). Z12 made the replayed bytes differ from the live bytes in PROP. Z13 broke H9 (a redelivery before the deadline with no nack). Z14 left a torn snapshot under its final name, and recovery refused it ("bad snapshot header"). Z15 lost the snapshot's rename while the unlinks of the old segments survived, and recovery refused the gap; it shows only with subsets of the directory operations. Z16 broke H7 (a key forgotten after a restart from a snapshot, so a retried enqueue made a second job). Z17 applied the record at the snapshot's LSN twice, and `apply` raised `Corruption` ("is not in state"). Z18 lost the new segment's name while a later segment survived, and recovery refused the gap. Z19 made the unit test `test_bad_request_and_busy_write_nothing` fail (`assert ('BUSY', None) == ('OK', 1)`): the refused enqueue had written a job. Z14, Z15 and Z18 are failures of G6: no record was lost, but the server would not start.

Z19 was first caught by PROP. A review found that PROP missed it in about 2 runs out of 100, because hypothesis did not always reach a limit, so it now points at the unit test, which caught it in 30 runs out of 30 (DESIGN.md 11.3 item 27).

Z9 needs a crash between a lease and the next commit. The crash rate and the load of the simulation were raised until an early seed caught it.

Z7 to Z13 and Z19 are planted in `duraq/engine.py`. Z7 is planted in the check that `ack` and `nack` share, so it affects both. Z13 makes expiry fire up to 1 s early.

Z0 cannot be caught in simulation. The spy test sees it on macOS only, so the zoo runs that entry on macOS only.

The mutation rounds below used scripts and lists of breaks that are not in this repository, so their counts cannot be rerun from it.

Outside the zoo, 63 one-line breaks were planted in copies of the source (core, `SimDisk` and the enumerator), and the suite without the zoo was run on each (Python 3.14.7, a script outside the project). 61 made a test fail. The two not caught change no behaviour in M1: `body_len` 0 accepted (rule 4 of DESIGN.md 5.3 already requires at least one record), and `next_lsn` computed without `base_lsn` (M1's only segment starts at LSN 1). One of the 61, removing the sync after the torn-tail truncate, fails only because the number of crash states changes. No recovered record changes. Under the model a later synced append makes the truncate durable with it. The code keeps the sync (DESIGN.md 11.1 items 14 and 15).

A second round planted 20 other one-line breaks the same way (9 in `duraq/`, 8 in `tests/simdisk.py`, 3 in other test files; the zoo was included for breaks in test files), on Python 3.14.0. 15 made a test fail. Three of those, all in `SimDisk` or the enumerator, failed only the exact crash-state count of CE. Tests were added for three of the five misses: a log reopened by a new `RealDisk` was overwritten from byte 0 when the reopen dropped `O_APPEND`; `close` left stale descriptor numbers in use; `SimDisk.flip` did not damage the synced copy. With them, 18 of 20 fail a test. The two left weaken a check inside a test (the file-bytes part of I3, and the crash-state loop of FAULT). No planted bug needs those checks, so they stay untested.

After M2, more one-line breaks were planted in `state.py`, `engine.py`, the checker and the simulator, with scripts that are not in this repository, so no counts are given here. Tests were added for the misses that changed behaviour:

- the attempt count missing from the canonical bytes, the key length missing from admission by bytes, the enqueue time not written to the record, the reason byte of a RETRY record, H3 measured from the end of the lease instead of its start;
- an engine that forgets the key of an acked or dropped job (unit test, and H7 in SIM), `BUSY` checked before `DUP`, a nack on the last attempt that replies `retry`;
- the checker: H5 skipped for nacks, a `STALE` nack taken as the cause of a redelivery (H8, H9), H1 skipped for jobs known only from `DUP`;
- the simulation: each fault switched off (pauses, lost replies, crashes inside recovery, backward clock jumps, worker crashes, nacks, duplicate requests, power loss in `crash_random`, crashes with unsynced records). Each now fails the fault counts of the SIM test;
- the core importing `datetime` or `uuid`, or calling `open()` (the allowlist of DET);
- the DET hashes changed the same way in both runs (pinned hashes).

After M3, 52 one-line breaks were planted in the code added in M3, again with scripts that are not in this repository. 44 made a test fail at first. Each miss was either redundant code, which was removed (two length checks in `decode`, a name check in recovery step 5), or a missing test, which was added: the snapshot name check, `body_len`, a roll with records pending, a segment of exactly `segment_bytes`, and the descriptor a rename closes when it replaces a file. After that, every break from this round that still applies fails a test.

A review after M3 planted more one-line breaks with scripts that are not in this repository. Tests were added for each break that passed: recovery step 8 off by one, `inspect` with a damaged snapshot or segment header, rename and unlink by name instead of by file identity in `SimDisk`, and a SIM crash offset that never reaches a compaction (now the `compaction_crashes` count). The same review found four defects, now fixed with a test each (DESIGN.md 11.3 items 23 to 26): a backup file named like a segment made recovery delete the real segment; the unlink of a torn new segment was not synced, so a later roll could bring it back and recovery refused to start; a refusal at step 8 came after the torn tail was already truncated; `segment_bytes` of 24 or less stopped every commit. Ten of these breaks and fixes were planted again on copies after the fixes (`mut.py` in a scratch folder): each made its test fail. Three checks still have no zoo entry that only they catch: FLIP over the snapshot (it overlaps `test_every_bit_flip_and_cut_is_refused` in `tests/test_state.py`), the G5 check at each SIM restart, and the roll, compaction and snapshot-restart counts of SIM. Each was broken on a copy and the suite still passed.

An independent check after the review planted 20 more one-line breaks on copies (15 in the M3 code of `duraq/`, 5 in `SimDisk`, the enumerator and the simulation; the zoo was included for the test files), with a script outside the project, on Python 3.14.0. 19 made a test fail. One of the 19, the enumerator ignoring subset mode, failed only the exact crash-state count of CE compaction. The miss was the SIM restart check weakened to accept a recovery one record short: the G5 check after it still failed such a run, so no test pinned the first check. `test_restart_check_sees_a_lost_committed_record` was added for it and fails with that break.

Two breaks are known and not caught, because no rule can see them (above): the simulated server not clamping its clock, and keeping `last now` across a restart. Planted on a copy, `pytest tests/test_sim.py::test_sim_seeds` passes with either one. The full suite still fails, but only because the pinned history hashes of the determinism test change, not because a rule breaks.

## Benchmarks

Machine for all: macOS 27.2.1, arm64 (Apple silicon), on AC power, 2026-12-08. B0, B1 and B2 ran on Python 3.15.2 before M3; the code they measure did not change in M3 except for a byte count in `Wal.commit`. B4, B5 and B6 ran on Python 3.14.0 and B8 on 3.15.2, after the M3 review. The machine was not idle: the 1-minute load average was 2.4 when B0 started, 2.1 for B1, 1.7 for B2, 21 for B4, 31 for B5, 32 for B6 and 43 for B8 (recorded in each JSON file). Other work shared the machine, so the times of B4, B5, B6 and B8 are high and vary; the byte and record counts do not depend on load. The model name was not recorded: the `sysctl` call returned nothing in the environment where the benchmarks ran. Raw samples are in `bench/results/`. The tables below are printed from those files by `--table`. The commit recorded in each file is the last commit before the run; the M3 code was not committed when B4, B5, B6 and B8 ran.

### B0: what a sync costs

`uv run python bench/sync_bench.py` (55 s). Each sample appends one block and times only the sync call. `F_FULLFSYNC` succeeded on a directory descriptor, so `RealDisk.sync_dir` uses it.

Runs: 5 of 1000 samples each. F_FULLFSYNC on a directory descriptor: ok.

| Sync call | Write size | p50 µs | p99 µs | max µs | p50 range over runs µs |
|---|---|---|---|---|---|
| fsync (not power-safe on macOS) | 4 KiB | 22 | 38 | 1396 | 21 to 24 |
| fsync (not power-safe on macOS) | 64 KiB | 22 | 29 | 38 | 22 to 24 |
| fsync (not power-safe on macOS) | 1024 KiB | 88 | 100 | 18711 | 87 to 91 |
| F_FULLFSYNC | 4 KiB | 3149 | 4153 | 7472 | 3121 to 3207 |
| F_FULLFSYNC | 64 KiB | 3102 | 4112 | 6901 | 3082 to 3122 |
| F_FULLFSYNC | 1024 KiB | 3703 | 4159 | 5855 | 3679 to 3710 |

The maxima in the table are from the median run. Over all five runs, `fsync` at 1 MiB had five samples above 10 ms, one per run, the highest 98.9 ms; `fsync` at 4 KiB had one sample above 1 ms (1.4 ms). Section 1.1 of DESIGN.md had about 47 µs for `fsync` and about 4.9 ms for `F_FULLFSYNC`, measured informally before this run.

### B1: group commit at the log level

`uv run python bench/wal_bench.py` (86 s). The `Wal` in process on `RealDisk`. Commit latency is one `Wal.commit` call: encode the batch, write it through the file's open descriptor, and sync that descriptor. Records/s is records committed divided by the wall time of the loop, including `Wal.append`. In mode `none` a commit makes no sync call, so Commits/s there is not a sync rate.

Runs: 5 of 200 commits each. One sync call per commit (mode none makes no call). Values from the median run by records/s.

| Sync mode | Payload | Records per commit | Records/s | Records/s range | Commits/s | Commit p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|---|
| full | 100 B | 1 | 309 | 286 to 317 | 309 | 3.154 | 3.899 | 4.190 |
| full | 100 B | 2 | 626 | 604 to 636 | 313 | 3.115 | 4.190 | 4.314 |
| full | 100 B | 4 | 1,264 | 1,222 to 1,283 | 316 | 3.093 | 4.172 | 4.542 |
| full | 100 B | 8 | 2,339 | 2,219 to 2,388 | 292 | 3.212 | 4.238 | 4.262 |
| full | 100 B | 16 | 4,546 | 4,354 to 4,638 | 284 | 3.657 | 4.308 | 4.735 |
| full | 100 B | 32 | 8,522 | 8,256 to 8,676 | 266 | 3.795 | 4.426 | 5.781 |
| full | 100 B | 64 | 16,823 | 16,165 to 17,925 | 263 | 3.799 | 4.261 | 4.699 |
| full | 100 B | 128 | 32,616 | 32,132 to 33,889 | 255 | 3.826 | 4.286 | 4.769 |
| full | 100 B | 256 | 64,826 | 64,102 to 65,657 | 253 | 3.824 | 4.244 | 4.704 |
| full | 100 B | 512 | 128,500 | 127,541 to 138,395 | 251 | 3.831 | 4.245 | 4.296 |
| full | 100 B | 1024 | 244,748 | 241,361 to 254,438 | 239 | 3.750 | 4.606 | 4.925 |
| full | 1024 B | 1 | 293 | 276 to 300 | 293 | 3.199 | 4.268 | 4.576 |
| full | 1024 B | 2 | 570 | 554 to 572 | 285 | 3.224 | 4.338 | 9.682 |
| full | 1024 B | 4 | 1,070 | 1,006 to 1,104 | 267 | 3.840 | 4.508 | 4.789 |
| full | 1024 B | 8 | 2,108 | 2,078 to 2,125 | 264 | 3.781 | 4.449 | 4.797 |
| full | 1024 B | 16 | 4,223 | 4,094 to 4,267 | 264 | 3.780 | 4.288 | 4.329 |
| full | 1024 B | 32 | 8,445 | 8,075 to 9,158 | 264 | 3.826 | 4.391 | 4.775 |
| full | 1024 B | 64 | 16,291 | 15,948 to 16,672 | 255 | 3.863 | 4.650 | 6.135 |
| full | 1024 B | 128 | 32,177 | 31,774 to 32,493 | 251 | 3.840 | 4.464 | 4.623 |
| full | 1024 B | 256 | 63,836 | 63,634 to 63,991 | 249 | 3.914 | 4.479 | 4.646 |
| full | 1024 B | 512 | 126,451 | 122,523 to 127,104 | 247 | 3.841 | 4.874 | 4.885 |
| full | 1024 B | 1024 | 222,170 | 218,662 to 231,573 | 217 | 4.427 | 4.990 | 5.237 |
| fsync (not power-safe on macOS) | 100 B | 1 | 35,512 | 30,390 to 39,491 | 35,512 | 0.027 | 0.043 | 0.050 |
| fsync (not power-safe on macOS) | 100 B | 2 | 80,875 | 77,297 to 82,942 | 40,437 | 0.024 | 0.039 | 0.042 |
| fsync (not power-safe on macOS) | 100 B | 4 | 162,723 | 154,107 to 172,403 | 40,681 | 0.023 | 0.034 | 0.036 |
| fsync (not power-safe on macOS) | 100 B | 8 | 319,144 | 307,707 to 337,790 | 39,893 | 0.022 | 0.042 | 0.048 |
| fsync (not power-safe on macOS) | 100 B | 16 | 546,580 | 502,519 to 587,241 | 34,161 | 0.025 | 0.043 | 0.060 |
| fsync (not power-safe on macOS) | 100 B | 32 | 932,911 | 865,333 to 989,837 | 29,153 | 0.029 | 0.043 | 0.045 |
| fsync (not power-safe on macOS) | 100 B | 64 | 867,583 | 797,984 to 1,435,702 | 13,556 | 0.040 | 0.053 | 2.965 |
| fsync (not power-safe on macOS) | 100 B | 128 | 2,279,820 | 1,569,982 to 2,315,014 | 17,811 | 0.043 | 0.052 | 0.053 |
| fsync (not power-safe on macOS) | 100 B | 256 | 3,326,701 | 3,091,756 to 3,354,005 | 12,995 | 0.051 | 0.061 | 0.073 |
| fsync (not power-safe on macOS) | 100 B | 512 | 4,141,780 | 4,126,848 to 4,163,229 | 8,089 | 0.072 | 0.082 | 0.084 |
| fsync (not power-safe on macOS) | 100 B | 1024 | 4,759,705 | 4,731,604 to 4,766,823 | 4,648 | 0.112 | 0.124 | 0.126 |
| fsync (not power-safe on macOS) | 1024 B | 1 | 43,621 | 41,850 to 45,602 | 43,621 | 0.022 | 0.035 | 0.039 |
| fsync (not power-safe on macOS) | 1024 B | 2 | 80,680 | 76,397 to 82,593 | 40,340 | 0.024 | 0.034 | 0.038 |
| fsync (not power-safe on macOS) | 1024 B | 4 | 137,865 | 130,961 to 140,367 | 34,466 | 0.028 | 0.036 | 0.042 |
| fsync (not power-safe on macOS) | 1024 B | 8 | 171,471 | 50,633 to 260,479 | 21,434 | 0.029 | 0.478 | 1.833 |
| fsync (not power-safe on macOS) | 1024 B | 16 | 310,717 | 227,238 to 341,556 | 19,420 | 0.049 | 0.062 | 0.063 |
| fsync (not power-safe on macOS) | 1024 B | 32 | 729,508 | 636,626 to 781,449 | 22,797 | 0.039 | 0.051 | 0.055 |
| fsync (not power-safe on macOS) | 1024 B | 64 | 1,178,370 | 1,086,234 to 1,200,108 | 18,412 | 0.046 | 0.058 | 0.061 |
| fsync (not power-safe on macOS) | 1024 B | 128 | 1,678,748 | 1,606,695 to 1,718,025 | 13,115 | 0.061 | 0.073 | 0.076 |
| fsync (not power-safe on macOS) | 1024 B | 256 | 2,063,916 | 2,055,324 to 2,081,495 | 8,062 | 0.096 | 0.113 | 0.114 |
| fsync (not power-safe on macOS) | 1024 B | 512 | 2,356,470 | 2,210,517 to 2,376,998 | 4,602 | 0.162 | 0.183 | 0.185 |
| fsync (not power-safe on macOS) | 1024 B | 1024 | 2,448,931 | 2,439,018 to 2,485,142 | 2,392 | 0.312 | 0.340 | 0.402 |
| none (page cache only) | 100 B | 1 | 377,418 | 336,087 to 393,024 | 377,418 | 0.002 | 0.005 | 0.013 |
| none (page cache only) | 100 B | 2 | 709,954 | 665,051 to 738,065 | 354,977 | 0.002 | 0.005 | 0.008 |
| none (page cache only) | 100 B | 4 | 1,209,601 | 1,137,980 to 1,216,730 | 302,400 | 0.003 | 0.005 | 0.007 |
| none (page cache only) | 100 B | 8 | 1,910,163 | 1,843,231 to 1,978,770 | 238,770 | 0.003 | 0.005 | 0.006 |
| none (page cache only) | 100 B | 16 | 2,626,359 | 2,153,733 to 2,736,505 | 164,147 | 0.004 | 0.007 | 0.011 |
| none (page cache only) | 100 B | 32 | 3,448,044 | 3,346,113 to 3,460,395 | 107,751 | 0.006 | 0.009 | 0.010 |
| none (page cache only) | 100 B | 64 | 4,270,640 | 4,131,252 to 4,313,638 | 66,729 | 0.008 | 0.011 | 0.017 |
| none (page cache only) | 100 B | 128 | 4,809,581 | 4,731,468 to 4,915,633 | 37,575 | 0.013 | 0.020 | 0.024 |
| none (page cache only) | 100 B | 256 | 5,265,458 | 5,134,848 to 5,328,639 | 20,568 | 0.023 | 0.028 | 0.029 |
| none (page cache only) | 100 B | 512 | 5,417,942 | 5,351,229 to 5,507,523 | 10,582 | 0.043 | 0.055 | 0.158 |
| none (page cache only) | 100 B | 1024 | 5,627,230 | 5,613,407 to 5,655,389 | 5,495 | 0.082 | 0.109 | 0.199 |
| none (page cache only) | 1024 B | 1 | 330,397 | 321,414 to 338,099 | 330,397 | 0.002 | 0.005 | 0.009 |
| none (page cache only) | 1024 B | 2 | 528,402 | 521,427 to 532,652 | 264,201 | 0.004 | 0.005 | 0.009 |
| none (page cache only) | 1024 B | 4 | 774,506 | 771,363 to 805,437 | 193,626 | 0.004 | 0.005 | 0.010 |
| none (page cache only) | 1024 B | 8 | 1,269,086 | 1,264,073 to 1,293,104 | 158,636 | 0.005 | 0.006 | 0.010 |
| none (page cache only) | 1024 B | 16 | 1,819,474 | 1,714,401 to 1,839,345 | 113,717 | 0.007 | 0.010 | 0.013 |
| none (page cache only) | 1024 B | 32 | 2,370,736 | 2,283,710 to 2,399,288 | 74,085 | 0.010 | 0.013 | 0.013 |
| none (page cache only) | 1024 B | 64 | 2,767,742 | 2,741,364 to 2,810,381 | 43,246 | 0.016 | 0.021 | 0.100 |
| none (page cache only) | 1024 B | 128 | 2,973,085 | 2,962,377 to 2,981,077 | 23,227 | 0.028 | 0.112 | 0.129 |
| none (page cache only) | 1024 B | 256 | 3,093,765 | 3,009,729 to 3,109,367 | 12,085 | 0.053 | 0.142 | 0.160 |
| none (page cache only) | 1024 B | 512 | 3,166,521 | 3,141,719 to 3,185,859 | 6,185 | 0.103 | 0.200 | 0.234 |
| none (page cache only) | 1024 B | 1024 | 3,231,216 | 3,186,561 to 3,235,257 | 3,155 | 0.201 | 0.329 | 0.366 |

What the table shows, in mode `full`: about 220 to 320 commits per second whatever the batch size, so records per second grows with records per commit, from 309 at one record (100 B) to about 245,000 at 1,024 records. DESIGN.md predicted about 200 commits per second for one record per commit; this run measured 309 (100 B) and 293 (1 KiB). Runs on the same day differ: the B1 run this one replaced measured 258 to 374 commits per second in mode `full`, with 325 (100 B) and 374 (1 KiB) at one record.

Some rows have a wide range between runs, for example `fsync` at 100 B with 64 and 128 records, and at 1 KiB with 8 and 16 records (p99 0.478 ms at 8). The earlier run had wide ranges in the same four rows. The cause was not found.

The code that B1 measures did not change in M2.

### B2: the CPU ceiling of the engine

`uv run python bench/engine_bench.py` (21 s). In process on `RealDisk` in sync mode `none` (page cache only), so no number here says anything about durability. One cycle is k enqueues, commit, one lease of k jobs, commit, k acks, commit. Payload 100 B, no key. Raw wall times and the profiles are in `bench/results/b2-2026-12-08.json`. The results were produced from the uncommitted M2 working tree; the commit recorded in the file is the M1 commit it was based on.

Runs: 5 of 200000 jobs each, payload 100 B, sync mode none (page cache only). One job is 3 records (ENQUEUE, LEASE, ACK). Values from the median run.

| Jobs per commit | Jobs/s | Jobs/s range | Engine calls/s | Records/s | Commits/s |
|---|---|---|---|---|---|
| 1 | 111,695 | 110,113 to 112,458 | 335,085 | 335,085 | 335,085 |
| 16 | 436,617 | 434,828 to 439,658 | 900,523 | 1,309,852 | 81,866 |
| 256 | 556,616 | 545,540 to 560,462 | 1,115,407 | 1,669,849 | 6,523 |

With one job per commit, the `cProfile` run spent the most time in `os.write` (1.0 of 4.1 s), then `encode_batch` and `State.apply`. With 16 and 256 jobs per commit, `State.apply`, `Wal.append`, `Engine.enqueue` and `Engine._write` lead, and the write takes under 0.1 s. In mode `full`, B1 measured about 220 to 320 commits per second on this drive. By arithmetic, not measurement: at three commits per cycle that allows about 70 to 105 × k jobs per second, below the figures above for every k measured here.

### B4: recovery time

`uv run python bench/recovery_bench.py` (74 s at load average 21). A workload of N jobs runs through the engine on `RealDisk` in sync mode `none`: rounds of 256 jobs with a 16-byte key and a 100-byte payload, each leased and acked; one in ten is nacked first and one in twenty expires first. N / 10 more jobs are enqueued at the end and stay ready. The workload runs twice: with one segment that never rolls, so recovery replays every record, and with the default 16 MiB segments, so rolls and compactions happen as in use. Then `open_engine` on that directory is timed, 5 times: recovery, loading the snapshot, replaying the records after it, and rebuilding the heaps. The directory needs no repair, so recovery writes nothing. The files were just written, so they are read from the page cache; a cold read from the drive was not measured.

Runs: 5 per row. open_engine on RealDisk (sync mode full; nothing is written), warm page cache. Values from the median run.

| Jobs | Records | Snapshot | Segment files | Log bytes | Snapshot bytes | Records replayed | Open s (median) | Range s | Records replayed per second of open |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 33,994 | no | 1 | 1,883,599 | 0 | 33,994 | 0.025 | 0.023 to 0.026 | 1,372,114 |
| 10,000 | 33,994 | no | 1 | 1,883,599 | 0 | 33,994 | 0.024 | 0.023 to 0.024 | 1,415,719 |
| 100,000 | 339,940 | no | 1 | 18,835,774 | 0 | 339,940 | 0.310 | 0.299 to 0.350 | 1,097,993 |
| 100,000 | 339,940 | yes | 1 | 2,032,017 | 1,674,800 | 24,126 | 0.062 | 0.054 to 0.073 | 387,430 |
| 1,000,000 | 3,404,476 | no | 1 | 188,627,074 | 0 | 3,404,476 | 6.117 | 5.365 to 8.319 | 556,537 |
| 1,000,000 | 3,404,476 | yes | 1 | 3,917,416 | 11,562,544 | 30,112 | 0.266 | 0.180 to 0.327 | 113,380 |

Log bytes by record type, 1,000,000 jobs, one segment (188,627,074 bytes):

| Part | Bytes | Share |
|---|---|---|
| segment headers | 24 | 0.0% |
| batch headers | 478,104 | 0.3% |
| ENQUEUE | 142,991,680 | 75.8% |
| LEASE | 28,806,750 | 15.3% |
| ACK | 12,999,168 | 6.9% |
| RETRY | 3,351,348 | 1.8% |

With 10,000 jobs the log stays under 16 MiB, so the second layout never rolls and is the same as the first. With 1,000,000 jobs and no snapshot, recovery took 6.1 s for 189 MB of log (2.9 s in the first M3 run, at load average 5.8). With compaction, the directory holds an 11.6 MB snapshot and a 3.9 MB segment, and recovery took 0.27 s (0.1 s in the first run). The byte and record counts are the same in both runs. The last column divides the records replayed by the whole open time, which includes loading the snapshot, so it is low for the rows with a snapshot. ENQUEUE records are three quarters of the log bytes, because they carry the payload.

### B5: the snapshot pause

`uv run python bench/snapshot_bench.py` (36 s). N ready jobs with a 16-byte key each are built in memory. 100,000 jobs is the default `max_jobs`; 1,023 jobs of 64 KiB is close to the default `max_bytes` (64 MiB). The engine is blocked for each time below.

- **Commit, roll and compact** is the pause as it happens in use. Other jobs are enqueued, leased and acked, so the live jobs stay the same, until the sealed segments reach `max(segment_bytes, 2 × snapshot bytes)`. Then one `engine.commit()` is timed: write and sync its batch, roll (create the new segment, write and sync its header, sync the directory), write the snapshot to a `.tmp` file and sync it, rename it, sync the directory, unlink the old snapshot and every sealed segment, sync the directory again.
- **Compact alone** is `compact` repeated at one LSN: after the first run there is no sealed segment to unlink, and the rename replaces the snapshot of the run before.
- **Encode** is `State.encode` alone.

Runs: 5 per row. Values: median run, and the range over the runs.

| Sync mode | Live jobs | Payload | Snapshot bytes | Commit, roll and compact ms | Range ms | Sealed bytes unlinked | Compact alone ms | Range ms | Encode ms |
|---|---|---|---|---|---|---|---|---|---|
| full | 1,000 | 100 B | 142,048 | 38.7 | 34.2 to 43.9 | 16,777,288 | 17.5 | 12.4 to 25.6 | 0.3 |
| full | 10,000 | 100 B | 1,420,048 | 46.8 | 39.6 to 50.4 | 16,777,288 | 21.3 | 15.8 to 29.5 | 2.5 |
| full | 100,000 | 100 B | 14,200,048 | 109.6 | 80.1 to 119.3 | 34,308,496 | 80.0 | 59.2 to 376.9 | 66.7 |
| full | 1,023 | 65,536 B | 67,086,342 | 117.7 | 89.3 to 215.8 | 134,327,488 | 60.9 | 51.7 to 118.1 | 12.2 |
| none (page cache only) | 1,000 | 100 B | 142,048 | 12.7 | 8.2 to 20.0 | 16,777,288 | 3.5 | 2.2 to 6.0 | 0.2 |
| none (page cache only) | 10,000 | 100 B | 1,420,048 | 8.9 | 8.0 to 47.9 | 16,777,288 | 3.8 | 3.2 to 4.7 | 2.3 |
| none (page cache only) | 100,000 | 100 B | 14,200,048 | 41.7 | 37.6 to 46.1 | 34,308,496 | 31.8 | 31.2 to 32.8 | 28.9 |
| none (page cache only) | 1,023 | 65,536 B | 67,086,342 | 24.0 | 22.1 to 42.9 | 134,327,488 | 21.0 | 19.2 to 25.1 | 11.0 |

This run was at load average 31, so every time here is higher than on an idle machine; an earlier run of compact alone at load average 6.8 measured 31 ms for 100,000 small jobs and 33 ms for 64 MiB of payload in mode `full`. In this run, at the default limits, the pause in use was 110 ms for 100,000 small jobs and 118 ms for 64 MiB of payload, against 80 and 61 ms for compact alone. The difference is the batch and its sync, the roll's file and directory syncs, and unlinking 34 MB or 134 MB of sealed segments. Encoding 100,000 small jobs costs more than encoding 1,023 large ones: the cost is per job, not per byte.

### B6: memory per job and per key

`uv run python bench/memory_bench.py` (55 s at load average 32). Each case runs in a new process. Jobs are enqueued through the engine on `RealDisk` in sync mode `none`. `tracemalloc` measures the memory Python allocated from just before the first enqueue to the end, divided by the count. Peak RSS is the process's maximum resident size, so it includes the interpreter and `tracemalloc`'s own bookkeeping. The keys case enqueues 65,536 keyed jobs, leases and acks them all, so that only the window of remembered keys is left.

Runs: 5 per row, each in a new process. Values: median run, and the range.

| Case | Count | Payload | Traced bytes | Bytes per item | Range per item | Peak RSS MiB |
|---|---|---|---|---|---|---|
| baseline (no jobs) | 0 | 100 B | 0 | 0 | 0 to 0 | 28.6 |
| jobs | 100,000 | 100 B | 50,279,405 | 503 | 503 to 503 | 147.4 |
| jobs | 100,000 | 1,024 B | 142,680,023 | 1,427 | 1,427 to 1,427 | 430.5 |
| keys | 65,536 | 100 B | 32,168,717 | 491 | 491 to 491 | 173.6 |

A ready job with a 100-byte payload and a 16-byte key costs about 503 bytes of Python memory, so about 390 bytes beyond its payload and key. With a 1 KiB payload it costs 1,427 bytes, the same overhead. A remembered key costs about 491 bytes, so a full window of 65,536 keys is about 32 MB. At the default limits (100,000 jobs, 64 MiB of payload, 65,536 keys) this suggests roughly 64 MiB + 40 MB + 32 MB of Python memory. That is arithmetic from these rows, not a measurement of a full queue.

### B8: the cost of the simulation

`uv run python bench/sim_bench.py` (11 s). Seeds 0 to 199 of `tests/sim.py`, as in the SIM test, then the checker on each history. Raw per-seed times and counts are in `bench/results/b8-2026-12-08.json`. Run after the M3 review.

Runs: 5 of seeds 0 to 199. Values from the median run by events/s.

| Seeds | Events | Server crashes | With unsynced records | Jobs | Client ops | Simulated time s | Events/s | Events/s range | Simulation s | Checker s |
|---|---|---|---|---|---|---|---|---|---|---|
| 200 | 420,946 | 2,957 | 119 | 6,973 | 64,309 | 999 | 221,836 | 193,188 to 258,449 | 1.90 | 0.23 |

Events per seed: min 572, median 1,989, max 5,648.

An event is one call from the event heap: a server step, a client request, a reply, a restart, a clock jump or a check. A step with nothing pending does little work, so events per second depends on that mix. In M2 the same 200 seeds ran at about 970,000 events per second (load average 2.0). After M3 they ran at about 475,000 (load average 9.2), and after the M3 review at about 222,000 (load average 43). The simulation now replays the whole log at every restart to check G5, and rolls and compacts. How much of the drop is that work and how much is the busier machine was not measured. The M1 part of B8 (crash states per second) is in the CE output above.

## How to run

```
uv run --with pytest --with hypothesis pytest -q           # all tests, including the zoo
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_compact.py::test_ce_compaction_workload
uv run --with pytest --with hypothesis python tests/zoo.py # the zoo table
uv run python bench/sync_bench.py                          # B0, writes bench/results/b0-DATE.json
uv run python bench/wal_bench.py                           # B1, writes bench/results/b1-DATE.json
uv run python bench/wal_bench.py --table bench/results/b1-2026-12-08.json
uv run python bench/engine_bench.py                        # B2, writes bench/results/b2-DATE.json
uv run python bench/recovery_bench.py                      # B4, writes bench/results/b4-DATE.json
uv run python bench/snapshot_bench.py                      # B5, writes bench/results/b5-DATE.json
uv run python bench/memory_bench.py                        # B6, writes bench/results/b6-DATE.json
uv run python bench/sim_bench.py                           # B8 (simulator), writes bench/results/b8-DATE.json
uv run python -m duraq inspect DIR                         # list, verify and hash a data directory
uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_sim_seeds
uv run --with pytest --with hypothesis pytest -q tests/test_sim.py::test_sim_seeds --seed 17   # one seed
PYTHONPATH=. uv run python tests/sim.py 17                 # history hash and counts of seed 17
```

The benchmarks accept `--runs`. B0 and B1 accept `--samples` or `--commits`, B2, B4 and B6 `--jobs`, B8 `--seeds`. B0, B1, B2, B4 and B5 accept `--dir` to measure a directory on another drive, and each accepts `--table FILE` to print the table of a result file.

`inspect` prints one line per file, then the verdict. For a directory with a snapshot and two segments it prints, for example:

```
seg-00000000000000000007.log  162 bytes  segment, LSN 7..10
seg-00000000000000000011.log  24 bytes  segment at LSN 11, no records
snap-00000000000000000006.snap  282 bytes  snapshot up to LSN 6: 6 jobs, 0 done keys
verify: ok, last LSN 10, 6 jobs (5 ready, 1 leased, 0 dead), 7 keys
state sha256 ...
```

It runs recovery on a copy, so it never truncates or removes anything in `DIR`. If recovery would refuse to start, it prints the reason with the file and offset and exits with 1.

## Not built yet

Everything after M3 in DESIGN.md section 11 is planned: the server, the client, the batch limits, a simulated network and a real kill loop (M4), an outside checker (M5), replication (M6). Admission by log size was not built; compaction bounds the log instead (above).

## License

MIT
