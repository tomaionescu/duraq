# duraq

duraq is a durable job queue in Python, standard library only, that owns its storage. The storage engine, the queue core, a TCP server and a blocking client are built, an outside fault-injection checker is wired to it, and a second node can keep a synced copy of the log, with failover by hand. The design is in [DESIGN.md](DESIGN.md).

## Status

Milestones M1 to M6 are built. M1 is the write-ahead log, its recovery, a simulated disk with a written power-loss model, a test that crashes the log after every disk operation, and a set of planted bugs that the tests must catch. M2 is the queue state machine and its policy, in process: jobs, leases, acks, retries with backoff, dead letters, idempotency keys, a seeded simulation of clients, workers and server crashes, and a history checker. M3 bounds the log: segment roll, snapshots, compaction, recovery from a snapshot and several segments, and `python -m duraq inspect DIR`. M4 puts it on the network: a wire protocol, a single-threaded server with group commit, a blocking client, a simulated network inside the simulation, and a test that kills the real server with SIGKILL and restarts it. M5 points an outside checker, [queue-chaos](https://github.com/biplabku/queue-chaos), at the server: a Docker image, an adapter, a small patch to the harness, and a CI workflow that runs every fault with 3 seeds. Its first run's outputs are committed under [`chaos/results/`](chaos/results/README.md): none of its 21 runs was bad (below). M6 adds replication to one follower: a reply then means the records are synced on both nodes' disks, and an operator command, `promote`, turns the follower into the leader. There is no consensus and no automatic election (below, "Replication").

The server listens on 127.0.0.1 unless `--host` names another address; the Docker image uses 0.0.0.0. There is no authentication and no TLS, also not between leader and follower, so do not expose it to a network you do not trust. The server does not accept connections while it is inside a commit; on macOS the listen queue held 129 connections, so a burst of more connects than that can be reset, and the client's first call on such a connection raises `Unknown` (a retry with the same key is safe). The server also keeps at most its descriptor limit minus 64 connections (for example 192 at a soft limit of 256) and closes the others at once, so the disk always has descriptors left; such a client sees `Unknown` too.

Where the code differs from DESIGN.md, DESIGN.md sections 11.1 (M1), 11.2 (M2), 11.3 (M3), 11.4 (M4), 11.5 (M5) and 11.6 (M6) list each change.

## Quick start

From the repository root, with Python 3.10 or later and nothing to install:

```
mkdir -p /tmp/duraq-data
python3 -m duraq serve --dir /tmp/duraq-data --port 7711
```

It prints `duraq: serving on 127.0.0.1:7711, last LSN 0` and serves until SIGTERM or Ctrl-C. It holds a lock on `DIR/LOCK`, so a second `serve` on the same directory exits with 2 and changes nothing. In another terminal, from the same directory, this script enqueues a job, retries it, leases it and acks it:

```python
from duraq.client import Client

c = Client(port=7711)
print(c.enqueue(b"resize photo 17", key="photo-17"))
print(c.enqueue(b"resize photo 17", key="photo-17"))  # a retry with the same key
status, jobs = c.lease(1, 30_000)  # take one job for 30 s
job_id, attempt, deadline, payload = jobs[0]
print(status, job_id, attempt, payload)
print(c.ack(job_id, attempt))
print(c.stats())
```

On 2026-12-09, after the M4 review, on an empty directory, it printed (Python 3.14.8):

```
('OK', 1)
('DUP', 1)
OK 1 1 b'resize photo 17'
('OK', None)
('OK', {'jobs': 0, 'leased': 0, 'bytes': 0})
```

Every reply is `(status, value)`. The second enqueue is `DUP` with the first job's id: a retry with the same key makes no second job, as long as the key is among the last 65,536 completed keys or its job is still live. A reply is sent only after the records behind it are on disk. If a call gets no reply (5 s by default, or a broken connection), the client closes its connection and raises `duraq.client.Unknown`: the request may or may not have run. `c.call(e.op, *e.args)` retries it; for an enqueue that reuses the key. In a pipeline, `e.replies` holds the replies that did arrive before the missing one. A lease starts before its reply is sent, so a worker has `lease_ms` minus the time the reply took (one commit, and a compaction pause at worst; B5 measured up to 118 ms): choose `lease_ms` well above that. Statuses and fields are in DESIGN.md sections 4.3 and 6.

## What is built

| File | Contents | Lines |
|---|---|---|
| `duraq/disk.py` | `Disk` interface; `RealDisk`. Sync mode `full` uses `F_FULLFSYNC` on macOS and `os.fsync` elsewhere. Modes `fsync` and `none` exist for benchmarks only. Each file stays open from its first write until `unlink` or `close`, and is synced through that descriptor. `rename` keeps the descriptor | 99 |
| `duraq/wal.py` | Segment header and batch format, `scan_segment`, `Wal` (`append` copies and buffers; `commit` is one batch, one append, one sync; `roll` starts a new segment; after a failed commit or roll every later commit raises). The `Wal` counts the bytes of the segments and of the last snapshot. M6: `write` appends and syncs batches a leader sent | 191 |
| `duraq/recovery.py` | `recover(disk, apply, load)`: all ten steps of DESIGN.md 7.1 (since the M6 review it syncs the directory and the last segment at every start, because a killed process can leave unsynced bytes that recovery reads; newest snapshot, segments it covers removed, gaps refused, torn tail truncated after every check passed, corruption refused). Only exact duraq file names count; any other file in the directory is left alone. `compact`: write a snapshot, then remove what it covers | 112 |
| `duraq/state.py` | `Job`, `State.apply` for the seven record types (M6: EPOCH, with the epoch and whether a follower must ack) (a record that contradicts the state raises `Corruption`), the window of 65,536 completed keys, `State.encode` and `State.decode` in the snapshot format (canonical: bytes that `decode` accepts encode back to themselves) | 160 |
| `duraq/engine.py` | `Engine`: enqueue with idempotency key, lease with a deadline, ack, nack, expiry in `tick(now)`, backoff, dead letters, `dead_list`, `dead_drop`, `stats`, admission limits. `segment_bytes` must be above 24, the segment header. `commit` rolls the segment when it reaches `segment_bytes` (16 MiB) and compacts when the sealed segments reach `max(segment_bytes, 2 × snapshot)`. Every method returns `(reply, gate_lsn)`. `open_engine(disk, cfg)` recovers the directory into a new state. M6: `promote` and `pair` write EPOCH records | 174 |
| `duraq/protocol.py` | The wire frame: `u32 total_len, u16 header_len`, a JSON header, raw payload bytes. Lengths are checked from the 6-byte prefix before any byte is buffered. Request and reply encoding for the seven ops | 109 |
| `duraq/server.py` | `Server.iterate(wall_ms)`: one loop iteration without sockets (clamp the clock, `tick`, take requests one per connection in turn up to the batch limits, starting where the last iteration stopped, one commit, release the replies whose records are durable). `serve()`: the same on real sockets with `selectors`, one thread, on the given address (default 127.0.0.1); per-connection bounds on unread and unsent bytes, counting the replies of the current iteration; a cap on connections; a client that stops reading is dropped after 10 s on the monotonic clock; a client that shuts down its sending side still gets every reply; a disk error ends the process with code 70. M6: with `--follow` the server is a follower that answers `NOT_LEADER` and connects again after 3 s without a byte from its leader; a leader holds a reply until the follower has acked its records too | 318 |
| `duraq/client.py` | `Client`: blocking, one connection, 5 s timeout per socket operation, `pipeline()` for several requests per round trip. No reply: close the connection and raise `Unknown`, which names the call to retry and holds the replies that arrived before it. Any other exception inside a call also closes the connection | 104 |
| `duraq/__main__.py` | `python -m duraq serve --dir DIR --port PORT [--host HOST] [--max-attempts N]`, with a lock on `DIR/LOCK`. `python -m duraq inspect DIR`: list each file with its LSN range, run recovery on a copy, print the counts and the SHA-256 of the canonical state. Exits 1 if recovery would refuse to start. `DIR` is not changed. M6: `serve --follow HOST:PORT`, `python -m duraq promote --dir DIR` | 158 |
| `duraq/replica.py` | M6. The leader's side: answer a follower's hello (stream, snapshot, `DIVERGED`, or exit as stale), send it the batches it lacks. The follower's side: write and sync each batch, then apply it, then ack; install a snapshot; the `UNSYNCED` file | 255 |
| `tests/simdisk.py` | `SimDisk` and the crash model | 193 |
| `tests/crashenum.py` | `enumerate_crashes` and the standard workload | 77 |
| `tests/zoo.py` | The planted bugs and their runner | 183 |
| `tests/sim.py` | The seeded simulation: scheduler, simulated clock, actors, a simulated network, the real server loop, server crashes, small segments, a count of each fault. M6: `run` takes the simulation class, so SIM2 reuses it | 397 |
| `tests/checker.py` | The history checker, rules H1 to H9, and a count of enqueues that ran but lost their reply | 159 |
| `tests/kill.py` | KILL: the real server on the real disk, killed with SIGKILL and restarted, then the checker | 195 |
| `tests/sim2.py` | M6. SIM2: the simulation with a leader and a follower, each on its own `SimDisk`, crashes of either, partitions of their link, failover and promote, and the G14 checks | 403 |
| `tests/kill2.py` | M6. KILL2: KILL with a leader and a follower process, SIGKILL of either, failover with `promote` | 105 |

`tools/line_budget.py` counts these lines in CI. After the M5 review (2026-12-09) it printed `source 1241 (budget about 1,700), harness 1184 (budget about 800), together 2425 (limit: under 2,500)`. M6 raised the limit to 3,400: replication added 419 lines of source and a second simulation and kill driver of 501 lines (DESIGN.md 11.6 item 24). After M6 `python3 tools/line_budget.py` printed `source 1660 (budget about 1,700), harness 1705 (budget about 800), together 3365 (limit: under 3,400)`. After the M6 review it printed `source 1680 (budget about 1,700), harness 1712 (budget about 800), together 3392 (limit: under 3,400)`: the review's fixes added 20 lines of source and 7 of harness, and the limit was not raised (DESIGN.md 11.6 items 26 to 36).

The glue to the outside checker is not counted in that budget (DESIGN.md 11.5 item 16):

| File | Contents | Lines |
|---|---|---|
| `chaos/adapter.py` | The queue-chaos adapter: `enqueue START END WORK_MS` (one pipeline, key = job id) and `work WORKER_ID` (lease, `START`, sleep, `END`, then ack that attempt; on SIGTERM finish within the grace time, then `CANCEL` and nack) | 94 |
| `chaos/queue-chaos.patch` | 7 lines for `chaos.py` at commit d9b9942: a `duraq` backend and a copy of the broker's log into the output directory | 33 |
| `chaos/Dockerfile`, `.dockerignore` | `python:3.14-slim` by digest, `serve --dir /data --host 0.0.0.0 --port 7711 --max-attempts 1000` as a user that is not root, `STOPSIGNAL SIGKILL` | 14, 4 |
| `chaos/local_check.py` | The harness's own `main()` against a local server, without Docker: restart is SIGKILL and a new `serve` on the same directory; SIGTERM stops what it started | 77 |
| `chaos/summary.py` | The table of a directory of runs; fails on any `lost`, `concurrent` or `dup_unexplained`, a missed fault or a failed enqueue; prints what is needed to read a failure, and the limits of the verdict | 74 |
| `.github/workflows/chaos.yml` | Build, smoke test, 7 faults × 3 seeds, summary, artifact | 102 |
| `tests/test_chaos_local.py` | Short local runs that must pass, a planted adapter bug that must fail, the adapter alone, and `summary.py` | 227 |

The engine reads no clock: time is an argument. `state.py`, `engine.py`, `wal.py` and `recovery.py` import only `struct`, `zlib`, `heapq`, `collections`, `dataclasses`, `typing` and each other. They build no sets and call no `id()`, `hash()`, `open()`, `__import__()`, `eval()` or `exec()`. A test checks this with an allowlist of imports.

A reply must not be sent before the records it was computed from are durable. Each engine method returns the LSN of the last record written so far, and the caller holds the reply until `wal.durable_lsn` reaches it. This covers every reply, including `lease`, `DUP`, `STALE` and `BUSY`. The server does this in each loop iteration: it runs the requests that arrived, commits once (one write, one sync), then sends the replies. Whatever arrives during one sync forms the next batch.

## Guarantees that hold now

Each holds under the simulated disk model below, with the engine driven by the tests or, in SIM, by the real server loop through the wire protocol and a simulated network. KILL adds the real server on the real disk, killed with SIGKILL; that is a process crash only, which keeps the page cache. Durability is not tested against real power loss.

| # | Guarantee (DESIGN.md section 3) | Shown by |
|---|---|---|
| G1, G2 | A job whose enqueue was answered survives every crash; an acked job is never leased again | CE over a queue workload; SIM with H1 and H3; KILL with H1 to H9 (process crash only) |
| G3, G4 | Prefix recovery; corruption is reported, with the limits listed below. Covers the snapshot and sealed segments | CE, FLIP, CODEC, `State.decode` tests |
| G5 | Replaying the log gives the live canonical bytes, and the snapshot plus the records after it gives the same bytes as a full replay | PROP; CE over roll and compaction; SIM at every restart |
| G6 | A crash at any disk operation of recovery, roll or compaction, then recovery, keeps G1 to G5 | CE over the log (with crashes inside recovery) and over roll and compaction (also inside recovery) |
| G7 to G11 | One lease at a time, fencing by attempt number, at-least-once, bounded attempts and backoff, idempotent enqueue, also across compaction and over a network that delays, cuts and reorders frames between connections | SIM with H2 and H4 to H9 and small segments; KILL; PROP; unit tests |
| G12 | Admission: over a limit `enqueue` returns `BUSY` and writes nothing; the limits hold after every command; a full queue still drains | PROP; SIM "full queue drains" (`max_jobs` 2, 100 seeds) |
| G13 | The same seed gives a byte-identical history under a different `PYTHONHASHSEED` | DET |
| G14 | With a follower: a reply means its records are synced on both disks, and after a manual promote the new leader holds every acknowledged record ("Replication" below) | SIM2 with H1 to H9 and the G14 checks; Z20 to Z22; KILL2 (process crash only); `tests/test_replica.py` |

G10 and G12 hold for a fixed configuration. If `max_attempts` is lowered across a restart, a job that already has that many attempts gets one more lease and is then dead. If a limit is lowered below the live count, the count stays above it until it drains (DESIGN.md G10, G12).

The log is bounded by compaction, not by admission. After every commit returns, the segment files hold fewer than `max(segment_bytes, 2 × snapshot bytes) + segment_bytes` bytes. PROP checks this after every command. A crash inside a roll or a compaction can leave the log above the bound until the next roll compacts it. The snapshot is bounded by `max_jobs`, `max_bytes` and the key window. There is no `BUSY` for log size (DESIGN.md 11.3 item 13).

A batch is the unit of write, sync and recovery. Recovery decides between a torn write and corruption with one question: is there a valid batch after the first invalid one? If not, the invalid tail is a torn write and is truncated. If so, recovery refuses to start and names the file and byte offset. Damage with no intact batch after it cannot be told from a torn write and is truncated without a report. That covers damage inside the last batch, and damage that starts earlier and reaches the last batch: every batch from the first damaged one is lost (DESIGN.md G4). The bit-flip test checks single bit flips only.

## Replication: a leader and one follower

Since M6 a second node can keep a copy of the log. One node is the **leader**: clients talk only to it. The other is the **follower**: it receives every batch the leader writes, writes it to its own disk, syncs it, and tells the leader. Roles come from the command line. There is **no consensus and no automatic election**: if the leader dies, nothing happens until an operator runs `promote` on the follower and points clients at it. The design is DESIGN.md section 13; what changed while building it is DESIGN.md 11.6.

### What a reply means

| Situation | A reply means | Shown by |
|---|---|---|
| A leader that never had a follower (as before M6) | The records behind the reply are synced on the leader's disk (G1 to G13 above) | Everything above |
| A follower is attached and in sync | The records are synced on **both** disks (G14). The leader releases a reply only when its own sync and the follower's ack both cover it; the follower acks only after its sync | SIM2 (G14 check at every reply), Z20, Z21, `test_a_paired_leader_replies_only_once_the_follower_has_synced`, `test_the_follower_applies_and_acks_nothing_before_its_sync`, KILL2 |
| The follower falls behind | Replies wait for it, so the leader's latency follows the follower's (B12). The leader sends it what it lacks from its segments; if a compaction removed that, the follower gets a snapshot and then the stream | `test_catch_up_from_segments_then_from_a_snapshot`; SIM2 counts `catchups` and `installs` |
| The follower is down or cut off | Once a follower has attached, the leader stays **paired**: it holds every reply that writes, and clients time out (`Unknown`), until the follower is back or the operator promotes the leader to reply alone (below). A `lease` gets no jobs and writes nothing, so jobs do not use up their attempts unseen. Requests that write nothing are answered while nothing new was written since the follower's last ack, in the same process; after a restart of the leader every reply waits for the follower | `test_a_paired_leader_replies_only_once_the_follower_has_synced`, `test_a_paired_leader_without_its_follower_leases_nothing`; SIM2 (`alone_promotes`, `partitions`) |
| After a failover | The promoted node holds every record whose reply was sent (G14), if the operator keeps the epoch rule of step 3 below. `promote` refuses a follower that knows it may lack one (`UNSYNCED`); a follower one epoch behind does not know it, and only the operator can tell, from the epoch `inspect` prints | SIM2 (G14 check at every promote, H1 to H9 across failovers), KILL2, `test_promote_refuses_a_follower_out_of_sync`, `test_a_follower_leaves_sync_when_its_leader_is_promoted`, `test_the_follower_leaves_sync_before_it_writes_a_newer_epoch`, `test_inspect_and_promote_print_the_epoch` |

Under which model: SIM2 uses the simulated disk model above for both nodes and the simulated network of SIM; KILL2 runs two real processes on one machine and kills them with SIGKILL, which is a process crash only. Nothing here was tested on two machines or against real power loss.

A follower answers every client request with `NOT_LEADER` and the leader's address (`test_a_follower_answers_not_leader_and_runs_nothing`). It keeps a file `UNSYNCED` in its directory from its start until it has caught up with its leader, and again from the moment a leader of another epoch welcomes it (its leader was promoted, perhaps to reply alone), before it writes anything of that epoch; `promote` and a plain `serve` refuse such a directory. On a link with nothing to send, the leader repeats its welcome every second; a follower that hears nothing for 3 s closes the link and connects again, so a link left half open (the leader's host lost power, a long partition) does not hold the pair (`test_a_follower_reconnects_after_silence_and_drops_bad_frames`).

### Running a leader and a follower

```
mkdir -p /tmp/duraq-a /tmp/duraq-b
python3 -m duraq serve --dir /tmp/duraq-a --port 7711                                  # the leader
python3 -m duraq serve --dir /tmp/duraq-b --port 7712 --follow 127.0.0.1:7711          # the follower
```

The follower's first line names its leader: `duraq: serving on 127.0.0.1:7712, last LSN 0, following 127.0.0.1:7711`. A client of the follower gets `('NOT_LEADER', '127.0.0.1:7711')`. The leader writes one EPOCH record when the follower first attaches, so the first job has id 2. A walk-through on 2026-12-09 (a script outside the project that runs these commands on two new empty directories in place of `/tmp/duraq-a` and `/tmp/duraq-b`, Python 3.14.0, run again after the M6 review) printed the lines quoted here and under "Failover by hand".

### Failover by hand

When the leader is gone:

1. Make sure the old leader is stopped and stays stopped: no client may reach it while the follower takes over (see the limits below).
2. Stop the follower: SIGTERM or Ctrl-C.
3. Check the follower's epoch: `python3 -m duraq inspect FOLLOWER_DIR` prints `epoch E` in its `verify` line. E must be the epoch the last `promote` printed (`promoted to epoch E`), or 0 if there was none. A follower whose link was cut while its leader was promoted alone is one epoch behind. It does not know that, and it lacks every reply its leader sent alone: do not promote it. Then `python3 -m duraq promote --dir FOLLOWER_DIR`. It starts a new **epoch**, prints the one it started from, and exits. It refuses (exit 1) if the follower knows it is out of sync (`UNSYNCED`).
4. Start that directory as the leader, and point clients at it.
5. Start the old leader's directory with `--follow` the new leader. If it holds records the new leader lacks (never acknowledged, because they were not on the follower), it receives a snapshot and starts again from it.

In that walk-through the leader got SIGKILL after an enqueue of `photo-17` was answered (`('OK', 2)`). Then: SIGTERM to the follower (exit 0); `python3 -m duraq promote --dir` on the follower's directory printed `duraq: promoted to epoch 1 at LSN 3 (from epoch 0); start it with serve`; `serve` on that directory and port 7711 printed `last LSN 3`; and the old leader's directory, served on port 7712 with `--follow 127.0.0.1:7711`, caught up. On the new leader the same enqueue gave `('DUP', 2)`, and the job was leased and acked. After both stopped, `python3 -m duraq inspect` printed `verify: ok, last LSN 6, epoch 1, paired 1, 0 jobs (0 ready, 0 leased, 0 dead), 1 keys` and the same state hash for both directories.

The same walk-through then promoted both nodes from epoch 1, one after the other, and each acknowledged an enqueue alone. When one followed the other, the leader printed `duraq: DIVERGED: the follower's log (epoch 2, LSN 8) is not a prefix of this one` and kept running, and the follower printed `duraq: DIVERGED, exiting: this node's last batch differs from the leader's, in epoch 2. The operator decides which node keeps its log` and exited with 4.

The same command on the leader lets it reply alone while its follower is away: stop the leader, `promote` its directory, start it again. Replies it held when it stopped are lost; their clients see `Unknown` and retry. When the follower returns it sees the new epoch and stays out of sync until it has caught up.

Exit codes of `serve`: 3 when a follower with a higher epoch connects (this node is a stale leader and must be started with `--follow`), 4 when this follower's log has diverged from its leader's. Other codes are as before.

### What manual failover does not protect against

- **Split brain.** Nothing stops two nodes from serving clients at once. If the old leader still runs after the follower was promoted, and clients reach it:
  - If it was paired (it had a follower; the usual case), it acknowledges no write, because it waits for a follower that is gone. But it still answers requests that write nothing (`stats`, `dead_list`, a `DUP`, `STALE` or `GONE`) from its old state, until the first request that writes, and it answers every `lease` with no job. After a restart it answers none of them until a follower acks. Writes sent to it run there and are discarded when it later follows the new leader.
  - If it replies alone (it was promoted alone, or both nodes were promoted), both nodes acknowledge writes, and each has writes the other lacks.
  The epoch check sees this only **when the two nodes talk again**: a node with a lower epoch that leads exits with 3 when the other connects as its follower; two leaders of the same epoch whose logs differ give `DIVERGED`, and the follower exits with 4. By then clients may have acted on both. duraq has no tool to merge two logs: the operator keeps one directory, and the acknowledged writes only in the other are lost. Stopping the old leader for good (step 1) is the operator's job.
- **Promoting both nodes.** Never run `promote` on both nodes from the same epoch. `DIVERGED` reports it at the first contact if the logs differ at the follower's last batch and the leader still holds that batch in its segments; the test `test_promote_on_both_nodes_is_reported_as_diverged` shows it. Otherwise (the leader compacted past it, or the follower's log ends with a snapshot) the follower gets a snapshot, and its own writes of that epoch are lost without a report (`test_a_follower_whose_last_batch_cannot_be_compared_gets_a_snapshot`). It is not prevented.
- **An unavailable pair.** With one follower, the pair needs both nodes to reply: if either is down and nobody runs `promote`, writes stall.
- **One drive, one machine.** B12 and KILL2 ran both nodes on one machine and one drive. A drive failure would take both copies.
- **Catch-up reads from the start of a segment.** While a follower lags, the leader reads the segment that holds the next record and checks every batch before it, on each turn of its loop. On a full 16 MiB segment of one-record batches one such read took 10 to 111 ms (DESIGN.md 11.6 item 36); clients wait that long.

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

All tests run with `uv run --with pytest --with hypothesis pytest -q`. On 2026-12-09 the suite printed `303 passed` on Python 3.10.4 and on Python 3.14.8 (`uv run --no-project --python 3.10 --with pytest --with hypothesis pytest -q`, and the same with 3.14). With M5, and with `QUEUE_CHAOS` naming a patched checkout of the harness, it printed `320 passed in 163.23s` on Python 3.14.0 and `320 passed in 152.57s` on Python 3.10.21 (load average 12 to 55), with `uv run --no-project --python 3.14 --with pytest --with hypothesis pytest -q` and the same with 3.10; without `QUEUE_CHAOS` the 6 runs of the harness are skipped. M5, its review and the independent check after it added 17 tests (3 in `tests/test_server.py`, 14 in `tests/test_chaos_local.py`); one M5 test, `--max-attempts 0` refused, runs `serve` in a subprocess with a timeout instead of in process. `tests/test_chaos_local.py` and `tests/test_server.py` also printed `63 passed` on Python 3.15.2. On a quiet machine the suite took about 2 minutes before M5; the queue-chaos tests add about 32 s; on the development machine under heavy load (load average 40 to 200) it took between 118 s and 381 s. M4 itself added 74 tests, its review 36 and the independent check after it 6; none was removed or weakened (DESIGN.md 11.4 item 31). After M6, on 2026-12-09, `uv run --no-project --python 3.14 --with pytest --with hypothesis pytest -q` printed `332 passed, 6 skipped in 127.16s` (Python 3.14.0, load average 3.0) and the same with 3.10 printed `332 passed, 6 skipped in 137.73s` (Python 3.10.4); the 6 skipped are the queue-chaos runs, without `QUEUE_CHAOS`. M6 added 18 tests: 11 in `tests/test_replica.py`, `tests/test_sim2.py` (3.4 s), `tests/test_kill2.py` (about 13 s), and 5 zoo cases (Z20 to Z22 and their two named tests on a clean copy). One test from before M6 changed on purpose: a malformed snapshot in `tests/test_state.py` had epoch 1, which M6 makes valid, and now has `paired` 2 instead (DESIGN.md 11.6 item 15). `tests/test_replica.py`, `tests/test_sim2.py`, `tests/test_state.py` and `tests/test_sim.py` also printed `52 passed` on Python 3.15.2. After the M6 review, on 2026-12-09, the same commands printed `348 passed, 6 skipped in 126.83s` (Python 3.14.0, load average 3.3 to 3.8) and `348 passed, 6 skipped in 137.74s` (Python 3.10.4, load average 3.4 to 3.6), and `tests/test_replica.py`, `tests/test_recovery.py`, `tests/test_sim2.py`, `tests/test_sim.py`, `tests/test_state.py`, `tests/test_inspect.py`, `tests/test_crash_wal.py` and `tests/test_crash_compact.py` printed `105 passed in 8.23s` on Python 3.15.2. With the 5 tests of the independent check after the review, and with `QUEUE_CHAOS` set, they printed `359 passed in 157.39s` (Python 3.14.0) and `359 passed in 163.41s` (Python 3.10.21) at load average 2.6. The review added 16 tests: 15 in `tests/test_replica.py` (one of them with two cases) and 1 in `tests/test_recovery.py`. Three pinned tests changed on purpose (DESIGN.md 11.6 items 28 and 33): the `verify` line of `tests/test_inspect.py` now shows the epoch and the paired flag, and the crash-state counts of the two CE workloads grew because recovery now syncs twice. Two existing tests were made stricter: `test_the_follower_refuses_bytes_a_leader_does_not_send` has one more case, and `test_promote_refuses_a_follower_out_of_sync` runs `serve` in a subprocess. None was removed or weakened. A test that runs more than 120 s makes pytest print every thread's stack (`faulthandler_timeout`), so a hang shows where it is. The largest parts: the KILL round (24 to 26 s, mostly kills, restarts and the drain) and the zoo, which starts one pytest process per planted bug and per named test. CI runs the suite on Ubuntu and macOS with Python 3.10, 3.14 and 3.15. The server, client and KILL tests start processes and bind ports on 127.0.0.1. The 187 tests from before M4 are unchanged, except that the pinned DET hashes changed on purpose again (DESIGN.md 11.4 item 13), Z9 now names the CE queue test (11.4 item 16), and rule H4 of the checker was restated for a network (11.4 item 15); its hand-written bad history still fails. Before M4: the 120 tests of M1 and M2 were unchanged in M3, except that the pinned DET hashes changed on purpose (DESIGN.md 11.3 item 17) and the pinned crash-state count of the standard CE workload changed with a recovery fix (11.3 item 24).

| Kind | File | What it checks |
|---|---|---|
| CE | `tests/test_crash_wal.py` | Crash after every disk operation of the workload, check every crash state, and crash again after every operation of the recovery of each state. Invariants I1 to I5 of DESIGN.md 9.2 |
| FLIP | `tests/test_flip.py` | Flip every bit of a small synced log. Header or a non-last batch: `Corruption` at that batch's offset. Last batch: truncated. M3: every bit of a directory with a snapshot, a sealed segment and an active segment. A snapshot flip is refused at offset 0 or 48, a sealed segment flip at the batch it hits |
| FAULT | `tests/test_fault.py` | Make each sync fail in turn. The workload must stop with `OSError`, nothing after the failed sync is acknowledged, every acknowledged record survives every crash state. A commit after a failed one raises |
| CODEC | `tests/test_codec.py` | Header and batch round trips, single bit flips rejected, the validity rules of DESIGN.md 5.2 and 5.3, the 4 MiB limit of `Wal.append` on both sides, scanning arbitrary bytes never raises |
| DIFF | `tests/test_realdisk.py` | Random operation sequences, with rename, give the same bytes, names and errors on `RealDisk` and `SimDisk`. A rename keeps the open descriptor and closes the one of a file it replaces. Spy tests: which sync call `RealDisk` makes in each mode and which file it reaches; the file stays open from write to sync. Short writes, unknown sync mode, a log reopened by a new `RealDisk` is appended at its end, a `RealDisk` used after `close` |
| Recovery | `tests/test_recovery.py` | A gap in LSNs, a header that names another LSN, a leftover `*.tmp` file, a full 4 MiB batch, both sides of the LSN test in the later-batch search, a payload buffer changed after `append`. M3: the newest snapshot wins and the files it covers go, a snapshot with no segment, a snapshot whose name does not match its LSN, gaps and overlaps between snapshot and segments, a log that ends before the snapshot (also by one record), a torn tail in a sealed segment, short segment files, a roll with records pending, the unlink of a torn new segment is synced before a later roll, a refused directory keeps its bytes, files with other names (a backup `seg-...log~`, `notes.tmp`) are left alone, a snapshot under both its `.tmp` and its final name. M6 review: recovery syncs what a process crash left unsynced, an appended batch and a new segment's name |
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
| SIM | `tests/test_sim.py` | 200 seeds through the simulation and the checker, with the real server loop, the wire protocol, a simulated network, and segments of 150, 400 or 1,500 bytes. Every run ends drained. At every restart, snapshot plus suffix equals a full replay of what was committed. Each fault below is counted where it is injected, including crashes inside a compaction, and every count must be above zero over the 200 seeds. A disk outside the model that loses the last committed record must fail the restart check. `pytest --seed N tests/test_sim.py::test_sim_seeds` repeats one seed |
| SIM full | `tests/test_sim.py` | 100 seeds with `max_jobs` 2 and `max_bytes` 20. Each seed must get `BUSY` at least once, drain, and break no rule |
| DET | `tests/test_sim.py` | Seeds 3, 11 and 42 in two subprocesses with `PYTHONHASHSEED` 0 and 987654 give the same history hashes, and the hashes are pinned. The import allowlist of DESIGN.md 11.2 item 24 |
| PROTOCOL | `tests/test_protocol.py` | Request and reply round trips (hypothesis); every cut of a frame waits for more bytes; every changed byte and arbitrary bytes give only `FrameError`, a frame that waits, or `ValueError`; hostile lengths are refused from the 6-byte prefix; bad headers (not an object, an id that is `true`, `-1`, `1.0`, `"7"` or above 2^63, 60,000 nested brackets) and bad arguments; lists cut at 256 jobs; `lease_ms` relative to the server's clock |
| SERVER | `tests/test_server.py` | Without sockets: a pipeline shares one commit and replies in order; no reply leaves when the commit fails; a partial frame waits; a bad frame gets `BAD_REQUEST` and closes; bad arguments keep the connection; batch limits by records and bytes, with connections served in turn; no request runs for a connection with more than 1 MiB unsent; the clock clamp; one accept event takes every waiting connection. With the real server in a subprocess on port 0: a client round trip and a clean restart; a server stopped with SIGSTOP gives `Unknown` after the timeout, and the retry with the same key gets `DUP` and the same job; a refused connection is `OSError`, not `Unknown`; a cut frame harms no one; a client that stops reading stalls no one and is dropped; a disk error ends the process with 70 and no reply; a missing directory or a taken port exits with 2; SIGTERM exits 0 and frees the port; `serve` binds 127.0.0.1 unless `--host` names another address; `--max-attempts` sets when a job is dead, and a value below 1 is refused |
| KILL | `tests/test_kill.py`, `tests/kill.py` | One round of 20 SIGKILLs of the real server at random moments, with real clients; restart on the same port; drain; the checker on the whole history. Process crash only |
| JUDGE | `tests/test_chaos_local.py` | With `QUEUE_CHAOS`: the pinned queue-chaos harness against a local server (below), six short runs: a mix of kill, term, pause and restart that must pass, with each restart recovering the jobs and a worker running several jobs at once; a run without faults that completes each job once; a `term` run that must print `CANCEL` and nack; a partition that is not counted; SIGTERM that stops the server and the workers; and an adapter that acks before `START`, which must lose jobs. Without the harness: a worker that leases its own job again acks only its own run, and `summary.py` fails a run with a missed fault, a failed enqueue, no exit code, a `dup_unexplained` job or an empty directory, and an enqueue that is run again exits 0 on `DUP` |
| REPLICA | `tests/test_replica.py` | M6, a leader's server and a follower in one process: the EPOCH record and the snapshot fields; the follower's batches equal the leader's byte for byte, with the same state; a paired leader holds replies while the follower is away; the follower applies and acks nothing before its sync; bytes a leader does not send are refused; `NOT_LEADER`; catch-up from segments, then from a snapshot after a compaction; a follower leaves sync when its leader is promoted; `promote` on both nodes gives `DIVERGED` and wipes nothing; a promoted node refuses an older leader's stream (Z22); `promote` and `serve` refuse a directory with `UNSYNCED`. From the M6 review (DESIGN.md 11.6 items 26 to 35): two hellos in one iteration; every crash state of the receive that changes epoch, and of a catch-up of a follower in sync; the epoch in `inspect` and `promote`; a last batch that cannot be compared gets a snapshot; the heartbeat, and a reconnect after 3 s of silence on a real socket; a closed connection with held replies is dropped; a paired leader without its follower leases nothing; a snapshot install, a follower ahead in the same epoch, a follower in sync that does not recover, a follower two epochs behind, and a last batch that ends a sealed segment |
| SIM2 | `tests/test_sim2.py` | M6: 300 seeds of SIM with two nodes (below), H1 to H9, G5 at every start, the G14 checks, the same state on both nodes at the end. Every fault count must be above zero |
| KILL2 | `tests/test_kill2.py`, `tests/kill2.py` | M6: 12 SIGKILLs of a leader or follower process with failover by `promote`, then the checker and the two directories compared. Process crash only |
| ZOO | `tests/test_zoo.py` | Each planted bug makes its named test fail, and each named test passes on an unchanged copy |

The standard CE workload is 20 commits of 1 to 5 records, sizes 0 to 700 bytes, seed 1. Measured with `uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload`, after the M6 review (Python 3.14.0):

`CE standard workload: 3651 crash states checked {'inside recovery': 3070, 'after workload ops': 581} in 0.3 s`

That is 581 states after the workload's operations and 3,070 states after crashes inside the recovery of those states. It was 580 and 2,407 from the M3 review to the M6 review; recovery now syncs the directory and the last segment at every start (DESIGN.md 11.6 item 33), so it has two more operations to crash at. The test requires exactly these numbers, so a smaller crash model fails it. The same file also runs 25 small hypothesis-generated workloads through the same enumeration, and 300 `crash_random` states.

The queue workload of CE (`uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_queue.py::test_ce_queue_workload`) printed `CE queue workload: 174 crash states checked in 0.0 s` after the M6 review (173 before).

CE over roll and compaction (`uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_compact.py::test_ce_compaction_workload`) printed:

`CE compaction workload: 2820 crash states checked {'inside recovery': 2416, 'after workload ops': 404} in 0.1 s`

The test requires exactly these numbers too. They were 1,636 and 403 before the M6 review, for the same reason as above. The workload rolls four times and compacts three times, once in the middle of a segment, so a snapshot falls on a record that is still in a segment. Its reply driver sends a held reply as soon as `durable_lsn` reaches its gate, checked after every operation, not only after a commit. Without that, a gate that is too low would never show.

### The simulation and the checker

`tests/sim.py` runs one `random.Random(seed)`, an event heap ordered by `(time, seq)`, and a simulated clock. Each seed draws its settings: `max_attempts` 1 to 4, backoff base 10, 50 or 200 ms (cap 1 s), `max_jobs` 5 or 1,000, `max_leased` 2 or 1,000, `segment_bytes` 150, 400 or 1,500, 1 to 3 producers of 5 to 30 jobs each, 1 to 4 workers. The small segments make every seed roll, and most compact.

- The server is `duraq.server.Server`, the same code as the real server. Every 1 to 5 ms it runs one `iterate`: clamp the clock (`now = max(wall clock, last now)`), `tick(now)`, run the complete requests in the connections' buffers up to the batch limits, `commit`, release the replies whose gate is durable. Each seed draws the batch limits: 1, 3 or 4,096 records, and 100 bytes or 1 MiB.
- Each actor has its own connection, and requests and replies travel as frames of `duraq.protocol`. The network keeps each connection in order, as TCP does, and delays each frame by 0 to 5 ms, or 3% of frames by 50 to 2,000 ms, so frames on different connections overtake each other. 2% of requests and 2% of replies are cut, also in the middle of a frame, and the connection closes. A client with no reply after 1,000 ms closes its connection and records an unknown outcome; requests still on the way arrive and run anyway. Like TCP, the network never duplicates a frame and never reorders frames within one connection; duplicates come only from client retries and the actors' duplicate sends.
- Producers retry with the same key until `OK` or `DUP`, and send a duplicate request 5% of the time. Each key has a payload of its own.
- Workers lease 1 to 3 jobs with `lease_ms` 100, 300 or 1,000. Per job they ack, nack (10%), or pause past the lease and then ack (10%). A worker crashes and loses its jobs 5% of the time. An ack or nack without a definite reply is retried.
- An operator lists dead jobs and drops about half of them, so that dead jobs cannot fill `max_jobs` for good.
- Faults: a server crash at 2% of the steps, 0, 1, 2 or 3 to 12 disk operations into the step, so before, inside or after the commit, or inside a roll or a compaction; if the step's commit will roll and compact, the crash is put 6 to 12 operations in, inside the compaction (DESIGN.md 11.4 item 30); the disk then becomes one state from `SimDisk.crash_random`, and every held reply is lost. 30% of restarts set a crash point inside recovery. Before the M6 review recovery wrote only when it repaired something, so in 200 seeds it crashed inside recovery 3 times; since the review every start syncs the directory and the last segment, and the same seeds crashed inside recovery 402 times. CE enumerates these crashes.
- At every restart: recovery must end at or after the last commit that returned and include no record that was never written, and the recovered state must equal a full replay of the records committed so far (G5). A server crash closes every connection. The wall clock jumps by up to 2 s either way every 0.1 to 2 s, but not while a nack is on its way (DESIGN.md 11.4 item 14). `last now` is not kept across a restart.
- After 1 to 5 s of simulated time the faults stop. The run ends when every job is acked, dropped or dead, every client has its answer, and the server holds no connection whose client end is closed (a leaked connection never drains). A last `dead_list` is the end state for H1.

The checker reads only the client-side history: invoke, reply, refused, lost, and crash markers, with wall-clock times. Rules on time use the server's own times from lease replies (grant time = deadline − `lease_ms`), and the invoke time of a nack, which the server read no earlier. H1 is checked in its drained form. H7 also checks that a leased job with the payload of a key is that key's job, so a retry after a lost reply that made a second job is seen. Since backoff is never zero, H9 never fails without H8 failing too.

Two things the rules cannot see. No rule sees whether the server clamps its clock (`now = max(wall, last now)`): with the clamp removed, SIM still passes, because H8 uses the nack invoke time, which bounds the server time anyway. Since M4 the unit test `test_clock_is_clamped_and_lease_ms_is_relative` sees it (Z29). And a late ack that wins before the expiry is processed (DESIGN.md D10) is shown by the unit test `test_expiry_retries_after_backoff_and_late_ack_wins_before_expiry`. SIM does not aim at that window: it steps every 1 to 5 ms, and paused workers ack 1 to 1,000 ms after the deadline.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_sim_seeds` printed, after the M4 review (Python 3.14.8):

`SIM: 200 seeds, {'events': 555227, 'crashes': 2976, 'crashes_unsynced': 108, 'jobs': 6955, 'ops': 58638, 'sim_ms': 1045131, 'lost': 3906, 'pauses': 369, 'nacks': 798, 'worker_crashes': 144, 'dup_enqueues': 261, 'dup_finishes': 171, 'jumps_back': 243, 'recovery_crashes': 3, 'recovery_repairs': 48, 'busy': 4458, 'rolls': 3290, 'compactions': 955, 'maintenance_crashes': 24, 'compaction_crashes': 13, 'snapshot_restarts': 2441, 'timeouts': 23, 'late_requests': 13, 'cut_requests': 501, 'cut_replies': 507, 'partial_requests': 462, 'partial_replies': 481, 'reordered': 1853, 'jumps_deferred': 699, 'batch_limited': 15693, 'jobs_with_lost_reply': 375}`

That is 200 seeds, 555,227 events, 2,976 server crashes, 6,955 jobs, 58,638 client operations and 1,045 s of simulated time, with no rule broken and every run drained. Only 108 of the crashes hit a server with records not yet synced: steps run every 1 to 5 ms and most have nothing pending. The other counts are the faults and what they reached: 3,906 requests with an unknown outcome (lost with a crash, a cut or a timeout), 369 workers paused past their lease, 798 nacks, 144 worker crashes, 261 duplicate enqueues, 171 duplicate acks or nacks, 243 backward clock jumps, 3 crashes inside recovery, 48 recoveries that repaired something, 4,458 `BUSY` replies, 3,290 rolls, 955 compactions, 24 crashes inside a roll or a compaction after the batch was synced (13 inside a compaction; 3 before the review aimed crashes there), and 2,441 restarts from a snapshot. The network: 23 client timeouts, 13 requests that arrived after their client gave up and ran anyway, 501 cut requests, 507 cut replies, 462 requests and 481 replies cut in the middle of a frame, 1,853 requests that arrived after a later one, 699 clock jumps deferred while a nack was on its way, and 15,693 iterations stopped at a batch limit. 375 jobs were made by an enqueue whose reply was lost, and found again by a retry with the same key (`DUP`). The test fails if any of these counts is zero.

After the M6 review (Python 3.14.0, 2026-12-09) the same command printed:

`SIM: 200 seeds, {'events': 554932, 'crashes': 2980, 'crashes_unsynced': 107, 'jobs': 6955, 'ops': 58631, 'sim_ms': 1044530, 'lost': 3906, 'pauses': 369, 'nacks': 795, 'worker_crashes': 145, 'dup_enqueues': 261, 'dup_finishes': 170, 'jumps_back': 243, 'recovery_crashes': 402, 'recovery_repairs': 48, 'busy': 4458, 'rolls': 3290, 'compactions': 955, 'maintenance_crashes': 24, 'compaction_crashes': 13, 'snapshot_restarts': 2445, 'timeouts': 23, 'late_requests': 13, 'cut_requests': 500, 'cut_replies': 507, 'partial_requests': 461, 'partial_replies': 481, 'reordered': 1854, 'jumps_deferred': 699, 'batch_limited': 15695, 'jobs_with_lost_reply': 376}`

The crashes inside recovery went from 3 to 402, because every start now writes (two syncs). A recovery that repaired something is counted when it did more than those two syncs: 48, as before. The other counts moved by less than 1%.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_full_queue_drains` (100 seeds, `max_jobs` 2, `max_bytes` 20) printed 602,304 events, 1,415 server crashes, 3,645 jobs, 11,329 `BUSY` replies, 2,062 rolls, 773 compactions and 6 crashes inside a compaction. Every seed got `BUSY`, drained and broke no rule.

Seeds 0 to 3,999 also passed after the M4 review, each checked by the checker, with a one-off loop over `sim.run` and `checker.check` in blocks of 200 (a script outside the project, Python 3.14.8): 11,236,671 events, 60,440 server crashes (2,126 with unsynced records), 139,465 jobs, 580 client timeouts, 11,108 cut requests, 9,828 cut replies, 40,512 reordered requests, no rule broken. Every count was above zero in each of the 20 blocks; crashes inside a compaction were 7 to 19 per block.

Before M3, `uv run python bench/sim_bench.py --runs 1 --seeds 10000` ran seeds 0 to 9,999 of the M2 simulation, with the checker, in 23.8 s: 20,669,135 events, 151,664 server crashes (7,970 with unsynced records), 350,440 jobs, no rule broken. It was not rerun for M3 or M4. After the M4 review the histories of seeds 3, 11 and 42 have the same hashes on Python 3.10.4, 3.14.8 and 3.15.2 (`PYTHONPATH=. python tests/sim.py 3 11 42`), and DET pins them. The hashes of seeds 3 and 42 changed in the review, on purpose: the server now rotates its connections, and crashes are aimed into compactions (DESIGN.md 11.4 items 25 and 30).

### SIM2: two nodes, failover and promote

`tests/sim2.py` runs the simulation above with two nodes, each with its own `SimDisk`, and keeps everything else: the clients, the workers, the network and the faults. The follower is `duraq.replica.Follower`, and its link to the leader goes through the simulated network with the same delays. Added faults: crashes of the follower, also inside a write, a snapshot install and recovery; partitions of the link between the nodes, which cut it and refuse new connections for 0.1 to 3 s (clients still reach the leader); and an operator. When the leader crashes, and the follower's directory has no `UNSYNCED` and its epoch is the one the last `promote` printed (the rule of step 3 under "Failover by hand"), the operator fails over in half the cases: it stops the follower, runs `promote` on its disk (which can crash too, and is then run again), starts it as the leader, and starts the old leader as its follower. When a paired leader waits for a follower that is away, the operator sometimes promotes the leader so that it replies alone. It never promotes both nodes, and clients reach only the node it names.

Checks, besides H1 to H9 on the whole history across failovers and G5 at every start of either node:

- **G14, first half:** a paired leader releases a reply only if the other node holds at least as many synced records as the reply's gate, and the same record at the gate. Earlier records are not compared at each reply; the end check and the second half compare them.
- **G14, second half:** a promoted node holds every record that a released reply covered.
- **The end:** both nodes hold the same canonical bytes at the same LSN.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim2.py` (300 seeds, Python 3.14.0, 2026-12-09, after the M6 review) printed:

`SIM2: 300 seeds, {'events': 1023536, 'crashes': 4477, 'crashes_unsynced': 189, 'jobs': 10155, 'ops': 107227, 'sim_ms': 1695615, 'lost': 9999, 'pauses': 350, 'nacks': 1174, 'worker_crashes': 152, 'dup_enqueues': 291, 'dup_finishes': 132, 'jumps_back': 380, 'recovery_crashes': 1435, 'recovery_repairs': 2111, 'busy': 5268, 'rolls': 5463, 'compactions': 1587, 'maintenance_crashes': 0, 'compaction_crashes': 0, 'snapshot_restarts': 0, 'timeouts': 123, 'late_requests': 39, 'cut_requests': 807, 'cut_replies': 666, 'partial_requests': 747, 'partial_replies': 614, 'reordered': 3812, 'jumps_deferred': 618, 'batch_limited': 31627, 'failovers': 1433, 'alone_promotes': 76, 'promote_crashes': 180, 'partitions': 195, 'follower_crashes': 494, 'receive_crashes': 153, 'installs': 838, 'paired_releases': 57327, 'catchups': 1428}`

The test fails if any of these counts is zero: `crashes`, `crashes_unsynced`, `follower_crashes`, `receive_crashes`, `recovery_crashes`, `recovery_repairs`, `failovers`, `alone_promotes`, `promote_crashes`, `partitions`, `installs`, `catchups`, `paired_releases`, `compactions`, `timeouts`, `jumps_back`. A failing seed repeats with `pytest --seed N tests/test_sim2.py`. Three counts of SIM are always 0 in SIM2, because its leader crashes are drawn per step without aiming at a compaction: crashes inside a roll or compaction, and restarts from a snapshot are not counted there (compactions happen: 1,587 in these seeds).

The long form, `PYTHONPATH=.:tests uv run python tests/sim2.py 0 10000` (Python 3.14.0, 2026-12-09, load average about 3, 115.7 s), printed:

`SIM2: seeds 0 to 9999, 0 failed, {'events': 33857668, 'crashes': 152063, 'crashes_unsynced': 6741, 'jobs': 351831, 'ops': 3379332, 'sim_ms': 57914204, 'lost': 360043, ..., 'recovery_crashes': 15853, 'recovery_repairs': 72492, 'busy': 215461, 'rolls': 182320, 'compactions': 55721, ..., 'timeouts': 7478, ..., 'failovers': 50623, 'alone_promotes': 2318, 'promote_crashes': 3241, 'partitions': 7216, 'follower_crashes': 16027, 'receive_crashes': 5027, 'installs': 22535, 'paired_releases': 1980660, 'catchups': 58218}`

That is 10,000 seeds with no rule broken: 50,623 failovers, 2,318 leaders promoted to reply alone, 3,241 crashes inside `promote`, 7,216 partitions, 152,063 leader crashes, 16,027 follower crashes (5,027 of them while it received a batch), 22,535 snapshot installs, 58,218 catch-ups from segments, and 1,980,660 replies released by a paired leader, each checked against the other node's disk. An earlier run of the same command found two seeds (4960 and 6063) in which the simulation itself closed one replication connection twice; that was a bug of `tests/sim2.py`, fixed before this run. Before that, while M6 was being built, the simulation found the defect of DESIGN.md 11.6 item 3 (four seeds) and two in the operator and the follower's snapshot install.

After the M6 review the same command (Python 3.14.0, 2026-12-09, load average 3.8 to 3.9, 116 s, with KILL2 running beside it) printed:

`SIM2: seeds 0 to 9999, 0 failed, {'events': 34533093, 'crashes': 150862, 'crashes_unsynced': 6409, 'jobs': 352159, 'ops': 3536855, 'sim_ms': 57692841, 'lost': 343554, ..., 'recovery_crashes': 47879, 'recovery_repairs': 72484, 'busy': 212050, 'rolls': 178496, 'compactions': 54103, ..., 'timeouts': 6174, ..., 'failovers': 49941, 'alone_promotes': 2335, 'promote_crashes': 5813, 'partitions': 7175, 'follower_crashes': 16089, 'receive_crashes': 5179, 'installs': 28117, 'paired_releases': 1893602, 'catchups': 49586}`

No rule broken in 10,000 seeds, with the operator of the review: it fails over only to a follower without `UNSYNCED` whose epoch is the last promote's. Without the epoch condition, seeds 0 to 299 alone had 14 failures (DESIGN.md 11.6 item 28). More installs (28,117 against 22,535) and fewer catch-ups from segments (49,586 against 58,218), as expected now that a follower whose last batch the leader cannot compare gets a snapshot (11.6 item 29); not traced seed by seed.

### KILL: the real server, killed with SIGKILL

`tests/kill.py` starts the server in a subprocess on the real disk, with 4 KiB segments so that it rolls and compacts. Two producers, three workers and an operator run in threads with the real client and record every call. The workers ack, nack 10% of their jobs, and pause past the lease for 5%. Every 0.05 to 0.5 s the server gets SIGKILL and is restarted on the same port. After the last kill the queue drains, and the checker judges the whole history with rules H1 to H9. **Process crash only**: a killed process keeps the page cache, so this cannot find a missing sync (with Z1 planted it still passes, above). What it does test is recovery, restart and the client's unknown outcomes on real files and sockets.

`PYTHONPATH=.:tests python3 tests/kill.py 50 20` (Python 3.14.8, 2026-12-09, after the M4 review, load average 49 when it started and 170 when it ended) printed, as its last line:

`KILL (process crash only): 50 rounds, 0 failed, {'ok': 111587, 'unknown': 4128, 'error': 13066, 'pauses': 2303, 'kills': 1000, 'jobs': 34671, 'dead': 20, 'lost_replies': 698, 'stale_acks': 3730}, 1191 s`

That is 1,000 kills in 50 fresh directories, 34,671 jobs, 111,587 replies, 4,128 calls whose outcome was unknown because a kill cut them, and 13,066 calls refused while the server was down (nothing was sent). 698 enqueues ran but lost their reply to a kill, and their retry found the job (`DUP`); 3,730 acks were answered `STALE` because the lease had ended. Every round drained and broke no rule. The full output is in `bench/results/kill-2026-12-09.txt`. KILL never kills during recovery: a restart waits for the server's first line, which comes after recovery; SIM and CE crash inside recovery. The suite runs one round of 20 kills (`tests/test_kill.py`) and requires lost replies, `STALE` acks, more than 50 jobs and a snapshot file, so a loop that sends SIGTERM, never pauses or never compacts fails it.

### KILL2: a leader and a follower process, killed with SIGKILL

`tests/kill2.py` is KILL with two server processes on loopback, a leader and its follower, each with its own directory and 4 KiB segments. The clients always use the leader's port. Each cycle sends SIGKILL to the leader or the follower. A killed follower starts again at once. After a killed leader, when the follower's directory has no `UNSYNCED` within 2 s, the operator fails over the first time and then in half the cases: SIGTERM to the follower, `python -m duraq promote --dir`, the follower's directory serves on the leader's port, and the old leader's directory starts as its follower; otherwise the leader restarts on its own directory. After the drain the checker judges the history, then both processes stop and the two directories must recover to the same canonical state at the same LSN. **Process crash only**, as KILL.

`PYTHONPATH=.:tests python3 tests/kill2.py 10 50` (Python 3.14.8, 2026-12-09, load average 3.2 when it started and 4.1 when it ended, with SIM2 running beside it) printed, as its last line:

`KILL2 (process crash only): 10 rounds, 0 failed, {'ok': 32448, 'follower_kills': 271, 'unknown': 1127, 'pauses': 705, 'error': 1574, 'failovers': 87, 'lsn': 36651, 'kills': 500, 'jobs': 10462, 'dead': 6, 'lost_replies': 221, 'stale_acks': 1137}, 408 s`

That is 500 kills (271 of the follower, 229 of the leader), 87 failovers with `promote`, 10,462 jobs and 32,448 replies, with no rule broken, and each round ended with both directories at the same LSN and state. The suite runs one round of 12 kills (`tests/test_kill2.py`) and requires at least one failover, one follower kill and more than 50 jobs. After the M6 review the same command (Python 3.14.0, 2026-12-09, load average about 3.9 when it started and 2.7 when it ended, with SIM2 and the zoo running beside it for part of the time) printed:

`KILL2 (process crash only): 10 rounds, 0 failed, {'ok': 37119, 'unknown': 1282, 'error': 12195, 'failovers': 124, 'pauses': 825, 'follower_kills': 239, 'lsn': 40227, 'kills': 500, 'jobs': 11401, 'dead': 10, 'lost_replies': 269, 'stale_acks': 1330}, 515 s`

That is 500 kills (239 of the follower), 124 failovers and 11,401 jobs, with no rule broken and both directories equal after each round. Its kill decisions now draw from a generator of their own (DESIGN.md 11.6 item 35). The review saw the one-round test fail with no failover in 3 of 14 runs; after the fix, `tests/test_kill2.py` passed 6 runs of 6, with 3 to 5 failovers each (11 to 19 s).

CI is configured in `.github/workflows/ci.yml` (Ubuntu and macOS, Python 3.10, 3.14 and 3.15). Its first run, on 2026-12-08, passed on all six jobs. CI passed again on all six jobs on the M5 code (commit 0172941), and the chaos workflow built the Docker image and ran on ubuntu-latest (below). CI also runs `tools/line_budget.py`, and checks out the pinned queue-chaos with its patch so that the queue-chaos tests run (`QUEUE_CHAOS=.queue-chaos`). On Linux, `RealDisk` uses `os.fsync` and the Z0 entry is skipped.

## The outside checker: queue-chaos

[queue-chaos](https://github.com/biplabku/queue-chaos) is a fault-injection harness for job queues, written by someone else. It starts the broker in Docker, runs workers through an adapter, injects faults, and judges the timeline that the workers print. It does not read duraq's code or files. duraq uses it at commit d9b99426f2cb1d92f1c0fa6fdfea179f3e590ff1 (version 1.1.1) with a patch of 7 lines (`chaos/queue-chaos.patch`), because the harness has no option for a broker that is not in its table. The patch adds a `duraq` backend and saves the broker's log; nothing in the verdict code is changed. DESIGN.md 11.5 lists what the harness requires and every difference from the plan.

What it judges, per job: `lost` (never completed), `concurrent` (two runs overlapped while no worker was frozen past its lease), and `dup_unexplained` (completed twice with no kill, pause, restart or partition to explain it). `dup_complete`, `lease_overlap` and `redelivered` are reported and allowed. The run fails if any of the three is above zero; the harness's own exit code covers only the first two, so `chaos/summary.py` checks the third. It also fails a run in which a fault was not injected (the harness logs `FAULT_ERROR` and goes on) or an enqueue failed (`ENQ_RETRY`: the producer stalls, and duplicates of those jobs are excused), and it prints the limits below under its table.

What it cannot judge here (DESIGN.md section 12 and 11.5 item 15):

- A broker restart is a process crash (`STOPSIGNAL SIGKILL`). The page cache survives, so it cannot find a missing sync. With the sync planted out of the log (Z1), the local restart runs passed. Durability under power loss rests on CE and SIM alone.
- In the container the server runs on Linux, so `F_FULLFSYNC` is never used there.
- The producer is never cut off and is held back during a restart, so no enqueue is ever retried after an unknown outcome. With the idempotency key dropped by the server (Z23), the runs passed.
- A duplicate near a restart is explained by its rules. A recovery that forgot every ack made 376 jobs run twice in one restart run, and the run passed.
- So it judges leases, redelivery, reconnection, worker shutdown and recovery of the queue as a whole, from outside. With the study settings the term and mix runs below printed no `CANCEL`: the jobs end within the grace time. The `CANCEL` and nack path runs in the short `term` test below. It is a small project; its verdict is an outside opinion, not an authority.

**Results in CI.** `.github/workflows/chaos.yml` runs none, kill, term, pause, broker-restart, partition and mix with seeds 1 to 3 on Ubuntu, with the harness's study settings (`--rate 20 --faults 3 --workers 3 --concurrency 4 --stuck-ms 10000 --pause-s 15 --partition-s 15 --fault-window 30 --drain 60`). The outputs of its run 48225927357 (2026-12-09, ubuntu-latest, commit 0172941, before M6) are committed unedited under [`chaos/results/`](chaos/results/README.md). None of its 21 runs was bad: no lost, concurrent or unexplained duplicate job, no missed fault and no failed enqueue.

**Local results, without Docker.** Docker does not run on the development machine. `chaos/local_check.py` runs the harness's own code against a local `python -m duraq serve`; only the Docker calls are replaced, and a restart is SIGKILL and a new `serve` on the same directory. Partitions need Toxiproxy and are not emulated, so `mix` here draws from kill, term, pause and broker-restart. On 2026-12-09, after the review fixes, Python 3.14.0 on macOS, load average 8 to 12, the same settings as CI, 6 lanes in parallel (each lane with its own copy of the harness and its own `QC_INSTANCE`, because the harness keeps one pidfile per instance), each run as

```
mkdir -p OUT/FAULT/seedSEED
python chaos/local_check.py QUEUE_CHAOS_DIR --fault FAULT --seed SEED --rate 20 --faults 3 --workers 3 \
  --concurrency 4 --stuck-ms 10000 --pause-s 15 --partition-s 15 --fault-window 30 --drain 60 \
  [--mix kill,term,pause,broker-restart] --out OUT/FAULT/seedSEED > OUT/FAULT/seedSEED/stdout.txt 2>&1
echo $? > OUT/FAULT/seedSEED/exit_code
python chaos/summary.py OUT
```

| Fault | Seed | Exit | Jobs | Faults | Completed once | lost | concurrent | dup_unexplained | dup_complete | lease_overlap | redelivered |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 1, 2, 3 | 0 | 600 each | 0 | 600 each | 0 | 0 | 0 | 0 | 0 | 0 |
| kill | 1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 |
| kill | 2 | 0 | 600 | 3 | 599 | 0 | 0 | 0 | 1 | 0 | 11 |
| kill | 3 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 12 |
| term | 1, 2, 3 | 0 | 600 each | 3 | 600 each | 0 | 0 | 0 | 0 | 0 | 0 |
| pause | 1 | 0 | 600 | 3 | 592 | 0 | 0 | 0 | 8 | 4 | 0 |
| pause | 2 | 0 | 600 | 3 | 592 | 0 | 0 | 0 | 8 | 4 | 0 |
| pause | 3 | 0 | 600 | 3 | 588 | 0 | 0 | 0 | 12 | 12 | 0 |
| broker-restart | 1, 2, 3 | 0 | 600 each | 3 | 600 each | 0 | 0 | 0 | 0 | 0 | 0 |
| mix | 1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 |
| mix | 2 | 0 | 600 | 3 | 592 | 0 | 0 | 0 | 8 | 4 | 0 |
| mix | 3 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 8 |

`summary.py` printed `None of 18 runs is bad: no lost, concurrent or dup_unexplained job, no missed fault, no failed enqueue.`, with no worker exit and no enqueue retry. Each restart recovered the jobs of the server before it (for broker-restart seed 1 the servers started at LSN 0, 174, 1,048 and 1,599). Earlier full sets of the same 18 runs, before the review fixes, passed too. The duplicates are expected: a killed worker's jobs run again after their lease ends (10 s), and a worker paused for 15 s finishes jobs whose leases were already given to another worker. `dup_complete`, `lease_overlap` and `redelivered` depend on timing and change from run to run (kill seed 1 had 4 duplicates in one earlier set and none here); `lost`, `concurrent` and `dup_unexplained` were 0 in every clean run.

**The verdict can fail.** Bugs planted in copies, each one line, run with `local_check.py`, the settings above and seed 1, on 2026-12-09 after the review fixes:

| Planted bug | The change | Fault | Exit | Result |
|---|---|---|---|---|
| The adapter acks before it prints `START` | `client.ack(job_id, attempt)` before `emit("START", ...)` in `chaos/adapter.py` | `kill --phase start` | 1 | caught: `lost=7` (5 to 7 over three runs) |
| The server's lease lasts 1 ms | `deadline = now + 1` in `Engine.lease` | none, `--rate 2 --work-ms 3000` | 1 | caught: `concurrent=12 dup_unexplained=60` (concurrent 12 to 16 over three runs) |
| The same, at the study rate | the same | none | 0 | caught by `summary.py` only: `dup_unexplained=600`. In one run of the review the producer stalled instead (20 jobs, `ENQ_RETRY` lines); `summary.py` now fails that too |
| The adapter never acks | `client.ack(*done[0])` replaced by `0` | none | 0 | caught by `summary.py` only: `dup_unexplained=600` |
| The server drops the idempotency key (Z23) | the enqueue key replaced by `b""` in `protocol.request_args` | broker-restart; kill | 0; 0 | not caught |
| The log never syncs (Z1) | the segment sync removed from `Wal.commit` | broker-restart | 0 | not caught |
| Recovery skips every ACK record | `if lsn > snap_lsn and rtype != 3:` in `recovery.py` | broker-restart | 0 | not caught: `dup_complete=376` (372 in another run), all explained by the restarts |

The test suite runs a short form when `QUEUE_CHAOS` names a patched checkout (CI sets it): six runs of the harness and the first planted bug (`tests/test_chaos_local.py`, JUDGE in the table above). On 2026-12-09 `QUEUE_CHAOS=QC uv run --with pytest --with hypothesis pytest -q tests/test_chaos_local.py` printed `10 passed in 32.09s` (Python 3.14.0, load average 7 to 10): about 6 to 7 s for each run of the harness, 3 s for the adapter alone.

## Bug zoo

Each entry is an exact text replacement applied to a copy of the source (DESIGN.md D18). The named test must fail, and its output must contain the expected failure text, so an unrelated error does not count as a catch. Measured with `uv run --with pytest --with hypothesis python tests/zoo.py` (Python 3.14.0), after the M6 review, on 2026-12-09, at load average about 4, with KILL2 running beside it. Every entry was caught. Z3 now removes only the truncate of recovery step 7: the sync after it became the sync every start does (DESIGN.md 11.6 item 33). Z22 was reworded: it was planted in the leader's stale check all along, as the test name says.

| # | Planted bug | Test | Caught | Case that failed | Seconds |
|---|---|---|---|---|---|
| Z1 | commit returns without calling sync | `test_ce_standard_workload` | yes | 21 | 0.6 |
| Z2 | the batch CRC is not checked on recovery | `test_ce_standard_workload` | yes | 35 | 0.6 |
| Z3 | a torn tail is not truncated before new appends | `test_ce_standard_workload` | yes | 22 | 0.6 |
| Z4 | recovery truncates at any bad batch (no later-batch check) | `test_flip_every_bit` | yes | 193 | 0.5 |
| Z5 | no sync_dir after creating the segment | `test_ce_standard_workload` | yes | 46 | 0.6 |
| Z6 | a sync error is caught and the sync retried | `test_fault_every_sync` | yes | 2 | 0.7 |
| Z7 | ack and nack ignore the attempt number | `test_sim_seeds` | yes | 1 | 0.7 |
| Z8 | a reply is released one batch early (gate off by one) | `test_ce_queue_workload` | yes | 20 | 0.5 |
| Z9 | the lease reply is not gated on the sync | `test_ce_queue_workload` | yes | 42 | 0.5 |
| Z10 | the dead-letter threshold is off by one | `test_sim_seeds` | yes | 2 | 0.6 |
| Z11 | backoff ignored (ready_at = now) | `test_sim_seeds` | yes | 1 | 0.6 |
| Z12 | an expired lease is released in memory without a RETRY record | `TestEngineMachine` | yes | - | 0.6 |
| Z13 | expiry fires before the deadline | `test_sim_seeds` | yes | 1 | 0.6 |
| Z14 | snapshot renamed before it is synced | `test_ce_compaction_workload` | yes | 130 | 0.7 |
| Z15 | segments unlinked before the snapshot rename is durable | `test_ce_compaction_workload` | yes | 114 | 0.9 |
| Z16 | idempotency keys missing from the snapshot | `test_sim_seeds` | yes | 1 | 0.5 |
| Z17 | replay applies the record at the snapshot LSN again | `test_ce_compaction_workload` | yes | 168 | 0.6 |
| Z18 | no sync_dir after a roll | `test_ce_compaction_workload` | yes | 305 | 0.6 |
| Z19 | admission is checked after apply | `test_bad_request_and_busy_write_nothing` | yes | - | 0.5 |
| Z20 | the leader replies before the follower's ack | `test_sim2_seeds` | yes | 1 | 0.5 |
| Z21 | the follower acks before its own sync | `test_sim2_seeds` | yes | 53 | 1.1 |
| Z22 | an older-epoch leader keeps streaming to a follower with a higher epoch | `test_a_promoted_node_refuses_to_follow_an_older_leader` | yes | - | 0.5 |
| Z23 | the server drops the idempotency key | `test_sim_seeds` | yes | 1 | 0.5 |
| Z24 | a bad frame does not close the connection | `test_a_bad_frame_gets_bad_request_and_closes` | yes | - | 0.6 |
| Z25 | a frame's length is not bounded before its bytes are buffered | `test_hostile_lengths_are_refused_from_the_prefix_alone` | yes | - | 0.5 |
| Z26 | the client keeps its connection after a timeout | `test_timeout_gives_unknown_then_a_retry_with_the_same_key_finds_the_job` | yes | - | 5.6 |
| Z27 | a client that stops reading is never dropped | `test_a_client_that_stops_reading_stalls_no_one_and_is_dropped` | yes | - | 8.5 |
| Z28 | one connection's pipeline runs before the next connection gets a turn | `test_batch_limit_leaves_the_rest_in_the_buffer_and_serves_connections_in_turn` | yes | - | 0.5 |
| Z29 | the server does not clamp its clock | `test_clock_is_clamped_and_lease_ms_is_relative` | yes | - | 0.6 |
| Z30 | a request without an id crashes the server | `test_bad_arguments_get_bad_request_and_the_connection_stays` | yes | - | 0.5 |
| Z31 | one accept per event, so a full listen queue resets connections | `test_one_accept_event_takes_every_waiting_connection` | yes | - | 0.5 |
| Z32 | an op that is a JSON list or object crashes the server | `test_any_json_value_in_any_field_gets_a_reply` | yes | - | 0.5 |
| Z33 | each iteration starts at the first connection, so a full batch starves the last ones | `test_a_full_batch_does_not_starve_the_connections_after_it` | yes | - | 0.6 |
| Z34 | a reply is sent before the sync of its records | `test_a_reply_waits_for_the_sync_of_its_records` | yes | - | 0.6 |
| Z0 | RealDisk.sync uses plain fsync | `test_sync_call` | yes | - | 0.5 |

"Case that failed" counts the cases checked up to and including the first failure: crash states of the outer enumeration for CE, bit flips for FLIP, syncs for FAULT, seeds for SIM. PROP is a hypothesis test and has no case number. "Seconds" is the wall time of one run: copy, plant, run pytest in a subprocess.

What made each test fail: Z1 and Z5 broke I1 (a committed record was missing). Z2 broke I2 (a cut batch with zeros was accepted as a record). Z3 made the restart after continuing raise `Corruption` (I4, I5). Z4 truncated where `Corruption` was expected. Z6 kept going after a failed sync. Z7 broke H5 (an OK ack for an attempt older than one already leased). Z8 sent a reply whose record was lost in a crash (G1/G2 in CE). Z9 sent a lease reply whose record was lost in a crash (G1/G2 in CE; before M4 SIM caught it through H4). Z10 broke H6 (an attempt above `max_attempts`). Z11 broke H8 (a lease granted before the backoff ended). Z12 made the replayed bytes differ from the live bytes in PROP. Z13 broke H9 (a redelivery before the deadline with no nack). Z14 left a torn snapshot under its final name, and recovery refused it ("bad snapshot header"). Z15 lost the snapshot's rename while the unlinks of the old segments survived, and recovery refused the gap; it shows only with subsets of the directory operations. Z16 broke H7 (a key forgotten after a restart from a snapshot, so a retried enqueue made a second job). Z17 applied the record at the snapshot's LSN twice, and `apply` raised `Corruption` ("is not in state"). Z18 lost the new segment's name while a later segment survived, and recovery refused the gap. Z19 made the unit test `test_bad_request_and_busy_write_nothing` fail (`assert ('BUSY', None) == ('OK', 1)`): the refused enqueue had written a job. Z14, Z15 and Z18 are failures of G6: no record was lost, but the server would not start.

Z19 was first caught by PROP. A review found that PROP missed it in about 2 runs out of 100, because hypothesis did not always reach a limit, so it now points at the unit test, which caught it in 30 runs out of 30 (DESIGN.md 11.3 item 27).

Z9 needs a reply released between a lease and the next commit. Since M4 the simulated server is the real loop, which commits everything before it releases anything, so SIM can no longer see Z9; CE over the queue workload, which releases replies after every disk operation, catches it (DESIGN.md 11.4 item 16).

Z23 to Z31 are the M4 entries (DESIGN.md 11.4 item 17). Z23 sent the enqueue without its key, so a retry made a second job (H7). Z24 left the connection open after a bad frame. Z25 waited for the rest of a frame that claims 4 GiB instead of refusing it. Z26 kept the connection after a timeout, so the retry received the reply to the old request and failed again. Z27 never dropped a client that stopped reading, and its socket waited for a close that never came (`TimeoutError`). Z28 let one connection's pipeline fill the batch. Z29 let the server's clock go back. Z30 crashed the server with `KeyError` on a request without an id. Z31 accepted one connection per event, so 2 of 3 waiting connections stayed in the queue. Z27 takes long because its test waits for the stall timeout and then for a socket timeout.

Z32 to Z34 came from the M4 review (DESIGN.md 11.4 items 12, 22 and 25). Z32 removed the check that the op is a string, so `"op": []` raised `TypeError` and ended the server. Z33 started every iteration at the first connection, so the connections after a full batch never ran. Z34 removed the reply gate in the server; the test replaces the commit by one that syncs nothing, and the reply was sent anyway.

Z20 to Z22 are the M6 entries (DESIGN.md 11.6 item 18). A run of the same command on 2026-12-09 after M6, before its review (Python 3.14.0), also caught every entry from Z0 to Z34. Z20 deleted the check of the follower's ack in the server's release loop: in the first seed a leader released a reply at an LSN its follower did not hold (the G14 check of SIM2). Z21 made the follower ack a write before it synced it: in seed 6 (case 7 in that run; case 53 in the table above, after the review) a leader released a reply at LSN 71 while its follower held 70 synced records. Z22 made an older leader print a warning instead of exiting when a promoted node connected as its follower, so it kept streaming: it took the older leader's snapshot and lost a job it had acknowledged alone (`test_a_promoted_node_refuses_to_follow_an_older_leader`). SIM2 cannot catch Z22, because its operator never starts an older leader again as a leader.

Outside the zoo, eight one-line breaks of the M6 code were planted on copies with a script outside the project, and `tests/test_replica.py` and `tests/test_sim2.py` were run on each: no `UNSYNCED` when the leader was promoted alone; no epoch-start check for a follower one epoch behind; in sync without the leader being paired; the last ack kept across a snapshot; no `UNSYNCED` at a follower's start; a leader that never pairs; the follower applies before it syncs; no CRC comparison at the hello. Each made a test fail. The first passed at first; `test_a_follower_leaves_sync_when_its_leader_is_promoted` was added for it. (DESIGN.md 11.6 item 25)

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

One M4 break is known and not caught: KILL cannot see a missing sync. With Z1 planted, 3 rounds of 20 kills passed on a copy, because a killed process keeps the page cache. The server's reply gate was the other one: each loop iteration commits everything before it releases anything, so removing the check passed the suite. Since the M4 review a unit test replaces the commit by one that syncs nothing, and Z34 removes the check (DESIGN.md 11.4 item 12).

The M4 review found nine defects in the server and the client, each now fixed with a test that failed before the fix (DESIGN.md 11.4 items 21 to 28): a second `serve` on the same directory ran recovery on the live files; an op that is a JSON list or object ended the server; idle connections took the descriptors a roll needs (exit 70); one connection could queue 64 MiB of replies in one iteration; connections after a full batch were starved; a half-closed connection lost its replies; the stall timer followed wall-clock jumps; an interrupted client call left a reply in the socket for the next call; and `Unknown` dropped the replies of a pipeline that did arrive. The review also planted one-line breaks that passed the suite; a test was added for each (DESIGN.md 11.4 item 31). After the fixes, 31 breaks (those of the review that apply, and the reversal of each fix) were planted again on copies with a script outside the project; each made its test fail.

Two breaks were known and not caught after M3, because no rule can see them (above): the server not clamping its clock, and keeping `last now` across a restart. Since M4 the clamp is caught by a unit test (Z29). Keeping `last now` across a restart is still seen by no test except the pinned DET hashes.

## Benchmarks

Machine for all: macOS 27.2.1, arm64 (Apple silicon), on AC power, 2026-12-08. B0, B1 and B2 ran on Python 3.15.2 before M3; the code they measure did not change in M3 except for a byte count in `Wal.commit`. B4, B5 and B6 ran on Python 3.14.0 and B8 on 3.15.2, after the M3 review. The machine was not idle: the 1-minute load average was 2.4 when B0 started, 2.1 for B1, 1.7 for B2, 21 for B4, 31 for B5, 32 for B6 and 43 for B8 (recorded in each JSON file). Other work shared the machine, so the times of B4, B5, B6 and B8 are high and vary; the byte and record counts do not depend on load. The model name was not recorded: the `sysctl` call returned nothing in the environment where the benchmarks ran. Raw samples are in `bench/results/`. The tables below are printed from those files by `--table`. The commit recorded in each file is the last commit before the run; the M3 code was not committed when B4, B5, B6 and B8 ran, nor the M4 code when B3, B7 and B10 ran. B3, B7 and B10 ran on Python 3.14.8 after M4, on a much busier machine: load average 76 to 138 when their runs started (model `Mac17,13`, recorded this time). They ran again after the M4 review, on 2026-12-09, at load average 136 to 218; the tables below are from that run, and the first run is summed up under each. Their absolute numbers are low and vary a lot; read them as what this machine did then, not as what the code can do.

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

### B3: the server on loopback

`python3 bench/server_bench.py b3 --dir DIR` (5 min 44 s; DIR on the internal drive). The server runs in a child process exactly as `serve()` runs, with timers around each loop iteration and each commit. Load generators run in 4 other processes, each with its own connections. A job is three requests: enqueue (100-byte payload, a key), lease of 1 job, ack. Closed loop: each client has one request in flight. Open loop: jobs arrive at fixed times at 50%, 80% and 95% of the best closed-loop rate in mode `full`, spread over 64 connections, and a job's latency counts from its scheduled arrival, so a slow reply cannot hide queueing. Sync mode `full` uses `F_FULLFSYNC`; mode `none` writes to the page cache only and says nothing about durability. Raw results (quantile sketches of every latency, the histogram of records per commit, GC passes, load average) are in `bench/results/b3-2026-12-09T000757.json.gz`. "Op" is any of the three requests; "Loop outside the commit" is the time of one iteration without its commit.

Runs: 5 per row, 4 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 160 to 192. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| closed | duraq | full | 1 client | 24 | 24 to 54 | 1 / 1 | 72 | 11.2 / 46.7 / 53.0 | 11.3 / 40.4 | - | 0.1 / 14.8 / 16.6 | 0 / 0 / 0 | 0.0 |
| closed | duraq | full | 4 clients | 89 | 72 to 102 | 2 / 4 | 118 | 13.1 / 41.8 / 55.3 | 13.1 / 41.7 | - | 0.1 / 10.5 / 18.8 | 1 / 0 / 0 | 0.3 |
| closed | duraq | full | 16 clients | 259 | 185 to 272 | 9 / 16 | 88 | 16.5 / 74.2 / 97.4 | 15.6 / 72.6 | - | 0.2 / 20.1 / 22.7 | 2 / 0 / 0 | 0.2 |
| closed | duraq | full | 64 clients | 865 | 701 to 903 | 44 / 64 | 63 | 16.7 / 119.3 / 157.3 | 16.6 / 119.1 | - | 0.6 / 17.8 / 36.8 | 2 / 0 / 0 | 0.0 |
| closed | duraq | full | 256 clients | 1,762 | 1,224 to 2,290 | 209 / 256 | 27 | 23.4 / 242.9 / 285.9 | 23.7 / 242.9 | - | 2.2 / 66.6 / 122.1 | 4 / 0 / 0 | 0.1 |
| open | duraq | full | 50% (881 jobs/s offered, done in 4.06 s) | 869 | 859 to 872 | 50 / 233 | 44 | 26.8 / 139.2 / 196.3 | 25.0 / 126.2 | 98.4 / 256.9 / 308.3 | 0.7 / 41.7 / 43.0 | 3 / 0 / 0 | 0.2 |
| open | duraq | full | 80% (1,409 jobs/s offered, done in 4.15 s) | 1,378 | 1,261 to 1,392 | 56 / 276 | 64 | 20.1 / 99.7 / 124.6 | 19.2 / 100.6 | 70.3 / 261.5 / 286.7 | 0.7 / 28.1 / 29.0 | 4 / 0 / 0 | 0.3 |
| open | duraq | full | 95% (1,673 jobs/s offered, done in 4.27 s) | 1,620 | 1,499 to 1,656 | 87 / 576 | 38 | 42.9 / 284.7 / 357.4 | 39.5 / 237.1 | 155.2 / 590.6 / 696.3 | 1.3 / 43.5 / 74.3 | 6 / 0 / 0 | 0.2 |
| closed | duraq | none | 1 client | 362 | 134 to 650 | 1 / 1 | 1,084 | 0.3 / 9.4 / 184.1 | 0.3 / 9.7 | - | 0.0 / 0.3 / 160.3 | 3 / 0 / 0 | 0.0 |
| closed | duraq | none | 4 clients | 1,306 | 584 to 1,610 | 2 / 4 | 2,270 | 0.3 / 5.7 / 379.5 | 0.3 / 4.9 | - | 0.0 / 0.2 / 202.1 | 8 / 0 / 0 | 0.0 |
| closed | duraq | none | 16 clients | 1,544 | 859 to 1,785 | 7 / 16 | 648 | 0.7 / 108.9 / 253.1 | 0.7 / 117.6 | - | 0.1 / 0.5 / 250.9 | 5 / 0 / 0 | 0.0 |
| closed | duraq | none | 64 clients | 1,969 | 1,379 to 2,324 | 46 / 64 | 149 | 2.3 / 197.4 / 316.5 | 2.3 / 197.6 | - | 0.5 / 55.7 / 308.6 | 5 / 0 / 0 | 0.0 |
| closed | duraq | none | 256 clients | 1,854 | 1,329 to 2,448 | 191 / 256 | 32 | 9.7 / 254.2 / 266.1 | 9.9 / 254.4 | - | 1.9 / 88.7 / 134.7 | 4 / 0 / 0 | 0.1 |

What it shows. The machine was even busier than in the first run, so read the numbers as what it did that night:

- One client that does not pipeline gets one record per commit: 72 commits per second, so 24 jobs per second (range 24 to 54), with a median request time of 11.2 ms. DESIGN.md predicted about 200 commits per second from B0. At low load the prediction held (next paragraph); in this run it did not.
- Group commit works through the server: with 256 clients a commit carried a median of 209 records, and the server did 1,762 jobs per second (5,286 requests per second) at 27 commits per second. More clients wait for the same sync.
- In mode `none` the numbers vary from 1,329 to 2,448 jobs per second at 256 clients. They measure the busy CPU, not the drive.
- Open loop: the Jobs/s column is the jobs completed divided by the time the server took for them ("done in"). At 50% of the best closed-loop rate (881 jobs/s offered) a job took 98 ms at the median and 257 ms at p99, from its arrival to its ack. Before the M4 review this column showed the offered rate, whatever the server did; `--table` now prints the fixed column for the older files too.
- The loop outside the commit had a median of 0.0 to 2.2 ms per iteration. No generation-2 GC pass ran inside a measuring window.

The first run, after M4 and before its review (2026-12-08, load average 110 to 138, `bench/results/b3-2026-12-08.json.gz`), did about twice as much: 48 jobs per second with one client and 3,926 with 256 in mode `full`; in the open loop 1,937, 2,709 and 3,635 jobs per second against 1,963, 3,141 and 3,729 offered. How much of the difference is the load and how much the review's changes to the loop was not measured.

Load matters most. A run of the same command during the review, on the M4 code before its fixes, at load average 16 to 26 (`bench/results/b3-2026-12-08T222947.json.gz`), gave 252 commits per second with one client (84 jobs per second, median request 3.9 ms), above the 200 predicted, and 8,361 jobs per second with 256 clients (range 8,137 to 8,932), 256 records per commit. That is 1.75 and 2.1 times the first run (load 110 to 138), and 3.5 and 4.7 times the table here. Read the absolute numbers in this section with that in mind.

### B12: the cost of a follower

`uv run --no-project python bench/server_bench.py b12` (2026-12-09, Python 3.14.0; both directories in the default temporary folder, on the internal drive), run again after the M6 review on the reviewed code (not yet committed). B3 in mode `full`, run twice: the leader alone, and the leader with a follower, which is a second process, `python -m duraq serve --follow`, on loopback. **Both nodes share one drive and one machine**, so each job waits for two `F_FULLFSYNC` calls on the same drive, one after the other (the leader sends a batch after its own sync, DESIGN.md 11.6 item 2). Two machines with their own drives were not measured. Each run starts when the follower is in sync (its `UNSYNCED` file is gone). Load average 3 to 5 when the runs started. Raw results: `bench/results/b12-2026-12-09T063632.json.gz`. The rows "duraq" are the leader alone; "follower" is the leader with its follower. The timers are the leader's.

Runs: 5 per row, 4 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 3 to 5. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| closed | duraq | full | 1 client | 80 | 76 to 81 | 1 / 1 | 239 | 4.0 / 8.0 / 12.9 | 4.0 / 8.0 | - | 0.1 / 0.1 / 0.4 | 0 / 1 / 0 | 0.2 |
| closed | duraq | full | 4 clients | 160 | 153 to 167 | 2 / 3 | 239 | 8.0 / 13.8 / 17.1 | 8.0 / 13.3 | - | 0.1 / 0.2 / 0.3 | 0 / 1 / 0 | 0.1 |
| closed | duraq | full | 16 clients | 930 | 890 to 1,010 | 13 / 15 | 227 | 4.4 / 12.1 / 19.1 | 4.5 / 12.2 | - | 0.2 / 0.4 / 0.7 | 0 / 3 / 0 | 0.1 |
| closed | duraq | full | 64 clients | 3,824 | 3,590 to 3,945 | 61 / 64 | 187 | 5.1 / 11.7 / 19.0 | 5.1 / 11.7 | - | 0.3 / 0.9 / 1.5 | 0 / 8 / 0 | 0.1 |
| closed | duraq | full | 256 clients | 10,165 | 9,916 to 10,231 | 256 / 256 | 119 | 8.1 / 12.7 / 25.3 | 8.1 / 14.3 | - | 1.1 / 1.4 / 2.2 | 0 / 22 / 0 | 1.2 |
| open | duraq | full | 50% (5,082 jobs/s offered, done in 4.02 s) | 5,059 | 5,057 to 5,066 | 76 / 132 | 198 | 5.2 / 11.6 / 20.2 | 5.1 / 11.0 | 17.5 / 29.8 / 37.3 | 0.4 / 1.0 / 2.1 | 0 / 11 / 0 | 0.2 |
| open | duraq | full | 80% (8,132 jobs/s offered, done in 4.02 s) | 8,086 | 8,075 to 8,105 | 120 / 200 | 212 | 5.1 / 11.4 / 17.6 | 5.0 / 10.3 | 17.0 / 26.3 / 35.8 | 0.5 / 0.8 / 1.5 | 0 / 18 / 0 | 1.0 |
| open | duraq | full | 95% (9,657 jobs/s offered, done in 4.02 s) | 9,612 | 9,607 to 9,627 | 127 / 276 | 225 | 5.0 / 11.9 / 18.6 | 4.8 / 10.9 | 15.6 / 27.1 / 44.7 | 0.6 / 1.0 / 1.7 | 0 / 21 / 0 | 1.0 |
| closed | follower | full | 1 client | 44 | 42 to 44 | 1 / 1 | 131 | 7.9 / 12.5 / 15.4 | 7.9 / 12.2 | - | 0.1 / 0.2 / 0.5 | 0 / 1 / 0 | 0.2 |
| closed | follower | full | 4 clients | 54 | 53 to 56 | 1 / 3 | 151 | 25.2 / 36.8 / 44.0 | 25.2 / 32.4 | - | 0.1 / 0.2 / 0.6 | 0 / 1 / 0 | 0.2 |
| closed | follower | full | 16 clients | 181 | 166 to 191 | 4 / 8 | 139 | 28.9 / 45.7 / 50.9 | 28.8 / 43.0 | - | 0.2 / 0.5 / 0.6 | 0 / 1 / 0 | 0.2 |
| closed | follower | full | 64 clients | 955 | 880 to 974 | 3 / 60 | 143 | 21.8 / 35.6 / 41.8 | 21.5 / 35.7 | - | 0.2 / 1.1 / 1.2 | 0 / 2 / 0 | 0.1 |
| closed | follower | full | 256 clients | 4,158 | 4,016 to 4,336 | 94 / 185 | 135 | 21.0 / 31.1 / 40.7 | 20.9 / 32.3 | - | 0.5 / 1.2 / 1.7 | 0 / 9 / 0 | 0.2 |
| open | follower | full | 50% (2,079 jobs/s offered, done in 4.08 s) | 2,046 | 2,037 to 2,051 | 45 / 76 | 137 | 22.2 / 34.1 / 43.8 | 21.4 / 32.3 | 68.7 / 88.1 / 97.7 | 0.7 / 1.1 / 1.3 | 0 / 5 / 0 | 0.2 |
| open | follower | full | 80% (3,326 jobs/s offered, done in 4.05 s) | 3,275 | 3,267 to 3,282 | 70 / 125 | 141 | 22.0 / 33.2 / 41.2 | 21.1 / 31.7 | 67.2 / 85.8 / 103.6 | 0.9 / 1.5 / 1.7 | 0 / 8 / 0 | 0.2 |
| open | follower | full | 95% (3,950 jobs/s offered, done in 4.06 s) | 3,894 | 3,889 to 3,904 | 80 / 128 | 146 | 21.1 / 32.8 / 40.0 | 20.8 / 31.0 | 64.9 / 85.2 / 98.2 | 0.4 / 0.6 / 1.1 | 0 / 9 / 0 | 0.1 |

What it shows:

- One client: 80 jobs per second alone, 44 with the follower; a request took 4.0 ms alone and 7.9 ms with it at the median. That is the second sync on the same drive.
- Few clients do not batch with a follower: at 4 and 16 clients the leader committed 1 to 4 records at a time (median) and did about 140 to 150 syncs per second, plus the follower's. Requests waited 25 to 29 ms at the median, and the pair did 54 and 181 jobs per second against 160 and 930 alone.
- Many clients batch again: 955 jobs per second at 64 clients (3,824 alone) and 4,158 at 256 (10,165 alone), with a median request of 21 to 22 ms.
- Records per commit with the follower vary a lot from commit to commit: at 64 clients the median was 3 and the largest 60, at 256 clients 94 and 185. In the run before the review they were 12 / 57 and 5 / 254. Why the median moves so much between runs was not analysed.
- Open loop at 50%, 80% and 95% of the best closed-loop rate with the follower (2,079 to 3,950 jobs per second offered): every job finished, 65 to 69 ms at the median from arrival to ack, 85 to 88 ms at p99.
- Since the review a follower in sync writes and syncs each leader batch alone (DESIGN.md 11.6 item 32). In this benchmark the follower is in sync and the leader sends each batch as soon as it is synced, so the follower got one batch at a time before too; the follower rows are within 10% of the run before the review (`bench/results/b12-2026-12-09T050858.json.gz`, load 2 to 4: 43, 49, 158, 868 and 3,912 jobs per second in the closed loop). A follower that catches up while in sync now does one sync per batch; that case was not measured.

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

### B7: the garbage collector

`python3 bench/server_bench.py b7 --dir DIR` (3 min 5 s). Before each run, 100,000 jobs are enqueued in process and committed; the server then recovers them, so it holds a large heap. 64 closed-loop clients only enqueue, for 10 s after 0.5 s of warm-up, with the collector on, frozen after recovery (`gc.freeze()`), and off. Raw results, including every GC pass with its generation and length, are in `bench/results/b7-2026-12-09T001340.json.gz` (after the M4 review) and `bench/results/b7-2026-12-08.json.gz` (before it).

Runs: 5 per row, 10 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 176 to 196. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| b7 | duraq | full | 64 enqueuers, gc on | 3,247 | 2,489 to 4,474 | 48 / 64 | 73 | 13.0 / 83.8 / 159.2 | - | - | 0.6 / 21.5 / 43.6 | 30 / 3 / 0 | 0.8 |
| b7 | duraq | full | 64 enqueuers, gc freeze | 3,171 | 2,347 to 3,949 | 49 / 64 | 70 | 12.6 / 129.9 / 219.9 | - | - | 0.5 / 44.6 / 83.7 | 30 / 2 / 0 | 3.4 |
| b7 | duraq | full | 64 enqueuers, gc off | 3,526 | 2,366 to 3,676 | 50 / 64 | 76 | 9.6 / 108.3 / 178.9 | - | - | 0.5 / 32.0 / 163.5 | 0 / 0 / 0 | 0.0 |

No generation-2 pass ran inside any 10 s window, in any mode; the longest pass was 3.4 ms (generation 0 or 1). So this run measured no difference between the three modes: their ranges overlap. The 163.5 ms maximum of the loop with the collector off is not a GC pause; no pass ran. The first run (2026-12-08, load average 93 to 135) gave 7,237, 6,714 and 6,801 jobs per second, also with overlapping ranges and no generation-2 pass. A run during the review, on the M4 code before its fixes, at load average 21 to 28 (`bench/results/b7-2026-12-08T224108.json.gz`), differed: with the collector on, one generation-2 pass of 18.0 ms ran inside a window, and the median run did 8,235 jobs per second (range 7,464 to 11,843), against 12,267 with the collector frozen and 12,085 with it off. So the result varies between runs, and whether freezing after recovery helps is not settled by these runs. None of them ran long enough to see how often a generation-2 pass comes with a full heap.

### B8: the cost of the simulation

`uv run python bench/sim_bench.py` (11 s). Seeds 0 to 199 of `tests/sim.py`, as in the SIM test, then the checker on each history. Raw per-seed times and counts are in `bench/results/b8-2026-12-08.json`. Run after the M3 review.

Runs: 5 of seeds 0 to 199. Values from the median run by events/s.

| Seeds | Events | Server crashes | With unsynced records | Jobs | Client ops | Simulated time s | Events/s | Events/s range | Simulation s | Checker s |
|---|---|---|---|---|---|---|---|---|---|---|
| 200 | 420,946 | 2,957 | 119 | 6,973 | 64,309 | 999 | 221,836 | 193,188 to 258,449 | 1.90 | 0.23 |

Events per seed: min 572, median 1,989, max 5,648.

An event is one call from the event heap: a server step, a client request, a reply, a restart, a clock jump or a check. A step with nothing pending does little work, so events per second depends on that mix. In M2 the same 200 seeds ran at about 970,000 events per second (load average 2.0). After M3 they ran at about 475,000 (load average 9.2), and after the M3 review at about 222,000 (load average 43). The simulation now replays the whole log at every restart to check G5, and rolls and compacts. How much of the drop is that work and how much is the busier machine was not measured. The M1 part of B8 (crash states per second) is in the CE output above.

### B10: a plain alternative, sqlite3

`python3 bench/server_bench.py b10 --dir DIR` (6 min 51 s). The same server loop, protocol, load generators and payloads as B3, over a sqlite3 table instead of the duraq engine (`bench/sqlite_engine.py`, SQLite 3.50.4): one transaction per loop iteration, `PRAGMA fullfsync=ON`, `synchronous=FULL`, journal modes WAL and DELETE. It implements only what B3 calls: enqueue with a key, lease, ack, expiry. No nack, no dead letters, no window of completed keys. Raw results are in `bench/results/b10-2026-12-09T001646.json.gz` (after the M4 review) and `bench/results/b10-2026-12-08.json.gz` (before it).

Runs: 5 per row, 4 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 136 to 218. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| closed | sqlite-wal | full | 1 client | 38 | 36 to 43 | 1 / 1 | 114 | 5.8 / 38.1 / 83.7 | 5.9 / 42.1 | - | 0.2 / 12.3 / 39.2 | 1 / 0 / 0 | 0.3 |
| closed | sqlite-wal | full | 4 clients | 84 | 55 to 89 | 2 / 4 | 121 | 10.0 / 92.1 / 117.6 | 10.0 / 65.5 | - | 0.2 / 10.6 / 37.9 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-wal | full | 16 clients | 338 | 284 to 429 | 9 / 16 | 113 | 12.2 / 75.4 / 131.2 | 12.1 / 61.3 | - | 0.4 / 8.4 / 29.6 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-wal | full | 64 clients | 691 | 530 to 1,229 | 49 / 63 | 45 | 14.3 / 167.2 / 201.0 | 14.4 / 167.1 | - | 0.9 / 58.6 / 59.1 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-wal | full | 256 clients | 2,290 | 1,718 to 3,341 | 240 / 256 | 33 | 20.1 / 142.3 / 200.5 | 20.2 / 142.5 | - | 3.2 / 46.2 / 50.8 | 0 / 0 / 0 | 0.0 |
| open | sqlite-wal | full | 50% (1,145 jobs/s offered, done in 4.26 s) | 1,086 | 1,069 to 1,129 | 98 / 528 | 26 | 56.6 / 317.1 / 419.8 | 50.1 / 317.8 | 255.9 / 574.8 / 697.8 | 1.8 / 138.1 / 227.6 | 0 / 0 / 0 | 0.0 |
| open | sqlite-wal | full | 80% (1,832 jobs/s offered, done in 4.27 s) | 1,737 | 1,714 to 1,772 | 69 / 452 | 48 | 16.8 / 185.3 / 253.9 | 14.1 / 155.7 | 109.1 / 331.5 / 403.8 | 1.5 / 90.6 / 135.7 | 0 / 0 / 0 | 0.0 |
| open | sqlite-wal | full | 95% (2,175 jobs/s offered, done in 4.18 s) | 2,142 | 2,081 to 2,152 | 108 / 438 | 49 | 20.4 / 143.3 / 188.5 | 16.7 / 133.7 | 99.9 / 282.1 / 311.9 | 1.9 / 42.1 / 96.7 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-delete | full | 1 client | 18 | 14 to 20 | 1 / 1 | 52 | 16.1 / 41.7 / 57.3 | 17.4 / 46.3 | - | 0.5 / 3.9 / 5.3 | 1 / 0 / 0 | 0.5 |
| closed | sqlite-delete | full | 4 clients | 36 | 19 to 44 | 2 / 4 | 53 | 33.6 / 87.0 / 90.4 | 33.3 / 68.6 | - | 0.5 / 3.8 / 5.6 | 1 / 0 / 0 | 0.2 |
| closed | sqlite-delete | full | 16 clients | 140 | 108 to 182 | 9 / 16 | 47 | 36.6 / 89.1 / 107.1 | 36.4 / 89.0 | - | 0.6 / 18.2 / 33.5 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-delete | full | 64 clients | 556 | 480 to 674 | 49 / 64 | 37 | 32.6 / 139.6 / 164.2 | 32.8 / 149.0 | - | 1.5 / 11.0 / 28.5 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-delete | full | 256 clients | 2,034 | 1,373 to 2,372 | 243 / 256 | 27 | 33.3 / 226.7 / 273.9 | 33.7 / 226.9 | - | 5.1 / 15.1 / 15.5 | 0 / 0 / 0 | 0.0 |
| open | sqlite-delete | full | 50% (1,017 jobs/s offered, done in 4.13 s) | 985 | 962 to 989 | 82 / 183 | 35 | 36.8 / 106.5 / 144.0 | 34.0 / 99.7 | 120.0 / 225.5 / 281.2 | 2.3 / 15.4 / 16.7 | 0 / 0 / 0 | 0.0 |
| open | sqlite-delete | full | 80% (1,628 jobs/s offered, done in 4.10 s) | 1,584 | 1,572 to 1,590 | 117 / 262 | 41 | 27.6 / 88.8 / 109.3 | 23.3 / 88.6 | 93.0 / 180.5 / 212.4 | 2.2 / 11.0 / 11.6 | 0 / 0 / 0 | 0.0 |
| open | sqlite-delete | full | 95% (1,933 jobs/s offered, done in 4.45 s) | 1,861 | 1,737 to 1,879 | 125 / 709 | 36 | 33.4 / 222.2 / 296.1 | 32.5 / 235.0 | 99.1 / 527.0 / 573.4 | 2.8 / 51.2 / 52.8 | 0 / 0 / 0 | 0.0 |

Published as it came out. On this machine, under this load, sqlite3 in WAL mode with full syncs did as well as duraq: 38 jobs per second with one client (duraq 24 in B3 above) and 2,290 with 256 clients (duraq 1,762; the ranges overlap). In DELETE mode it did 18 jobs per second with one client and 2,034 with 256. The first runs gave the same picture: WAL 48 and 4,502 (duraq 48 and 3,926), DELETE 20 and 2,770. So did the review's run at load average 12 to 28 (`bench/results/b10-2026-12-08T223446.json.gz`): WAL 82 and 7,856 (duraq 84 and 8,361 at load 16 to 26), DELETE 25 and 2,746. B3 and B10 did not run at the same load (160 to 192 against 136 to 218 in the second runs), so small differences mean nothing. What duraq has that this table does not show: nack, backoff, dead letters, the key window, the crash tests of this README, and a log format whose recovery is tested at every disk operation.

## How to run

```
uv run --with pytest --with hypothesis pytest -q           # all tests, including the zoo
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_compact.py::test_ce_compaction_workload
uv run --with pytest --with hypothesis python tests/zoo.py # the zoo table
uv run python bench/sync_bench.py                          # B0, writes bench/results/b0-TIME.json
uv run python bench/wal_bench.py                           # B1, writes bench/results/b1-TIME.json
uv run python bench/wal_bench.py --table bench/results/b1-2026-12-08.json
uv run python bench/engine_bench.py                        # B2, writes bench/results/b2-TIME.json
uv run python bench/recovery_bench.py                      # B4, writes bench/results/b4-TIME.json
uv run python bench/snapshot_bench.py                      # B5, writes bench/results/b5-TIME.json
uv run python bench/memory_bench.py                        # B6, writes bench/results/b6-TIME.json
uv run python bench/sim_bench.py                           # B8 (simulator), writes bench/results/b8-TIME.json
uv run python -m duraq inspect DIR                         # list, verify and hash a data directory
uv run python -m duraq serve --dir DIR --port 7711         # serve DIR on 127.0.0.1:7711 until SIGTERM or Ctrl-C
uv run python -m duraq serve --dir DIR --host 0.0.0.0 --port 7711 --max-attempts 1000   # as in the Docker image
git clone https://github.com/biplabku/queue-chaos QC && git -C QC checkout d9b99426f2cb1d92f1c0fa6fdfea179f3e590ff1
git -C QC apply "$PWD/chaos/queue-chaos.patch"            # the duraq backend for the harness
mkdir -p OUT/kill/seed1                                    # one local run, no Docker, saved as chaos.yml saves it:
uv run python chaos/local_check.py QC --fault kill --seed 1 --out OUT/kill/seed1 > OUT/kill/seed1/stdout.txt 2>&1; echo $? > OUT/kill/seed1/exit_code
uv run python chaos/summary.py OUT                         # the table of OUT/FAULT/SEED; exit 1 on a bad run
QUEUE_CHAOS=QC uv run --with pytest --with hypothesis pytest -q tests/test_chaos_local.py
docker build -t duraq:chaos -f chaos/Dockerfile .          # the image (CI only: Docker is not used on the development machine)
PYTHONPATH=.:tests uv run python tests/kill.py 50 20       # KILL: 50 rounds of 20 SIGKILLs, then the checker
uv run python bench/server_bench.py b3                     # B3, writes bench/results/b3-TIME.json.gz (also b7, b10)
uv run --no-project python tools/line_budget.py            # the line budget CI checks
uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_sim_seeds
uv run --with pytest --with hypothesis pytest -q tests/test_sim.py::test_sim_seeds --seed 17   # one seed
PYTHONPATH=.:tests uv run python tests/sim2.py 0 10000    # SIM2: seeds 0 to 9,999, with the checker
PYTHONPATH=.:tests uv run python tests/kill2.py 10 50      # KILL2: 10 rounds of 50 SIGKILLs of either node
uv run python bench/server_bench.py b12                    # B12, writes bench/results/b12-TIME.json.gz
uv run python -m duraq serve --dir DIR2 --port 7712 --follow 127.0.0.1:7711   # a follower of the leader on 7711
uv run python -m duraq promote --dir DIR2                  # on a stopped follower: it becomes a leader in a new epoch
PYTHONPATH=. uv run python tests/sim.py 17                 # history hash and counts of seed 17
```

The server tests, KILL, KILL2 and B3, B7, B10 and B12 start processes and bind ports on 127.0.0.1. A sandbox that blocks local binding makes them fail with `PermissionError` (EPERM).

The benchmarks accept `--runs`. B0 and B1 accept `--samples` or `--commits`, B2, B4 and B6 `--jobs`, B8 `--seeds`. B0, B1, B2, B3, B4, B5, B7 and B10 accept `--dir` to measure a directory on another drive, and each accepts `--table FILE` to print the table of a result file. TIME is the UTC date and time of the run, such as `2026-12-08T234512`, so a second run never replaces a published file; files written before this change carry the date only.

`inspect` prints one line per file, then the verdict. For a directory with a snapshot and two segments it prints, for example:

```
seg-00000000000000000007.log  162 bytes  segment, LSN 7..10
seg-00000000000000000011.log  24 bytes  segment at LSN 11, no records
snap-00000000000000000006.snap  282 bytes  snapshot up to LSN 6: 6 jobs, 0 done keys
verify: ok, last LSN 10, epoch 0, paired 0, 6 jobs (5 ready, 1 leased, 0 dead), 7 keys
state sha256 ...
```

It runs recovery on a copy, so it never truncates or removes anything in `DIR`. If recovery would refuse to start, it prints the reason with the file and offset and exits with 1.

## Not built yet

Replication has no automatic failover, one follower only, and no tool to compare or merge two diverged logs (above). Admission by log size was not built; compaction bounds the log instead (above). The server has no authentication and no TLS.

## License

MIT
