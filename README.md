# duraq

[![ci](https://github.com/tomaionescu/duraq/actions/workflows/ci.yml/badge.svg)](https://github.com/tomaionescu/duraq/actions/workflows/ci.yml)

duraq is a durable job queue in Python, standard library only, that owns its storage: a write-ahead log with group commit, a single-threaded TCP server, a blocking client, and replication to one follower with failover by hand. It is a study of durable storage and of how to test it, not a production system. Under a written model of what a crash can leave on disk, the tests crash it after every disk operation, in tens of thousands of seeded simulations and with real SIGKILLs, and find no acknowledged job lost; each of 35 planted bugs makes a named test fail.

## What is tested and how

| Guarantee | Shown by | Headline result |
|---|---|---|
| An answered enqueue or ack survives a crash; recovery keeps a prefix of the log and reports corruption | Crash after every disk operation, also inside recovery ([CE](docs/TESTING.md#ce-a-crash-after-every-disk-operation)) | 3,651 crash states of the standard workload, and 2,820 of roll and compaction, all correct |
| The same with crashes at random points of commits, rolls, compactions and recovery | A second, plain model of the queue ([RANDOM CRASH](docs/TESTING.md#ce-a-crash-after-every-disk-operation)) | 50,000 seeds, 248,887 crashes, 0 failed |
| One lease at a time, fencing, at-least-once, backoff, idempotent enqueue | Seeded simulation of clients, network, crashes and the real server loop, judged by a history checker ([SIM](docs/TESTING.md#sim-the-seeded-simulation)) | 200 seeds, 2,980 server crashes, 0 rules broken |
| With a follower, a reply means both disks hold its records; a follower promoted by the rule below loses no acknowledged write | Two-node simulation with failover and promote ([SIM2](docs/TESTING.md#sim2-two-nodes-failover-and-promote)) | 10,000 seeds, 49,555 failovers, 1,895,435 replies checked against the other disk, 0 failed |
| Recovery and retries work on real files and sockets (process crash only) | SIGKILL of the real server ([KILL](docs/TESTING.md#kill-the-real-server-killed-with-sigkill), [KILL2](docs/TESTING.md#kill2-a-leader-and-a-follower-process-killed-with-sigkill)) | KILL: 1,000 SIGKILLs, 0 rules broken. KILL2: 500 SIGKILLs and 125 failovers, 0 failed |
| The queue behaves under faults, judged from outside | [queue-chaos](https://github.com/biplabku/queue-chaos), someone else's harness, in CI ([results](chaos/results/README.md)) | 21 of 21 runs clean on the final code |
| The tests can fail | [Bug zoo](docs/TESTING.md#the-bug-zoo): bugs planted in copies of the source | 35 planted bugs, all 35 caught |

**Not shown:** anything about real power loss (only the simulated model), or about two machines (both nodes of every test ran on one machine and one drive).

## Quick start

On macOS or Linux, with Python 3.10 or later and nothing to install:

```
git clone https://github.com/tomaionescu/duraq && cd duraq
mkdir -p /tmp/duraq-data
python3 -m duraq serve --dir /tmp/duraq-data --port 7711
```

It prints `duraq: serving on 127.0.0.1:7711, last LSN 0` and serves until Ctrl-C or SIGTERM. In a second terminal, in the same `duraq` directory, this enqueues a job, retries it, leases it and acks it:

```
python3 - <<'EOF'
from duraq.client import Client

c = Client(port=7711)
print(c.enqueue(b"resize photo 17", key="photo-17"))
print(c.enqueue(b"resize photo 17", key="photo-17"))  # a retry with the same key
status, jobs = c.lease(1, 30_000)  # take one job for 30 s
job_id, attempt, deadline, payload = jobs[0]
print(status, job_id, attempt, payload)
print(c.ack(job_id, attempt))
print(c.stats())
EOF
```

On an empty directory it printed:

```
('OK', 1)
('DUP', 1)
OK 1 1 b'resize photo 17'
('OK', None)
('OK', {'jobs': 0, 'leased': 0, 'bytes': 0})
```

Every reply is `(status, value)`. The second enqueue is `DUP` with the first job's id: a retry with the same key makes no second job. If a call gets no reply (5 s by default, or a broken connection), the client raises `duraq.client.Unknown`: the request may or may not have run, and `c.call(e.op, *e.args)` retries it. Stop the server with Ctrl-C, then look at what it wrote:

```
$ python3 -m duraq inspect --dir /tmp/duraq-data
LOCK  0 bytes  lock file of serve and promote
seg-00000000000000000001.log  171 bytes  segment, LSN 1..3
verify: ok, last LSN 3, epoch 0, paired 0, 0 jobs (0 ready, 0 leased, 0 dead), 1 keys
state sha256 ec3a7258fee823c847a52e4cdaaa8d715b445b023d86d28beca294650a839e42
```

An LSN is the log sequence number of a record. To run the tests: `uv run --with pytest --with hypothesis pytest -q`, or `python3 -m pip install pytest hypothesis && python3 -m pytest -q`. On 2026-12-09, with `QUEUE_CHAOS` set ([docs/TESTING.md](docs/TESTING.md#the-outside-checker-queue-chaos); without it 6 tests are skipped), the suite printed `370 passed` on Python 3.14.0 (170 s) and on Python 3.10.21 (177 s); the tests that start a server bind ports on 127.0.0.1. [docs/OPERATIONS.md](docs/OPERATIONS.md) covers every command and option.

## How it works

The write path of one loop iteration:

```
 clients ──TCP──> server.py: one thread, one selectors loop
                    │  1. take the complete requests that arrived during the last sync
                    v
                  Engine: decide (admission, which job, backoff, dead letter)
                    │  2. write records; State.apply them in memory
                    v
                  Wal: 3. one batch, one append, one sync (F_FULLFSYNC on macOS)
                    │                        │
                    │                        └──> 4. send the synced batch ──> follower:
                    v                                 write, sync, apply, ack ──┐
                  reply gate: 5. hold each reply until its records are synced   │
                    │            here, and acked by the follower if paired  <───┘
                    v
 clients <────── replies
```

**One thread, group commit.** The server reads requests, runs them, commits once (one write, one sync), then sends the replies. Requests that arrive during the sync wait in socket buffers and form the next batch, so with many clients one sync carries hundreds of records. There are no locks and no hand-offs; the simulation drives the same loop.

**Decide, then apply.** `Engine` holds all policy: admission limits, which job to lease, backoff, when a job is dead. It writes records that describe outcomes (ENQUEUE, LEASE, ACK, RETRY, DEAD, DROP, EPOCH). `State.apply` has no policy, no clock and no configuration, so replaying the log rebuilds the same state byte for byte. The core reads no clock (time is an argument) and does no I/O except through a `Disk` interface, which has a real implementation and a simulated one for the tests.

**The log.** The log is a directory of segment files. Each holds a 24-byte header and then batches; a batch is the unit of write, sync and recovery, with its LSN range and one CRC-32 over header and records. Recovery decides between a torn write and corruption with one question: is there a valid batch after the first invalid one? If not, the tail is a torn write and is cut off. If so, recovery refuses to start and names the file and offset.

**A bounded log.** A segment rolls at 16 MiB. After a roll, when the sealed segments hold at least the larger of 16 MiB and twice the last snapshot, the engine writes a snapshot of the whole state (to a temporary name, sync, rename, sync the directory) and removes the segments it covers. Recovery loads the newest snapshot and replays the segments after it. Every live job lives in memory.

**The reply gate.** No reply leaves before the records it was computed from are durable: `enqueue`, `ack`, `lease` and errors alike. Each engine call returns the LSN of the last record written so far, and the server holds the reply until the log's durable LSN reaches it.

**Replication.** A follower (`serve --follow`) connects to the leader, which sends it every batch after its own sync. The follower writes, syncs and applies each batch, then acks its durable LSN. Once a follower has attached, the leader is **paired** and releases a reply only when both its own sync and the follower's ack cover it. Each node has an **epoch**; `promote` starts a new one, which lets a node tell an old leader from a new one. A follower keeps a file `UNSYNCED` until it has caught up. The design is [DESIGN.md](DESIGN.md); section 11 lists every place where the code differs from it.

## Guarantees and what a reply means

| Situation | A reply means |
|---|---|
| A leader that never had a follower | The records behind the reply are synced on its disk. An answered enqueue survives every crash of the model; an acked job is never leased again; a job is leased to one worker at a time, with attempt numbers that fence late acks; a job is retried with backoff until acked or dead after `--max-attempts`; an enqueue retried with the same key makes one job while the key is among the last 65,536 completed keys or its job is live |
| A follower is attached and in sync | The records are synced on **both** disks, so latency includes the follower's sync ([B12](docs/BENCHMARKS.md#b12-the-cost-of-a-follower)) |
| The follower falls behind | Replies wait for it. The leader sends it what it lacks from its segments, or a snapshot if a compaction removed that |
| The follower is down, cut off, or has not acked for 3 s | The paired leader holds every reply that writes, so clients time out (`Unknown`) until the follower is back or the operator promotes the leader to reply alone. A `lease` is answered at once with no job, so jobs do not use up their attempts unseen. A request that writes nothing is answered while nothing new was written since the follower's last ack; after a restart of the leader it waits for the follower |
| After a failover | The promoted node holds every record whose reply was sent, if the operator keeps the epoch rule of step 3 below |

Delivery is at least once, with no ordering. A `lease` whose reply was lost uses up one attempt, and an enqueue without a key can make a second job on retry. A lease starts when it is granted, before its reply is sent: the reply waits for the commit, on a paired leader also for the follower's sync, and at worst for a compaction pause (medians of 43 and 51 ms at the default limits, at most 63 ms, B5). Choose `lease_ms` well above that.

### Failover by hand

There is no consensus and no automatic election. When the leader is gone:

1. Make sure the old leader is stopped and stays stopped: no client may reach it while the follower takes over.
2. Stop the follower: Ctrl-C or SIGTERM.
3. Check the follower's epoch: `python3 -m duraq inspect --dir FOLLOWER_DIR` prints `epoch E` in its `verify` line. E must be the epoch the last `promote` printed (`promoted to epoch E`), or 0 if there was none. A follower whose link was cut while its leader was promoted alone is one epoch behind, does not know it, and lacks every reply its leader sent alone: do not promote it.
4. `python3 -m duraq promote --dir FOLLOWER_DIR`. It starts a new epoch, prints the one it started from, and exits. It refuses (exit 1) a follower that knows it may lack records (`UNSYNCED`).
5. Start that directory with `serve` as the leader, and point clients at it.
6. Start the old leader's directory with `--follow` the new leader. If it holds records the new leader lacks (never acknowledged, because the follower did not have them), it receives a snapshot and starts again from it.

On two scratch directories, with the leader killed by SIGKILL after `('OK', 2)` for an enqueue with key `pay-42`, these steps printed `duraq: promoted to epoch 1 at LSN 3 (from epoch 0); start it with serve`; the new leader answered the same enqueue with `('DUP', 2)`; and after both stopped, `inspect` printed the same `verify` line and state hash for both directories. The same `promote` on a stopped leader lets it reply alone while its follower is away. More in [docs/OPERATIONS.md](docs/OPERATIONS.md).

## How it is tested

Every method, with its full output, is in [docs/TESTING.md](docs/TESTING.md). The commands below run from the repository root; `uv run --with pytest --with hypothesis` can replace a local install of pytest and hypothesis.

**Crash enumeration (CE).** A simulated disk (`tests/simdisk.py`) keeps what a crash may keep: synced bytes survive; unsynced appends may survive in part, as zeros or as garbage; directory operations survive only after a directory sync, in any prefix or subset. CE crashes the log after every disk operation of a workload, checks every resulting disk, then crashes recovery itself after each of its own operations. Result: 3,651 crash states for the standard workload and 2,820 for roll and compaction, with every invariant held. `python3 -m pytest -q -s tests/test_crash_wal.py tests/test_crash_compact.py`. A second, plain model of the queue crashes at random points instead: 50,000 seeds, 248,887 crashes, 0 failed (`PYTHONPATH=. python3 tests/test_random_crash.py 0 50000`, 21 s).

**Simulation and checker (SIM).** One seed drives clients, workers, a network that delays, cuts and reorders frames, server crashes at any disk operation, clock jumps, and the real server loop on the simulated disk. A history checker that reads only what the clients saw judges nine rules (H1 to H9): no acknowledged job lost, no job that was never enqueued, no lease after an ack, one lease at a time, fencing, bounded attempts, idempotent enqueue, backoff, no early redelivery. Result: 200 seeds, 554,932 events, 2,980 server crashes, 0 rules broken. `python3 -m pytest -q -s tests/test_sim.py`.

**SIGKILL tests (KILL).** The real server on the real disk, with real clients in threads, gets SIGKILL every 0.05 to 0.5 s and is restarted; then the queue drains and the checker judges the whole history. This is a process crash only: the page cache survives, so it cannot find a missing sync. Result: 1,000 SIGKILLs in 50 rounds of 20, 44,060 jobs, 0 rules broken (`PYTHONPATH=.:tests python3 tests/kill.py 50 20`, 23 minutes).

**Two-node simulation (SIM2) and KILL2.** SIM with a leader and a follower, each on its own simulated disk, crashes of either, partitions of their link, and an operator that fails over with `promote`. Besides H1 to H9 it checks at every reply that the other disk holds the reply's records, and at every promote that no answered record is missing. Result: 10,000 seeds, 49,555 failovers, 1,895,435 replies checked, 0 failed (`PYTHONPATH=.:tests python3 tests/sim2.py 0 10000`, 119 s). KILL2 does the same with a leader and a follower process and failover by `promote`: 500 SIGKILLs (238 of them to the follower) and 125 failovers in 10 rounds, 0 failed, and both directories ended with the same state (`PYTHONPATH=.:tests python3 tests/kill2.py 10 50`, 8 minutes).

**The outside checker: queue-chaos.** [queue-chaos](https://github.com/biplabku/queue-chaos) is a fault-injection harness written by someone else; it judges a queue only from the timeline its workers print. A CI workflow runs it in Docker on 7 faults (none, kill, term, pause, broker restart, partition, mix) with 3 seeds each. Result: 21 of 21 runs clean in [run 48282859613](chaos/results/README.md) on the final code commit f550f08, as in the first run, 48225927357, on the M5 code. It cannot see a missing sync, and with planted bugs it missed a dropped idempotency key and a recovery that forgets acks, which the table in [TESTING.md](docs/TESTING.md#the-outside-checker-queue-chaos) shows.

**Bug zoo.** Each entry is an exact text replacement applied to a copy of the source; its named test must fail with the expected message, and pass on an unchanged copy. Result: 35 planted bugs (Z0 to Z34), all 35 caught, in 34 s. `python3 tests/zoo.py`; the full table is in [TESTING.md](docs/TESTING.md#the-bug-zoo).

## Performance

One laptop (`Mac17,13`, Apple silicon, macOS 27.2.1, internal SSD, on battery power), Python 3.14.0, the final code commit f550f08, a 1-minute load average of 3 to 7 when each run started; every row is the median of 5 runs. Both nodes of B12 share one machine and one drive, so each step waits for two syncs on that drive, one after the other. Full tables, methods and commands: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

| Measure (benchmark) | Result |
|---|---|
| One client, one request at a time: jobs per second (enqueue, lease, ack) (B3) | 81, at 242 syncs per second; median request 4.0 ms |
| 256 clients: jobs per second, records per sync (B3) | 9,501; a median of 256 records per sync |
| The same, with a follower on the same drive (B12) | 44 with one client; 4,132 with 256 clients |
| sqlite3 in WAL mode with full syncs, same server loop (B10) | 83 with one client; 8,708 with 256 clients |
| Recovery of 1,000,000 jobs: whole log, and after compaction (B4) | 2.6 s for 189 MB of log; 0.09 s from an 11.6 MB snapshot |
| Snapshot pause at the default limits (B5) | 43.3 ms for 100,000 jobs; 51.3 ms for 64 MiB of payload |
| Memory per ready job (100-byte payload) and per remembered key (B6) | 503 bytes; 529 bytes |
| Simulation speed (B8) | 401,223 events per second |

Each job step waits for one `F_FULLFSYNC`, about 3.1 ms on this drive (B0, on Python 3.15.2 and AC power), and with the round trip a request takes about 4 ms (B3), so a client that does not pipeline cannot pass about 90 jobs per second (81 in B3, 87 in B12 without a follower); with many clients, group commit fills each sync. The commands: `python3 bench/server_bench.py b3` (also `b7`, `b10`, `b12`), `python3 bench/recovery_bench.py`, `python3 bench/snapshot_bench.py`, `python3 bench/memory_bench.py`, `python3 bench/sim_bench.py`; each writes a result file to `bench/results/`, and `--table FILE` prints its table.

## Limits

- **One leader, one follower, failover by hand.** No consensus and no automatic election. With one follower, writes stall if either node is down and nobody runs `promote`.
- **Split brain is possible.** Nothing stops two nodes from serving clients at once. If the old leader still runs after a failover and was paired, it acknowledges no write but still answers requests that write nothing from its old state; if it was promoted to reply alone, both nodes acknowledge writes. The epoch check sees this only when the two nodes talk again (exit 3 for the stale leader, or `DIVERGED` and exit 4 for the follower), and there is no tool to merge two logs. Promoting both nodes from the same epoch is reported only when the follower's last batch can still be compared; otherwise its writes of that epoch are lost silently.
- **No authentication and no TLS**, also not between leader and follower. The server binds 127.0.0.1 unless `--host` says otherwise. Any client that reaches the port can send the follower's frames: one frame can stop the leader (a higher epoch), or a client can pose as the follower, so that replies are released before a second disk holds their records.
- **Memory and size.** Every live job is in memory: by default at most 100,000 jobs and 64 MiB of payloads and keys, a payload of at most 64 KiB and a key of at most 64 bytes.
- **Python speed and one thread.** Nothing is served during a sync or a compaction pause (about 43 ms for 100,000 jobs, B5). The server loop tops out at about 18,000 jobs per second with no sync at all (B3, mode `none`).
- **Not tested on real power loss**, only on the simulated model; the durable sync is checked on macOS (`F_FULLFSYNC`), and Linux uses `os.fsync`. **Not tested on two machines.**
- **macOS and Linux only** (`fcntl`). A second `serve --follow` toward the same leader is refused while the first follower acks.

## Repository layout

```
duraq/        the queue: disk.py, wal.py, recovery.py, state.py, engine.py (storage and queue core, no clock, no OS calls
              except through disk.py), protocol.py, server.py, client.py, replica.py, __main__.py (the command line)
tests/        test_*.py, and the harness: simdisk.py (crash model), crashenum.py, sim.py, sim2.py, checker.py,
              kill.py, kill2.py, zoo.py (planted bugs)
bench/        benchmark scripts B0 to B12, sqlite_engine.py for B10, results/ with the raw result files
chaos/        the queue-chaos adapter, patch, Dockerfile, local_check.py, summary.py; results/ from CI
tools/        line_budget.py: source and test harness together stay under 3,450 lines (checked in CI)
docs/         TESTING.md, BENCHMARKS.md, OPERATIONS.md
DESIGN.md     the design, decision records, and what changed while building it (section 11)
CHANGELOG.md  one entry per milestone
```

## Licence

MIT, see [LICENSE](LICENSE).
