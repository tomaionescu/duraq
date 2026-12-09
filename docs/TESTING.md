# Testing

The main work of duraq is its tests. This file lists every test method, the model it checks against, the full results and the commands that produce them. The design of each test is in [DESIGN.md section 9](../DESIGN.md#9-test-plan); the guarantees G1 to G14 are in [DESIGN.md section 3](../DESIGN.md#3-guarantees).

Every number here comes from a run on 2026-12-09 on the code of this repository, on macOS 27.2.1 (arm64), at a 1-minute load average of about 3 to 7, unless the text says otherwise. The long runs, the zoo and the planted-bug runs used Python 3.14.7; the whole suite ran on Python 3.14.0 and 3.10.21.

## The whole suite

```
uv run --with pytest --with hypothesis pytest -q
```

or, without uv, `python3 -m pip install pytest hypothesis && python3 -m pytest -q`. On 2026-12-09, with `QUEUE_CHAOS` set (below), it printed `370 passed in 170.23s (0:02:50)` on Python 3.14.0 and `370 passed in 176.85s (0:02:56)` on Python 3.10.21, at a load average of about 4 to 7.

The server, client, KILL, KILL2 and benchmark smoke tests start processes and bind ports on 127.0.0.1; a sandbox that blocks local binding makes them fail with `PermissionError`. A test that runs more than 120 s makes pytest print every thread's stack, so a hang shows where it is. CI runs the suite on Ubuntu and macOS with Python 3.10, 3.14 and 3.15 ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)), and also runs `tools/line_budget.py`. On Linux, `RealDisk` uses `os.fsync` and zoo entry Z0 is skipped.

## The crash model

Durability is tested against this model only. **Real power loss is untested.** It cannot be produced on the development laptop, and killing a process does not lose the page cache, so a kill test cannot find a missing sync either. Power loss, sync errors and bit flips are simulated only. The model is written out in [DESIGN.md 2.1](../DESIGN.md#21-the-simulated-disk-model) and built in `tests/simdisk.py`. After a crash, `SimDisk.crash_states()` yields these disks:

- Bytes covered by a sync that returned are intact.
- Each file's operations since its last sync (appends and truncates) are pending. Any prefix of them survives, from none to all.
- The next pending append may be cut at byte 1, 23, 24, 25, half, length - 1, and at the first and last 512-byte boundary inside it. The missing part is absent, zeros, or seeded garbage.
- The full append with its first, middle or last 512-byte sector replaced by garbage.
- An earlier pending append replaced by garbage while the later operations are kept. The log never has two pending operations on one file, so only `tests/test_simdisk.py` reaches this case.
- Create, unlink and rename are durable only after `sync_dir`. Any prefix of the unsynced directory operations survives, in issue order, combined with every file variant above. Syncing a file does not make its directory entry durable. A rename moves the file object, so a later unlink of the old name does nothing to it.
- In subset mode (`crash_states(subsets=True)`), every subset of the unsynced directory operations survives, not only prefixes. CE over roll and compaction uses it.
- SimDisk never leaves a renamed file under both names; some file systems may. In duraq that state is a snapshot under its `.tmp` name and its final name, and recovery deletes the `.tmp`. A unit test builds that state by hand.
- A sync that returns an error drops that file's pending operations. Linux ext4 does not do this (the failed pages stay readable), so `Wal` refuses every commit after a failed one, and a test checks that directly.
- `crash_random(rng)` samples one disk in which a random subset of the directory operations survived.

Out of scope: a drive that reports a flush it did not do, misdirected writes, damage that keeps a valid CRC-32. Garbage is assumed never to form a segment header or a batch whose CRC matches. A stale valid batch from an old file counts as an old block reappearing, which is out of scope.

Recovery tells a torn write from corruption with one question: is there a valid batch after the first invalid one? If not, the invalid tail is a torn write and is truncated. If so, recovery refuses to start and names the file and byte offset. Damage with no intact batch after it cannot be told from a torn write and is truncated without a report: damage inside the last batch, and damage that starts earlier and reaches the last batch (every batch from the first damaged one is lost). Two more known limits of recovery ([DESIGN.md 7.1](../DESIGN.md#71-recovery)): a torn last batch whose payload contains a complete valid batch with a high enough LSN makes recovery refuse to start (no data is lost); and the search for a valid batch after an invalid one is quadratic in the size of a crafted torn tail.

## Every test kind

| Kind | File | What it checks |
|---|---|---|
| CE | `tests/test_crash_wal.py` | Crash after every disk operation of a workload, check every crash state, and crash again after every operation of the recovery of each state. Invariants I1 to I5 of DESIGN.md 9.2 |
| CE queue | `tests/test_crash_queue.py` | Crash after every disk operation of a queue workload that writes every record type. Every reply that was sent is in the recovered state (G1, G2), and the recovered state equals the state after one of the committed batches |
| CE compaction | `tests/test_crash_compact.py` | A queue workload with 120-byte segments: four rolls, three compactions, one in the middle of a segment. Crash after every disk operation, with every subset of the unsynced directory operations, then inside the recovery of each state. Every reply sent is in the recovered state; snapshot plus suffix equals a full replay (G5); a second recovery changes nothing |
| RANDOM CRASH | `tests/test_random_crash.py` | A plain model of the queue that shares no code with the simulation, the checker or the enumerator. 400 seeds of 120 random commands, segments of 30 to 250 bytes, a crash armed at a random later disk operation (inside a commit, a roll, a compaction or a recovery). Every released reply is in the log, the state equals the model after some prefix of the commands, and a second recovery gives the same state |
| Power loss | `tests/test_powerloss.py` | 20,000 seeded random workloads on a second implementation of the crash model that shares no code with `SimDisk`: power is cut at a random disk operation, also inside recovery, up to five times per seed. Every record whose commit returned comes back, in order and unchanged, and no other record appears |
| FLIP | `tests/test_flip.py` | Flip every bit of a small synced log, and of a directory with a snapshot, a sealed segment and an active segment. A flip before the last batch is `Corruption` at that batch's offset; in the last batch it is truncated |
| FAULT | `tests/test_fault.py` | Make each sync fail in turn. The workload stops with `OSError`, nothing after the failed sync is acknowledged, every acknowledged record survives every crash state, and a commit after a failed one raises |
| CODEC | `tests/test_codec.py` | Header and batch round trips, single bit flips rejected, the validity rules of DESIGN.md 5.2 and 5.3, the 4 MiB batch limit, scanning arbitrary bytes never raises |
| DIFF | `tests/test_realdisk.py` | Random operation sequences, with rename, give the same bytes, names and errors on `RealDisk` and `SimDisk`. Spy tests: which sync call `RealDisk` makes in each mode, and on which file |
| Recovery | `tests/test_recovery.py` | Gaps in LSNs, headers that name another LSN, leftover `*.tmp` files, snapshots that win or do not match their name, logs that end before the snapshot, torn tails in sealed segments, files with other names left alone, unsynced bytes that a process crash left behind are synced, errors that name what is missing |
| Snapshot, State | `tests/test_state.py` | `encode` and `decode` round trips (hypothesis), every bit flip and every cut refused, 15 malformed snapshots refused, arbitrary bytes raise only `Corruption`; each record type and each requirement of DESIGN.md 5.4; the key window |
| Model | `tests/test_simdisk.py` | Each kind of state of the crash model above is produced; rename and unlink act by file identity, not by name |
| Engine | `tests/test_engine.py` | Gates, backoff, `BAD_REQUEST`, `BUSY`, `DUP`, `STALE`, `GONE`, dead letters, `max_leased`, expiry, heaps rebuilt after recovery |
| PROP | `tests/test_engine.py` | Hypothesis stateful test, 300 sequences of up to 40 commands with small limits. After every command: replaying the log gives the live state, the limits of DESIGN.md 7.7 hold, `BUSY` and `DUP` change nothing, and the log stays under its bound. A second machine runs the same with 60-byte segments, so it rolls and compacts |
| MODEL | `tests/test_model.py` | A second plain model of the queue (a dict of jobs). 300 seeds of 150 random commands with a clock that also jumps back, crashes through `SimDisk.crash_random`, and segments of 100 bytes to 16 MiB. Every reply, gate and the job table must equal the engine's |
| HC | `tests/test_checker.py` | A correct history passes; at least one hand-written bad history per rule H1 to H9 fails with that rule |
| SIM | `tests/test_sim.py` | 200 seeds of the simulation through the history checker (below) |
| SIM full | `tests/test_sim.py` | 100 seeds with `max_jobs` 2 and `max_bytes` 20: each must get `BUSY`, drain, and break no rule |
| DET | `tests/test_sim.py` | Seeds 3, 11 and 42 in two processes with `PYTHONHASHSEED` 0 and 987654 give the same pinned history hashes; the core imports only an allowlist of modules |
| PROTOCOL | `tests/test_protocol.py` | Frame round trips; every cut waits for more bytes; damaged and arbitrary bytes give only `FrameError` or `ValueError`; hostile lengths are refused from the 6-byte prefix; bad headers and arguments |
| SERVER | `tests/test_server.py` | Without sockets: pipelines, batch limits, connections served in turn, the clock clamp, no reply after a failed commit. With the real server in a subprocess: round trips, restarts, `Unknown` after a timeout and `DUP` on retry, a client that stops reading is dropped, a disk error ends the process with 70, bad directories and ports exit with 2, SIGTERM exits 0 |
| Inspect | `tests/test_inspect.py` | The listing and the verdict of `python -m duraq inspect` for good, torn and damaged directories; the directory is never changed |
| KILL | `tests/test_kill.py`, `tests/kill.py` | The real server on the real disk, killed with SIGKILL (below) |
| REPLICA | `tests/test_replica.py` | A leader's server and a follower in one process: byte-identical batches, the reply gate over both disks, catch-up from segments and from a snapshot, `NOT_LEADER`, `UNSYNCED`, epochs, `promote`, `DIVERGED`, every crash state of a follower's receive, the heartbeat and reconnects, no lease while the follower is silent, a second follower refused, hostile follow frames |
| SIM2 | `tests/test_sim2.py` | 300 seeds of the simulation with two nodes (below) |
| KILL2 | `tests/test_kill2.py`, `tests/kill2.py` | A leader and a follower process killed with SIGKILL, with failover by `promote` (below) |
| JUDGE | `tests/test_chaos_local.py` | The outside checker queue-chaos against a local server, in short form (below) |
| BENCH | `tests/test_bench_smoke.py` | Every benchmark script runs at its smallest size |
| ZOO | `tests/test_zoo.py` | Each planted bug makes its named test fail, and each named test passes on an unchanged copy (below) |

## CE: a crash after every disk operation

The standard CE workload is 20 commits of 1 to 5 records, sizes 0 to 700 bytes, seed 1. Each crash state is recovered, checked, continued and restarted, and recovery itself is crashed after each of its own disk operations.

```
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_queue.py::test_ce_queue_workload
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_compact.py::test_ce_compaction_workload
```

printed:

```
CE standard workload: 3651 crash states checked {'inside recovery': 3070, 'after workload ops': 581} in 0.3 s
CE queue workload: 174 crash states checked in 0.0 s
CE compaction workload: 2820 crash states checked {'inside recovery': 2416, 'after workload ops': 404} in 0.1 s
```

The tests require exactly these counts, so a weaker crash model fails them. The compaction workload rolls four times and compacts three times, once in the middle of a segment, so a snapshot falls on a record that is still in a segment. Its reply driver sends a held reply as soon as the durable LSN reaches its gate, checked after every disk operation, so a gate that is too low shows.

The long form of RANDOM CRASH, `PYTHONPATH=. python3 tests/test_random_crash.py 0 50000` (Python 3.14.7, 21 s, load average 4.7), printed:

```
RANDOM CRASH: seeds 0 to 49999, 0 failed: [], {'crashes': 248887, 'recovery crashes': 28938, 'compaction crashes': 76844, 'rolls': 310081, 'compactions': 282264, 'snapshot restarts': 228424}
```

That is 50,000 seeds and 248,887 crashes, 28,938 of them inside recovery and 76,844 inside a compaction, with no failure.

## SIM: the seeded simulation

`tests/sim.py` runs one `random.Random(seed)`, an event heap ordered by `(time, seq)`, and a simulated clock. Each seed draws its settings: `max_attempts` 1 to 4, backoff base 10, 50 or 200 ms (cap 1 s), `max_jobs` 5 or 1,000, `max_leased` 2 or 1,000, `segment_bytes` 150, 400 or 1,500, 1 to 3 producers of 5 to 30 jobs each, and 1 to 4 workers. The small segments make every seed roll, and most compact.

- **The server** is `duraq.server.Server`, the same code as the real server. Every 1 to 5 ms it runs one loop iteration: clamp the clock, expire leases, run the complete requests up to the batch limits, commit, release the replies whose records are durable. Each seed draws the batch limits.
- **The network.** Each actor has its own connection, and requests and replies travel as frames of `duraq.protocol`. Each connection keeps its order, as TCP does; frames are delayed by 0 to 5 ms, or 3% of them by 50 to 2,000 ms, so frames on different connections overtake each other. 2% of requests and 2% of replies are cut, also in the middle of a frame, and the connection closes. A client with no reply after 1,000 ms closes its connection and records an unknown outcome; requests still on the way arrive and run anyway.
- **Producers** retry with the same key until `OK` or `DUP`, and send a duplicate 5% of the time. **Workers** lease 1 to 3 jobs and ack, nack (10%), or pause past the lease and then ack (10%); a worker crashes and loses its jobs 5% of the time. **An operator** lists dead jobs and drops about half of them.
- **Faults:** a server crash at 2% of the steps, before, inside or after the commit, or inside a roll or a compaction; the disk then becomes one state from `SimDisk.crash_random`, and every held reply is lost. 30% of restarts set a crash point inside recovery. The wall clock jumps by up to 2 s either way every 0.1 to 2 s.
- **At every restart**, recovery must end at or after the last commit that returned and include no record that was never written, and the recovered state must equal a full replay of the records committed so far (G5).
- After 1 to 5 s of simulated time the faults stop. The run ends when every job is acked, dropped or dead, every client has its answer, and the server holds no connection whose client is gone.

**The checker** (`tests/checker.py`) reads only the client-side history: invoke, reply, refused, lost and crash markers, with wall-clock times. Rules H1 to H9 ([DESIGN.md 9.3](../DESIGN.md#93-history-checker-rules)) cover lost jobs, jobs that were never enqueued, leases after an ack, overlapping leases, fencing, attempts, idempotency, backoff and early redelivery. Rules on time use the server's own times from lease replies. No rule sees whether the server clamps its clock; the unit test `test_clock_is_clamped_and_lease_ms_is_relative` does (Z29). Keeping the server's last clock reading across a restart is seen by no test except the pinned DET hashes.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim.py::test_sim_seeds tests/test_sim.py::test_full_queue_drains` printed:

```
SIM: 200 seeds, {'events': 554932, 'crashes': 2980, 'crashes_unsynced': 107, 'jobs': 6955, 'ops': 58631, 'sim_ms': 1044530, 'lost': 3906, 'pauses': 369, 'nacks': 795, 'worker_crashes': 145, 'dup_enqueues': 261, 'dup_finishes': 170, 'jumps_back': 243, 'recovery_crashes': 402, 'recovery_repairs': 48, 'busy': 4458, 'rolls': 3290, 'compactions': 955, 'maintenance_crashes': 24, 'compaction_crashes': 13, 'snapshot_restarts': 2445, 'timeouts': 23, 'late_requests': 13, 'cut_requests': 500, 'cut_replies': 507, 'partial_requests': 461, 'partial_replies': 481, 'reordered': 1854, 'jumps_deferred': 699, 'batch_limited': 15695, 'jobs_with_lost_reply': 376}
SIM full queue: 100 seeds, {'events': 602304, 'crashes': 1415, 'crashes_unsynced': 23, 'jobs': 3645, 'ops': 67881, 'sim_ms': 909211, 'lost': 2099, 'pauses': 108, 'nacks': 401, 'worker_crashes': 55, 'dup_enqueues': 44, 'dup_finishes': 47, 'jumps_back': 126, 'recovery_crashes': 212, 'recovery_repairs': 14, 'busy': 11329, 'rolls': 2062, 'compactions': 773, 'maintenance_crashes': 9, 'compaction_crashes': 6, 'snapshot_restarts': 989, 'timeouts': 23, 'late_requests': 11, 'cut_requests': 308, 'cut_replies': 284, 'partial_requests': 285, 'partial_replies': 267, 'reordered': 3076, 'jumps_deferred': 417, 'batch_limited': 19330}
```

That is 200 seeds, 554,932 events, 2,980 server crashes (107 with records not yet synced: most steps have nothing pending), 402 crashes inside recovery, 6,955 jobs, 58,631 client operations and 1,045 s of simulated time, with no rule broken and every run drained. The network cut 500 requests and 507 replies, 1,854 requests arrived after a later one, and 376 jobs were made by an enqueue whose reply was lost and found again by a retry with the same key (`DUP`). The test fails if any of these counts is zero. The second line is the full-queue test: every seed got `BUSY`, drained and broke no rule.

One seed repeats with `uv run --with pytest --with hypothesis pytest -q tests/test_sim.py::test_sim_seeds --seed 17`, and `PYTHONPATH=. python3 tests/sim.py 17` prints the history hash and counts of seed 17.

## KILL: the real server, killed with SIGKILL

`tests/kill.py` starts the server in a subprocess on the real disk, with 4 KiB segments so that it rolls and compacts. Two producers, three workers and an operator run in threads with the real client and record every call. The workers ack, nack 10% of their jobs, and pause past the lease for 5%. Every 0.05 to 0.5 s the server gets SIGKILL and is restarted on the same port. After the last kill the queue drains, and the checker judges the whole history. **Process crash only**: a killed process keeps the page cache, so this cannot find a missing sync: on a copy with the log's segment sync removed, `tests/kill.py 3 20` passed all 3 rounds (60 kills, 156 s). What it tests is recovery, restart and the client's unknown outcomes on real files and sockets. A restart waits for the server's first line, which comes after recovery, so KILL never kills inside recovery; SIM and CE do.

`PYTHONPATH=.:tests python3 tests/kill.py 50 20` (Python 3.14.7, 1,357 s, load average 3.0 at the start and 4.0 at the end) printed, as its last line:

```
KILL (process crash only): 50 rounds, 0 failed, {'ok': 140875, 'unknown': 3789, 'error': 3856, 'pauses': 2889, 'kills': 1000, 'jobs': 44060, 'dead': 30, 'lost_replies': 628, 'stale_acks': 4708}, 1357 s
```

That is 1,000 SIGKILLs and 44,060 jobs (669 to 1,131 per round), with no rule broken: 3,789 calls ended with an unknown outcome, 628 replies were lost to a kill and found again by a retry, and 4,708 acks came after the lease had ended (`STALE`). The full output is in [`bench/results/kill-2026-12-09T094804.txt`](../bench/results/kill-2026-12-09T094804.txt). The suite runs one round of 20 kills (`tests/test_kill.py`) and requires lost replies, `STALE` acks, more than 50 jobs and a snapshot file.

## SIM2: two nodes, failover and promote

`tests/sim2.py` runs the simulation above with two nodes, each with its own `SimDisk`, and keeps the clients, the workers, the network and the faults. The follower is `duraq.replica.Follower`, and its link to the leader goes through the simulated network. Added faults: crashes of the follower, also inside a write, a snapshot install and recovery; partitions of the link between the nodes for 0.1 to 3 s; and an operator. When the leader crashes, and the follower's directory has no `UNSYNCED` and its epoch is the one the last `promote` printed (the rule of [failover by hand](../README.md#failover-by-hand)), the operator fails over in half the cases: it stops the follower, runs `promote` on its disk (which can crash too), starts it as the leader, and starts the old leader as its follower. When a paired leader waits for a follower that is away, the operator sometimes promotes the leader so that it replies alone. It never promotes both nodes, and clients reach only the node it names.

Checks, besides H1 to H9 on the whole history across failovers and G5 at every start of either node:

- **G14, first half:** a paired leader releases a reply only if the other node holds at least as many synced records as the reply's gate, and the same record at the gate.
- **G14, second half:** a promoted node holds every record that a released reply covered.
- **The end:** both nodes hold the same canonical bytes at the same LSN.

`uv run --with pytest --with hypothesis pytest -q -s tests/test_sim2.py` (300 seeds) printed:

```
SIM2: 300 seeds, {'events': 1044685, 'crashes': 4573, 'crashes_unsynced': 201, 'jobs': 10318, 'ops': 110386, 'sim_ms': 1716952, 'lost': 10876, 'pauses': 377, 'nacks': 1151, 'worker_crashes': 135, 'dup_enqueues': 322, 'dup_finishes': 156, 'jumps_back': 375, 'recovery_crashes': 1444, 'recovery_repairs': 2476, 'busy': 5443, 'rolls': 5475, 'compactions': 1629, 'maintenance_crashes': 0, 'compaction_crashes': 0, 'snapshot_restarts': 0, 'timeouts': 190, 'late_requests': 42, 'cut_requests': 846, 'cut_replies': 702, 'partial_requests': 792, 'partial_replies': 656, 'reordered': 3807, 'jumps_deferred': 1211, 'batch_limited': 33409, 'failovers': 1493, 'alone_promotes': 69, 'promote_crashes': 178, 'partitions': 209, 'follower_crashes': 534, 'receive_crashes': 169, 'installs': 831, 'paired_releases': 57966, 'catchups': 1525}
```

The test fails if any of `crashes`, `crashes_unsynced`, `follower_crashes`, `receive_crashes`, `recovery_crashes`, `recovery_repairs`, `failovers`, `alone_promotes`, `promote_crashes`, `partitions`, `installs`, `catchups`, `paired_releases`, `compactions`, `timeouts` or `jumps_back` is zero. Three counts of SIM are always 0 here, because SIM2 draws leader crashes per step without aiming at a compaction. A failing seed repeats with `pytest --seed N tests/test_sim2.py`.

The long form, `PYTHONPATH=.:tests python3 tests/sim2.py 0 10000` (Python 3.14.7, 119 s, load average 4.8 at the start), printed:

```
SIM2: seeds 0 to 9999, 0 failed, {'events': 34681339, 'crashes': 150820, 'crashes_unsynced': 6491, 'jobs': 351955, 'ops': 3549557, 'sim_ms': 57871760, 'lost': 347091, 'pauses': 12850, 'nacks': 38865, 'worker_crashes': 5084, 'dup_enqueues': 9855, 'dup_finishes': 5662, 'jumps_back': 12346, 'recovery_crashes': 47658, 'recovery_repairs': 81134, 'busy': 212358, 'rolls': 178535, 'compactions': 54350, 'maintenance_crashes': 0, 'compaction_crashes': 0, 'snapshot_restarts': 0, 'timeouts': 6438, 'late_requests': 1217, 'cut_requests': 27454, 'cut_replies': 21455, 'partial_requests': 25460, 'partial_replies': 20116, 'reordered': 121806, 'jumps_deferred': 33552, 'batch_limited': 1006366, 'failovers': 49555, 'alone_promotes': 2330, 'promote_crashes': 5752, 'partitions': 7139, 'follower_crashes': 16231, 'receive_crashes': 5162, 'installs': 28136, 'paired_releases': 1895435, 'catchups': 49384}
```

That is 10,000 seeds with no rule broken: 49,555 failovers, 2,330 leaders promoted to reply alone, 5,752 crashes inside `promote`, 7,139 partitions, 150,820 leader crashes, 16,231 follower crashes (5,162 of them while it received a batch), 28,136 snapshot installs, 49,384 catch-ups from segments, and 1,895,435 replies released by a paired leader, each checked against the other node's disk.

## KILL2: a leader and a follower process, killed with SIGKILL

`tests/kill2.py` is KILL with two server processes on loopback, a leader and its follower, each with its own directory and 4 KiB segments. The clients always use the leader's port. Each cycle sends SIGKILL to the leader or the follower. A killed follower starts again at once. After a killed leader, when the follower's directory has no `UNSYNCED` within 2 s, the operator fails over the first time and then in half the cases: SIGTERM to the follower, `python -m duraq promote --dir`, the follower's directory serves on the leader's port, and the old leader's directory starts as its follower; otherwise the leader restarts on its own directory. After the drain the checker judges the history, then both processes stop and the two directories must recover to the same canonical state at the same LSN. **Process crash only**, as KILL.

`PYTHONPATH=.:tests python3 tests/kill2.py 10 50` (Python 3.14.7, 487 s, load average 4.7 at the start and 3.0 at the end) printed, as its last line:

```
KILL2 (process crash only): 10 rounds, 0 failed, {'ok': 34481, 'unknown': 1297, 'error': 14584, 'failovers': 125, 'pauses': 746, 'follower_kills': 238, 'lsn': 37129, 'kills': 500, 'jobs': 10507, 'dead': 6, 'lost_replies': 287, 'stale_acks': 1193}, 487 s
```

That is 500 SIGKILLs, 238 of them to the follower, and 125 failovers by `promote`, over 10,507 jobs, with no rule broken; after each round both directories recovered to the same state at the same LSN. The suite runs one round of 12 kills (`tests/test_kill2.py`) and requires at least one failover, one follower kill and more than 50 jobs.

## The outside checker: queue-chaos

[queue-chaos](https://github.com/biplabku/queue-chaos) is a fault-injection harness for job queues, written by someone else. It starts the broker in Docker, runs workers through an adapter, injects faults, and judges the timeline the workers print. It does not read duraq's code or files. duraq uses it at commit d9b99426f2cb1d92f1c0fa6fdfea179f3e590ff1 (version 1.1.1) with a 7-line patch (`chaos/queue-chaos.patch`), because the harness has no option for a broker outside its table. The patch adds a `duraq` backend and saves the broker's log; nothing in the verdict code is changed. [DESIGN.md 11.5](../DESIGN.md#115-m5-as-built-changed-decisions-and-precisions) lists what the harness requires and every difference from the plan.

What it judges, per job: `lost` (never completed), `concurrent` (two runs overlapped while no worker was frozen past its lease), and `dup_unexplained` (completed twice with no kill, pause, restart or partition to explain it). `dup_complete`, `lease_overlap` and `redelivered` are reported and allowed. The harness's own exit code covers only `lost` and `concurrent`, so `chaos/summary.py` also fails a run with `dup_unexplained` above zero, a fault that was not injected, or a failed enqueue.

**Results in CI.** [`.github/workflows/chaos.yml`](../.github/workflows/chaos.yml) runs none, kill, term, pause, broker-restart, partition and mix with seeds 1 to 3 on Ubuntu, with the harness's study settings (`--rate 20 --faults 3 --workers 3 --concurrency 4 --stuck-ms 10000 --pause-s 15 --partition-s 15 --fault-window 30 --drain 60`). The outputs of its run 48282859613 (2026-12-09, the final code commit f550f08) are committed unedited under [`chaos/results/`](../chaos/results/README.md): **none of the 21 runs was bad**, with no lost, concurrent or unexplained duplicate job, no missed fault and no failed enqueue. Its first run, 48225927357 on the M5 commit 0172941, had the same verdict; the counts of allowed duplicates and redeliveries differ from run to run. The workflow runs on a push that changes `chaos/` or by hand.

**What it cannot judge here** ([DESIGN.md section 12](../DESIGN.md#12-the-outside-checker-queue-chaos)):

- A broker restart is a process crash (`STOPSIGNAL SIGKILL`). The page cache survives, so it cannot find a missing sync: with the log's sync removed (Z1), a broker-restart run passed (table below). Durability under power loss rests on CE and the simulations alone.
- In the container the server runs on Linux, so `F_FULLFSYNC` is not used there.
- The producer is never cut off and is held back during a restart, so no enqueue is ever retried after an unknown outcome: with the idempotency key dropped by the server (Z23), the runs passed.
- A duplicate near a restart is explained by its rules: a recovery that forgot every ack made 460 jobs run twice in one restart run, and the run passed.
- So it judges leases, redelivery, reconnection, worker shutdown and recovery of the queue as a whole, from outside. It is a small project; its verdict is an outside opinion, not an authority.

**Local runs, without Docker.** `chaos/local_check.py` runs the harness's own code against a local `python -m duraq serve`; only the Docker calls are replaced, and a restart is SIGKILL and a new `serve` on the same directory. Partitions need Toxiproxy and are not emulated. One run, saved as the workflow saves it:

```
git clone https://github.com/biplabku/queue-chaos QC && git -C QC checkout d9b99426f2cb1d92f1c0fa6fdfea179f3e590ff1
git -C QC apply "$PWD/chaos/queue-chaos.patch"
mkdir -p OUT/kill/seed1
python3 chaos/local_check.py QC --fault kill --seed 1 --out OUT/kill/seed1 > OUT/kill/seed1/stdout.txt 2>&1; echo $? > OUT/kill/seed1/exit_code
python3 chaos/summary.py OUT
```

The suite runs a short form when `QUEUE_CHAOS` names such a checkout (CI sets it): short harness runs with kill, term, pause, a server restart and no fault, and one planted adapter bug that must lose jobs; the adapter and `summary.py` are also tested without the harness. `QUEUE_CHAOS=QC uv run --with pytest --with hypothesis pytest -q tests/test_chaos_local.py` printed `14 passed in 32.55s`.

**The verdict can fail.** One-line bugs planted in copies of this repository, each run once with `local_check.py`, the study settings above and seed 1 (Python 3.14.7, all eight at once):

| Planted bug | The change | Fault | Exit | Result |
|---|---|---|---|---|
| The adapter acks before it prints `START` | `client.ack(job_id, attempt)` before `emit("START", ...)` in `chaos/adapter.py` | `kill --phase start` | 1 | caught: `lost=9` |
| The server's lease lasts 1 ms | `deadline = now + 1` in `Engine.lease` | none, `--rate 2 --work-ms 3000` | 1 | caught: `concurrent=12 dup_unexplained=60` |
| The same, at the study rate | the same | none | 0 | caught by `summary.py` only: `dup_unexplained=600` |
| The adapter never acks | `client.ack(*done[0])` replaced by `0` | none | 0 | caught by `summary.py` only: `dup_unexplained=600` |
| The server drops the idempotency key (Z23) | the enqueue key replaced by `b""` in `protocol.request_args` | broker-restart; kill | 0; 0 | not caught |
| The log never syncs (like Z1) | the segment sync removed from `Wal.write` | broker-restart | 0 | not caught |
| Recovery skips every ACK record | `if lsn > snap_lsn and rtype != 3:` in `recovery.py` | broker-restart | 0 | not caught: `dup_complete=460`, all explained by the restarts |

## The bug zoo

Each entry is an exact text replacement applied to a copy of the source ([DESIGN.md D18](../DESIGN.md#8-decision-records)). The named test must fail, and its output must contain the expected failure text, so an unrelated error does not count as a catch; each named test must also pass on an unchanged copy. `tests/test_zoo.py` runs every entry in CI. The table is printed by

```
uv run --with pytest --with hypothesis python tests/zoo.py
```

which printed (Python 3.14.7, 34 s in all, load average 4.3 at the start):

| # | Planted bug | Test | Caught | Case that failed | Seconds |
|---|---|---|---|---|---|
| Z1 | commit returns without calling sync | `test_ce_standard_workload` | yes | 21 | 0.6 |
| Z2 | the batch CRC is not checked on recovery | `test_ce_standard_workload` | yes | 35 | 0.5 |
| Z3 | a torn tail is not truncated before new appends | `test_ce_standard_workload` | yes | 22 | 0.6 |
| Z4 | recovery truncates at any bad batch (no later-batch check) | `test_flip_every_bit` | yes | 193 | 0.5 |
| Z5 | no sync_dir after creating the segment | `test_ce_standard_workload` | yes | 46 | 0.6 |
| Z6 | a sync error is caught and the sync retried | `test_fault_every_sync` | yes | 2 | 0.7 |
| Z7 | ack and nack ignore the attempt number | `test_sim_seeds` | yes | 1 | 0.6 |
| Z8 | a reply is released one batch early (gate off by one) | `test_ce_queue_workload` | yes | 20 | 0.8 |
| Z9 | the lease reply is not gated on the sync | `test_ce_queue_workload` | yes | 42 | 0.9 |
| Z10 | the dead-letter threshold is off by one | `test_sim_seeds` | yes | 2 | 0.7 |
| Z11 | backoff ignored (ready_at = now) | `test_sim_seeds` | yes | 1 | 0.6 |
| Z12 | an expired lease is released in memory without a RETRY record | `TestEngineMachine` | yes | - | 0.9 |
| Z13 | expiry fires before the deadline | `test_sim_seeds` | yes | 1 | 0.6 |
| Z14 | snapshot renamed before it is synced | `test_ce_compaction_workload` | yes | 130 | 0.5 |
| Z15 | segments unlinked before the snapshot rename is durable | `test_ce_compaction_workload` | yes | 114 | 0.5 |
| Z16 | idempotency keys missing from the snapshot | `test_sim_seeds` | yes | 1 | 0.6 |
| Z17 | replay applies the record at the snapshot LSN again | `test_ce_compaction_workload` | yes | 168 | 0.7 |
| Z18 | no sync_dir after a roll | `test_ce_compaction_workload` | yes | 305 | 0.7 |
| Z19 | admission is checked after apply | `test_bad_request_and_busy_write_nothing` | yes | - | 0.6 |
| Z20 | the leader replies before the follower's ack | `test_sim2_seeds` | yes | 1 | 0.6 |
| Z21 | the follower acks before its own sync | `test_sim2_seeds` | yes | 8 | 0.6 |
| Z22 | an older-epoch leader keeps streaming to a follower with a higher epoch | `test_a_promoted_node_refuses_to_follow_an_older_leader` | yes | - | 0.6 |
| Z23 | the server drops the idempotency key | `test_sim_seeds` | yes | 1 | 0.6 |
| Z24 | a bad frame does not close the connection | `test_a_bad_frame_gets_bad_request_and_closes` | yes | - | 0.5 |
| Z25 | a frame's length is not bounded before its bytes are buffered | `test_hostile_lengths_are_refused_from_the_prefix_alone` | yes | - | 0.5 |
| Z26 | the client keeps its connection after a timeout | `test_timeout_gives_unknown_then_a_retry_with_the_same_key_finds_the_job` | yes | - | 5.6 |
| Z27 | a client that stops reading is never dropped | `test_a_client_that_stops_reading_stalls_no_one_and_is_dropped` | yes | - | 8.7 |
| Z28 | one connection's pipeline runs before the next connection gets a turn | `test_batch_limit_leaves_the_rest_in_the_buffer_and_serves_connections_in_turn` | yes | - | 0.6 |
| Z29 | the server does not clamp its clock | `test_clock_is_clamped_and_lease_ms_is_relative` | yes | - | 0.5 |
| Z30 | a request without an id crashes the server | `test_bad_arguments_get_bad_request_and_the_connection_stays` | yes | - | 0.6 |
| Z31 | one accept per event, so a full listen queue resets connections | `test_one_accept_event_takes_every_waiting_connection` | yes | - | 0.6 |
| Z32 | an op that is a JSON list or object crashes the server | `test_any_json_value_in_any_field_gets_a_reply` | yes | - | 0.6 |
| Z33 | each iteration starts at the first connection, so a full batch starves the last ones | `test_a_full_batch_does_not_starve_the_connections_after_it` | yes | - | 0.5 |
| Z34 | a reply is sent before the sync of its records | `test_a_reply_waits_for_the_sync_of_its_records` | yes | - | 0.5 |
| Z0 | RealDisk.sync uses plain fsync | `test_sync_call` | yes | - | 0.5 |

"Case that failed" counts the cases checked up to and including the first failure: crash states of the outer enumeration for CE, bit flips for FLIP, syncs for FAULT, seeds for SIM and SIM2. PROP and unit tests have no case number. "Seconds" is the wall time of one entry: copy, plant, run pytest in a subprocess.

What made each test fail: Z1 and Z5 broke I1 (a committed record was missing). Z2 broke I2 (a cut batch with zeros was accepted as a record). Z3 made the restart after continuing raise `Corruption`. Z4 truncated where `Corruption` was expected. Z6 kept going after a failed sync. Z7 broke H5 (an OK ack for an attempt older than one already leased). Z8 and Z9 sent a reply whose record was lost in a crash. Z10 broke H6 (an attempt above `max_attempts`). Z11 broke H8 (a lease before the backoff ended). Z12 made the replayed bytes differ from the live bytes in PROP. Z13 broke H9 (a redelivery before the deadline with no nack). Z14 left a torn snapshot under its final name, and recovery refused it. Z15 lost the snapshot's rename while the unlinks of the old segments survived, and recovery refused the gap; it shows only with subsets of the directory operations. Z16 broke H7 (a key forgotten after a restart from a snapshot, so a retried enqueue made a second job). Z17 applied the record at the snapshot's LSN twice, and `apply` raised `Corruption`. Z18 lost the new segment's name while a later segment survived. Z19 made a refused enqueue write a job. Z14, Z15 and Z18 are failures of G6: no record was lost, but the server would not start.

Z20 let the leader release a reply at an LSN its follower did not hold (the G14 check of SIM2). Z21 made the follower ack a write before it synced it. Z22 made an older leader print a warning instead of exiting when a promoted node connected as its follower, so it kept streaming, and the promoted node lost a job it had acknowledged alone; SIM2 cannot catch Z22, because its operator never starts an older leader again as a leader. Z23 to Z34 are server and client bugs: a dropped key (H7), a bad frame that does not close the connection, an unbounded frame length, a client that keeps its connection after a timeout, a client that stops reading and is never dropped, one connection's pipeline that fills the batch, a clock that goes back, a request without an id, one accept per event, an op that is a JSON list, connections after a full batch that never run, and a reply sent before the sync of its records.

Some entries name a narrower test than the plan in DESIGN.md 9.5. The server commits everything before it releases any reply, so SIM cannot see Z9; CE over the queue workload, which releases replies after every disk operation, catches it. Z19 names a unit test, because PROP does not reach a limit in every run. Z0 cannot be caught in simulation: the spy test sees it on macOS only, so the zoo runs that entry on macOS only.

Beyond the zoo, one-line breaks were planted by hand during development, and each one the tests missed became a test or a zoo entry. Those rounds cannot be rerun from this repository; the zoo can. Two breaks are known and not caught: KILL cannot see a missing sync (Z1 passes it), and keeping the server's last clock reading across a restart is seen only by the pinned DET hashes.

## What is not tested

- Real power loss: only the simulated model above.
- Two machines: KILL2 and B12 run both nodes on one machine and one drive.
- A partition between the clients and the leader in SIM2 (only the link between the nodes is cut); a split brain in which the old leader keeps serving clients after a failover (an operator rule, not a mechanism).
- A drive that lies about flushes, misdirected writes, and damage that keeps a valid CRC-32 (out of the model).
- The suite on Python 3.15: the results here are CI's only (B0 to B2 ran on 3.15.2 locally).
