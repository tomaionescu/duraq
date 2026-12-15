# Changelog

Each milestone is one commit. What changed against the design, and why, is in [DESIGN.md](DESIGN.md) sections 11.1 to 11.6.

## Unreleased: fixes after M6

- A returning node keeps `UNSYNCED` until it reaches the leader's epoch, target LSN and pairing. A long tail from a previous epoch no longer clears the marker early.
- Link timers use elapsed time across wall-clock changes. During catch-up the leader can resume decoding within a segment, and reconnecting followers keep only the last batch of the scan for their hello.
- A paired leader leases nothing while its follower is missing or has not acked for 3 s, and a second `--follow` toward the same leader is refused while the first one acks.
- A follower in sync no longer wipes itself on a second start after a failed recovery; a hostile follow hello is dropped, a port outside 0 to 65535 exits with 2, and `DIVERGED` is printed on stderr. Details: DESIGN.md 11.6 items 37 to 48.
- `inspect` takes `--dir`; errors start with `duraq:`; the follower logs what is wrong with its link once; benchmark B10 runs again, and a smoke test runs every benchmark.
- The queue-chaos workflow ran on f550f08 (run 48282859613): 21 of 21 runs clean; its outputs replace those of the first run under `chaos/results/`.
- Benchmarks B3 to B8, B10 and B12 ran again on f550f08; their new result files replace the old ones in `bench/results/`.

## M6: replication to one follower (2026-12-09, bdc50d9)

- `serve --follow`, epochs, `promote` and `DIVERGED`; a reply waits until both nodes have synced its records.
- SIM2 (the simulation with two nodes, failover and promote), KILL2 (two real processes killed with SIGKILL), zoo entries Z20 to Z22.
- Benchmark B12, the cost of a follower; the line limit rose from 2,500 to 3,400, and to 3,450 with the fixes of the review after M6.

## M5: the outside checker (2026-12-09, 0172941)

- `serve --host` and `--max-attempts`, a Docker image, an adapter and a 7-line patch for queue-chaos.
- A CI workflow runs 7 faults with 3 seeds each; its first run was committed under `chaos/results/` (1d0ca91).
- `chaos/local_check.py` runs the same harness without Docker; the test suite runs it in short form.

## M4: server and client (2026-12-09, 9543804)

- The wire protocol, a single-threaded server with group commit, a blocking client and `python -m duraq serve`.
- A simulated network inside SIM, and KILL, which kills the real server with SIGKILL and restarts it.
- Zoo entries Z23 to Z34; benchmarks B3, B7 and B10 (sqlite3).

## M3: a bounded log (2026-12-08, e111fc1)

- Segment roll, snapshots, compaction, admission limits, recovery from a snapshot and several segments.
- `python -m duraq inspect`, and crash enumeration over roll and compaction.
- Zoo entries Z14 to Z19; benchmarks B4, B5 and B6.

## M2: the queue (2026-12-08, 7a0c4d4)

- The queue state machine and the engine: leases, acks, retries with backoff, dead letters, idempotency keys.
- The seeded simulation of clients, workers and crashes, and the history checker (rules H1 to H9).
- Zoo entries Z7 to Z13; benchmark B2 and the simulator part of B8.

## M1: the write-ahead log (2026-12-08, 8e9d8e9)

- The segment and batch format, group commit and recovery, on a `Disk` interface with a real and a simulated disk.
- The written crash model, and crash enumeration after every disk operation.
- Zoo entries Z0 to Z6; benchmarks B0 and B1.
