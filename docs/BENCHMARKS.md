# Benchmarks

Every table below is printed by the benchmark's own script from a result file in [`bench/results/`](../bench/results/), with `--table FILE`. Each result file holds the raw samples and the machine facts: platform, model, Python version, commit, date, power source and load average.

## Machine and load

- **Machine:** one laptop, macOS 27.2.1 on arm64 (Apple silicon), on AC power, internal SSD. B3 to B12 record the model `Mac17,13`; B0 to B2 recorded no model.
- **Python:** 3.14.0 for B3 to B12, 3.15.2 for B0 to B2.
- **Load:** the 1-minute load average when each run started is in each table's first line, or below. B0 to B2 ran at 1.7 to 2.4, the others at 2 to 5. Other work shared the machine, so times vary from run to run. Byte and record counts do not depend on load.
- **Code:** B3 to B10 ran on 2026-12-09 on the M6 commit `bdc50d9`; B12 ran the same day on the M6 code just before it was committed (the file records the commit before it, `1d0ca91`). B0 and B1 ran on 2026-12-08 on the M1 commit `8e9d8e9`, and B2 on the M2 code before it was committed (the file records `8e9d8e9`). The fixes listed in [CHANGELOG.md](../CHANGELOG.md) under "Unreleased" came after these runs and were not measured.

Sync modes: `full` uses `F_FULLFSYNC` on macOS and is the only mode that asks the drive to flush. `fsync` is labelled "not power-safe on macOS", and `none` ("page cache only") makes no sync call. The modes other than `full` exist to show what the drive costs and what Python costs; they say nothing about durability.

Every script accepts `--runs` and `--table FILE`. B0 and B1 also accept `--samples` or `--commits`; B2, B4 and B6 `--jobs`; B8 `--seeds`; `server_bench.py` `--seconds`, `--clients`, `--shares` and `--preload`. B0 to B5, B7, B10 and B12 accept `--dir` to measure a directory on another drive. A run writes `bench/results/BENCH-TIME.json` (or `.json.gz`), where TIME is the UTC time of the run, so a new run never replaces a published file. `tests/test_bench_smoke.py` runs every script at its smallest size in the test suite, so a code change cannot break a benchmark unseen.

| # | Question | Script | Result file |
|---|---|---|---|
| [B0](#b0-what-a-sync-costs) | What does a sync cost | `bench/sync_bench.py` | `b0-2026-12-08.json` |
| [B1](#b1-group-commit-at-the-log-level) | Does group commit work at the log level | `bench/wal_bench.py` | `b1-2026-12-08.json` |
| [B2](#b2-the-cpu-ceiling-of-the-engine) | The CPU ceiling of the engine | `bench/engine_bench.py` | `b2-2026-12-08.json` |
| [B3](#b3-the-server-on-loopback) | Server throughput and latency | `bench/server_bench.py b3` | `b3-2026-12-09T074245.json.gz` |
| [B4](#b4-recovery-time) | Recovery time | `bench/recovery_bench.py` | `b4-2026-12-09T074150.json` |
| [B5](#b5-the-snapshot-pause) | The snapshot pause | `bench/snapshot_bench.py` | `b5-2026-12-09T074214.json` |
| [B6](#b6-memory-per-job-and-per-key) | Memory per job and per key | `bench/memory_bench.py` | `b6-2026-12-09T074227.json` |
| [B7](#b7-the-garbage-collector) | The garbage collector | `bench/server_bench.py b7` | `b7-2026-12-09T074745.json.gz` |
| [B8](#b8-the-cost-of-the-simulation) | The cost of the simulation | `bench/sim_bench.py` | `b8-2026-12-09T074237.json` |
| B9 | Do the tests fail | `tests/zoo.py` | [the zoo table in TESTING.md](TESTING.md#the-bug-zoo) |
| [B10](#b10-a-plain-alternative-sqlite3) | A plain alternative: sqlite3 | `bench/server_bench.py b10` | `b10-2026-12-09T075100.json.gz` |
| B11 | The outside checker's verdict | `.github/workflows/chaos.yml` | [`chaos/results/`](../chaos/results/README.md) |
| [B12](#b12-the-cost-of-a-follower) | The cost of a follower | `bench/server_bench.py b12` | `b12-2026-12-09T063632.json.gz` |

`bench/results/` also holds `kill-2026-12-09T094804.txt`, the full output of the KILL long run ([TESTING.md](TESTING.md#kill-the-real-server-killed-with-sigkill)).

## B0: what a sync costs

`python3 bench/sync_bench.py`. Each sample appends one block and times only the sync call. Python 3.15.2, load average 2.4. `F_FULLFSYNC` succeeded on a directory descriptor, so `RealDisk.sync_dir` uses it.

Runs: 5 of 1000 samples each. F_FULLFSYNC on a directory descriptor: ok.

| Sync call | Write size | p50 µs | p99 µs | max µs | p50 range over runs µs |
|---|---|---|---|---|---|
| fsync (not power-safe on macOS) | 4 KiB | 22 | 38 | 1396 | 21 to 24 |
| fsync (not power-safe on macOS) | 64 KiB | 22 | 29 | 38 | 22 to 24 |
| fsync (not power-safe on macOS) | 1024 KiB | 88 | 100 | 18711 | 87 to 91 |
| F_FULLFSYNC | 4 KiB | 3149 | 4153 | 7472 | 3121 to 3207 |
| F_FULLFSYNC | 64 KiB | 3102 | 4112 | 6901 | 3082 to 3122 |
| F_FULLFSYNC | 1024 KiB | 3703 | 4159 | 5855 | 3679 to 3710 |

The maxima are from the median run. `F_FULLFSYNC` costs about 3.1 ms whatever the write size up to 64 KiB, 140 times a plain `fsync`, which on macOS does not ask the drive to flush.

## B1: group commit at the log level

`python3 bench/wal_bench.py`. The `Wal` in process on `RealDisk`. Commit latency is one `Wal.commit` call: encode the batch, write it through the file's open descriptor, and sync that descriptor. Records/s is the records committed divided by the wall time of the loop, including `Wal.append`. In mode `none` a commit makes no sync call, so Commits/s there is not a sync rate. Python 3.15.2, load average 2.1.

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

In mode `full` the log did 217 to 316 commits per second whatever the batch size, so records per second grows with records per commit: from 309 with one 100-byte record per commit to 244,748 with 1,024. Some rows of mode `fsync` have a wide range between runs (100 B with 64 and 128 records, 1 KiB with 8 and 16 records); the cause was not found.

## B2: the CPU ceiling of the engine

`python3 bench/engine_bench.py`. In process on `RealDisk` in sync mode `none`, so no number here says anything about durability. One cycle is k enqueues, a commit, one lease of k jobs, a commit, k acks, a commit. Payload 100 B, no key. Python 3.15.2, load average 1.7. The file also holds `cProfile` output.

Runs: 5 of 200000 jobs each, payload 100 B, sync mode none (page cache only). One job is 3 records (ENQUEUE, LEASE, ACK). Values from the median run.

| Jobs per commit | Jobs/s | Jobs/s range | Engine calls/s | Records/s | Commits/s |
|---|---|---|---|---|---|
| 1 | 111,695 | 110,113 to 112,458 | 335,085 | 335,085 | 335,085 |
| 16 | 436,617 | 434,828 to 439,658 | 900,523 | 1,309,852 | 81,866 |
| 256 | 556,616 | 545,540 to 560,462 | 1,115,407 | 1,669,849 | 6,523 |

With one job per commit the profile is led by `os.write`, then `encode_batch` and `State.apply`; with 16 and 256 jobs per commit `State.apply`, `Wal.append`, `Engine.enqueue` and `Engine._write` lead. In mode `full` the drive allows about 240 to 310 commits per second (B1), far below these rates, so the server's throughput is set by the sync, not by the engine's CPU time.

## B3: the server on loopback

`python3 bench/server_bench.py b3`. The server runs in a child process exactly as `serve()` runs, with timers around each loop iteration and each commit. Load generators run in 4 other processes, each with its own connections. A job is three requests: enqueue (100-byte payload, a key), lease of 1 job, ack. Closed loop: each client has one request in flight. Open loop: jobs arrive at fixed times at 50%, 80% and 95% of the best closed-loop rate in mode `full`, spread over 64 connections, and a job's latency counts from its scheduled arrival, so a slow reply cannot hide queueing. The Jobs/s of an open-loop row is the jobs completed divided by the time the server took for them ("done in"). "Op" is any of the three requests; "Loop outside the commit" is the time of one loop iteration without its commit. The file holds quantile sketches of every latency, the histogram of records per commit, every GC pass and the load average.

Runs: 5 per row, 4 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 2 to 5. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| closed | duraq | full | 1 client | 82 | 81 to 83 | 1 / 1 | 245 | 4.0 / 7.8 / 14.3 | 4.0 / 6.2 | - | 0.0 / 0.1 / 0.4 | 0 / 1 / 0 | 0.3 |
| closed | duraq | full | 4 clients | 185 | 165 to 189 | 3 / 3 | 278 | 7.9 / 10.8 / 15.2 | 7.9 / 10.8 | - | 0.1 / 0.2 / 0.5 | 0 / 1 / 0 | 0.3 |
| closed | duraq | full | 16 clients | 1,057 | 1,047 to 1,080 | 13 / 15 | 257 | 4.2 / 10.0 / 17.0 | 4.2 / 10.0 | - | 0.2 / 0.4 / 0.9 | 0 / 2 / 0 | 0.1 |
| closed | duraq | full | 64 clients | 3,844 | 3,720 to 3,878 | 62 / 63 | 187 | 5.1 / 12.0 / 20.0 | 5.1 / 12.0 | - | 0.4 / 0.6 / 0.6 | 0 / 8 / 0 | 0.1 |
| closed | duraq | full | 256 clients | 9,580 | 9,510 to 9,778 | 256 / 256 | 113 | 8.9 / 13.9 / 31.6 | 8.9 / 11.8 | - | 1.1 / 1.3 / 2.1 | 0 / 20 / 0 | 1.0 |
| open | duraq | full | 50% (4,790 jobs/s offered, done in 4.02 s) | 4,765 | 4,752 to 4,767 | 71 / 115 | 199 | 5.2 / 11.2 / 17.1 | 5.0 / 10.7 | 17.2 / 28.5 / 36.4 | 0.4 / 0.6 / 0.7 | 0 / 11 / 0 | 0.3 |
| open | duraq | full | 80% (7,664 jobs/s offered, done in 4.02 s) | 7,622 | 7,620 to 7,630 | 115 / 166 | 199 | 5.1 / 11.1 / 16.1 | 5.0 / 10.1 | 17.3 / 25.9 / 34.6 | 0.5 / 0.7 / 1.3 | 0 / 17 / 0 | 0.8 |
| open | duraq | full | 95% (9,101 jobs/s offered, done in 4.02 s) | 9,058 | 9,050 to 9,073 | 138 / 208 | 196 | 5.2 / 11.1 / 16.4 | 5.1 / 10.1 | 17.5 / 24.8 / 34.9 | 0.6 / 1.0 / 1.7 | 0 / 20 / 0 | 1.0 |
| closed | duraq | none | 1 client | 5,312 | 5,229 to 5,365 | 1 / 1 | 15,935 | 0.1 / 0.1 / 5.0 | 0.1 / 0.1 | - | 0.0 / 0.0 / 0.9 | 0 / 42 / 0 | 0.9 |
| closed | duraq | none | 4 clients | 15,558 | 15,268 to 15,587 | 2 / 4 | 23,375 | 0.1 / 0.1 / 4.1 | 0.1 / 0.1 | - | 0.0 / 0.0 / 1.7 | 0 / 76 / 0 | 1.7 |
| closed | duraq | none | 16 clients | 18,423 | 17,747 to 18,713 | 13 / 16 | 4,277 | 0.2 / 0.5 / 8.0 | 0.2 / 0.5 | - | 0.1 / 0.1 / 1.1 | 0 / 37 / 0 | 1.0 |
| closed | duraq | none | 64 clients | 17,494 | 17,482 to 17,586 | 62 / 63 | 853 | 1.2 / 2.4 / 5.5 | 1.2 / 2.4 | - | 0.3 / 0.3 / 1.4 | 0 / 31 / 0 | 1.1 |
| closed | duraq | none | 256 clients | 17,838 | 17,820 to 18,628 | 256 / 256 | 209 | 4.8 / 5.0 / 11.0 | 4.8 / 5.0 | - | 1.0 / 1.2 / 2.0 | 0 / 30 / 0 | 1.0 |

- One client that does not pipeline gets one record per commit: 245 commits per second, so 82 jobs per second, with a median request time of 4.0 ms. The design predicted about 200 commits per second from B0.
- Group commit works through the server: with 256 clients a commit carried a median of 256 records, and the server did 9,580 jobs per second (28,740 requests per second) at 113 commits per second.
- Open loop at 95% of that rate (9,101 jobs per second offered): every job finished, 17.5 ms at the median from arrival to ack and 24.8 ms at p99.
- In mode `none` the server did 5,312 jobs per second with one client and about 17,500 to 18,400 with 16 to 256 clients: that is the CPU ceiling of the server loop in Python.
- No generation-2 GC pass ran inside a measuring window; the longest pass was 1.7 ms.

## B4: recovery time

`python3 bench/recovery_bench.py`. A workload of N jobs runs through the engine on `RealDisk` in sync mode `none`: rounds of 256 jobs with a 16-byte key and a 100-byte payload, each leased and acked; one in ten is nacked first and one in twenty expires first. N / 10 more jobs are enqueued at the end and stay ready. The workload runs twice: with one segment that never rolls, so recovery replays every record, and with the default 16 MiB segments, so rolls and compactions happen as in use. Then `open_engine` on that directory, on `RealDisk` in sync mode `full`, is timed 5 times: recovery (including its sync of the directory and the last segment), loading the snapshot, replaying the records after it, and rebuilding the heaps. The files were just written, so they are read from the page cache; a cold read from the drive was not measured. Load average 3.0.

Runs: 5 per row. open_engine on RealDisk (sync mode full; nothing is written), warm page cache. Values from the median run.

| Jobs | Records | Snapshot | Segment files | Log bytes | Snapshot bytes | Records replayed | Open s (median) | Range s | Records replayed per second of open |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 33,994 | no | 1 | 1,883,599 | 0 | 33,994 | 0.016 | 0.013 to 0.023 | 2,134,424 |
| 10,000 | 33,994 | no | 1 | 1,883,599 | 0 | 33,994 | 0.013 | 0.013 to 0.022 | 2,598,706 |
| 100,000 | 339,940 | no | 1 | 18,835,774 | 0 | 339,940 | 0.162 | 0.160 to 0.164 | 2,092,671 |
| 100,000 | 339,940 | yes | 1 | 2,032,017 | 1,674,800 | 24,126 | 0.031 | 0.028 to 0.033 | 785,607 |
| 1,000,000 | 3,404,476 | no | 1 | 188,627,074 | 0 | 3,404,476 | 2.524 | 2.519 to 3.796 | 1,348,896 |
| 1,000,000 | 3,404,476 | yes | 1 | 3,917,416 | 11,562,544 | 30,112 | 0.091 | 0.077 to 0.091 | 331,635 |

Log bytes by record type, 1,000,000 jobs, one segment (188,627,074 bytes):

| Part | Bytes | Share |
|---|---|---|
| segment headers | 24 | 0.0% |
| batch headers | 478,104 | 0.3% |
| ENQUEUE | 142,991,680 | 75.8% |
| LEASE | 28,806,750 | 15.3% |
| ACK | 12,999,168 | 6.9% |
| RETRY | 3,351,348 | 1.8% |

With 10,000 jobs the log stays under 16 MiB, so the second layout never rolls and is the same as the first. With 1,000,000 jobs and no snapshot, recovery took 2.5 s for 189 MB of log. With compaction, the directory holds an 11.6 MB snapshot and a 3.9 MB segment, and recovery took 0.09 s. The last column divides the records replayed by the whole open time, which includes loading the snapshot, so it is low for the rows with a snapshot. ENQUEUE records are three quarters of the log bytes, because they carry the payload.

## B5: the snapshot pause

`python3 bench/snapshot_bench.py`. N ready jobs with a 16-byte key each are built in memory. 100,000 jobs is the default `max_jobs`; 1,023 jobs of 64 KiB is close to the default `max_bytes` (64 MiB). The loop is blocked for each time below. Load average 2.7.

- **Commit, roll and compact** is the pause as it happens in use. Other jobs are enqueued, leased and acked, so the live jobs stay the same, until the sealed segments reach `max(segment_bytes, 2 × snapshot bytes)`. Then one `engine.commit()` is timed: write and sync its batch, roll (create the new segment, write and sync its header, sync the directory), write the snapshot to a `.tmp` file and sync it, rename it, sync the directory, unlink the old snapshot and every sealed segment, sync the directory again.
- **Compact alone** is `compact` repeated at one LSN: after the first run there is no sealed segment to unlink, and the rename replaces the snapshot of the run before.
- **Encode** is `State.encode` alone.

Runs: 5 per row. Values: median run, and the range over the runs.

| Sync mode | Live jobs | Payload | Snapshot bytes | Commit, roll and compact ms | Range ms | Sealed bytes unlinked | Compact alone ms | Range ms | Encode ms |
|---|---|---|---|---|---|---|---|---|---|
| full | 1,000 | 100 B | 142,048 | 24.9 | 22.8 to 25.9 | 16,777,288 | 11.8 | 8.4 to 12.0 | 0.1 |
| full | 10,000 | 100 B | 1,420,048 | 27.0 | 23.9 to 30.4 | 16,777,288 | 13.7 | 10.7 to 17.0 | 1.3 |
| full | 100,000 | 100 B | 14,200,048 | 40.8 | 38.6 to 41.9 | 34,308,496 | 28.3 | 26.3 to 29.4 | 14.7 |
| full | 1,023 | 65,536 B | 67,086,342 | 52.8 | 43.9 to 58.4 | 134,327,488 | 33.9 | 32.8 to 37.3 | 6.4 |
| none (page cache only) | 1,000 | 100 B | 142,048 | 2.8 | 2.4 to 2.9 | 16,777,288 | 0.5 | 0.4 to 0.5 | 0.1 |
| none (page cache only) | 10,000 | 100 B | 1,420,048 | 4.2 | 3.9 to 4.5 | 16,777,288 | 1.7 | 1.7 to 1.8 | 1.1 |
| none (page cache only) | 100,000 | 100 B | 14,200,048 | 18.9 | 18.4 to 19.5 | 34,308,496 | 16.1 | 16.0 to 16.6 | 14.5 |
| none (page cache only) | 1,023 | 65,536 B | 67,086,342 | 16.9 | 13.2 to 59.5 | 134,327,488 | 11.1 | 10.9 to 13.0 | 5.3 |

At the default limits the pause in use was 40.8 ms for 100,000 small jobs (at most 41.9 ms) and 52.8 ms for 64 MiB of payload (at most 58.4 ms), against 28.3 and 33.9 ms for compact alone. The difference is the batch and its sync, the roll's file and directory syncs, and unlinking 34 MB or 134 MB of sealed segments. Encoding 100,000 small jobs costs more than encoding 1,023 large ones: the cost is per job, not per byte.

## B6: memory per job and per key

`python3 bench/memory_bench.py`. Each case runs in a new process. Jobs are enqueued through the engine on `RealDisk` in sync mode `none`. `tracemalloc` measures the memory Python allocated from just before the first enqueue to the end, divided by the count. Peak RSS is the process's maximum resident size, so it includes the interpreter and `tracemalloc`'s own bookkeeping. The keys case enqueues 65,536 keyed jobs, leases and acks them all, so that only the window of remembered keys is left. Load average 2.8.

Runs: 5 per row, each in a new process. Values: median run, and the range.

| Case | Count | Payload | Traced bytes | Bytes per item | Range per item | Peak RSS MiB |
|---|---|---|---|---|---|---|
| baseline (no jobs) | 0 | 100 B | 0 | 0 | 0 to 0 | 28.0 |
| jobs | 100,000 | 100 B | 50,299,558 | 503 | 503 to 503 | 145.2 |
| jobs | 100,000 | 1,024 B | 142,848,016 | 1,428 | 1,428 to 1,428 | 430.1 |
| keys | 65,536 | 100 B | 34,659,142 | 529 | 529 to 529 | 170.9 |

A ready job with a 100-byte payload and a 16-byte key costs about 503 bytes of Python memory, so about 390 bytes beyond its payload and key. With a 1 KiB payload it costs 1,428 bytes, the same overhead. A remembered key costs about 529 bytes, so a full window of 65,536 keys is about 35 MB. At the default limits (100,000 jobs, 64 MiB of payload, 65,536 keys) this suggests roughly 64 MiB + 40 MB + 35 MB of Python memory. That is arithmetic from these rows, not a measurement of a full queue.

## B7: the garbage collector

`python3 bench/server_bench.py b7`. Before each run, 100,000 jobs are enqueued in process and committed; the server then recovers them, so it holds a large heap. 64 closed-loop clients only enqueue, for 10 s after 0.5 s of warm-up, with the collector on, frozen after recovery (`gc.freeze()`), and off. The file holds every GC pass with its generation and length.

Runs: 5 per row, 10 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 3 to 5. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| b7 | duraq | full | 64 enqueuers, gc on | 10,304 | 10,232 to 10,771 | 62 / 64 | 167 | 5.9 / 12.9 / 64.8 | - | - | 0.5 / 0.8 / 13.9 | 0 / 104 / 0 | 13.4 |
| b7 | duraq | full | 64 enqueuers, gc freeze | 10,328 | 10,121 to 10,552 | 62 / 63 | 168 | 5.9 / 12.9 / 68.2 | - | - | 0.5 / 1.4 / 4.3 | 0 / 104 / 0 | 3.7 |
| b7 | duraq | full | 64 enqueuers, gc off | 10,663 | 10,342 to 10,718 | 62 / 63 | 173 | 5.9 / 12.1 / 66.4 | - | - | 0.5 / 0.7 / 2.3 | 0 / 0 / 0 | 0.0 |

No generation-2 pass ran inside any 10 s window. The longest pass was 13.4 ms with the collector on and 3.7 ms with it frozen (generation 0 or 1). The three ranges overlap, so this run measured no difference in throughput between the modes. None of the runs was long enough to show how often a generation-2 pass comes with a full heap.

## B8: the cost of the simulation

`python3 bench/sim_bench.py`. Seeds 0 to 199 of `tests/sim.py`, as in the SIM test, then the checker on each history. The file holds the time and counts of every seed. Load average 2.6.

Runs: 5 of seeds 0 to 199. Values from the median run by events/s.

| Seeds | Events | Server crashes | With unsynced records | Jobs | Client ops | Simulated time s | Events/s | Events/s range | Simulation s | Checker s |
|---|---|---|---|---|---|---|---|---|---|---|
| 200 | 554,932 | 2,980 | 107 | 6,955 | 58,631 | 1,045 | 409,484 | 406,869 to 412,936 | 1.36 | 0.04 |

Events per seed: min 596, median 2,666, max 6,524.

An event is one call from the event heap: a server step, a client request, a reply, a restart, a clock jump or a check. The counts are those of the SIM test ([TESTING.md](TESTING.md#sim-the-seeded-simulation)). The simulation replays the whole log at every restart to check G5, and rolls and compacts, so 200 seeds take about 1.4 s and 10,000 seeds of the two-node SIM2 about 2 minutes.

## B10: a plain alternative, sqlite3

`python3 bench/server_bench.py b10`. The same server loop, protocol, load generators and payloads as B3, over a sqlite3 table instead of the duraq engine (`bench/sqlite_engine.py`, SQLite 3.50.4): one transaction per loop iteration, `PRAGMA fullfsync=ON`, `synchronous=FULL`, journal modes WAL and DELETE. It implements only what B3 calls: enqueue with a key, lease, ack, expiry. No nack, no dead letters, no window of completed keys. The run used the two-line change to `bench/sqlite_engine.py` that lets the M6 server loop drive it (CHANGELOG, "Unreleased"); the file records the commit before that change, `bdc50d9`.

Runs: 5 per row, 4 s each after 0.5 s of warm-up. Load average (1 min) when the runs started: 2 to 4. Values from the median run by jobs/s.

| Kind | Engine | Sync | Clients or load | Jobs/s | Range | Records per commit p50 / max | Commits/s | Op p50 / p99 / max ms | Lease p50 / p99 ms | Job p50 / p99 / max ms | Loop outside the commit p50 / p99 / max ms | GC passes gen 0 / 1 / 2 | Longest GC pass ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| closed | sqlite-wal | full | 1 client | 80 | 80 to 81 | 1 / 1 | 239 | 4.1 / 7.0 / 14.3 | 4.1 / 8.0 | - | 0.1 / 0.3 / 0.5 | 0 / 1 / 0 | 0.4 |
| closed | sqlite-wal | full | 4 clients | 176 | 160 to 181 | 1 / 3 | 263 | 8.0 / 13.0 / 21.3 | 8.0 / 15.1 | - | 0.2 / 0.4 / 0.8 | 0 / 1 / 0 | 0.4 |
| closed | sqlite-wal | full | 16 clients | 962 | 876 to 988 | 13 / 16 | 229 | 4.9 / 13.7 / 23.1 | 4.9 / 13.7 | - | 0.5 / 0.9 / 1.5 | 0 / 1 / 0 | 0.2 |
| closed | sqlite-wal | full | 64 clients | 3,378 | 3,340 to 3,392 | 62 / 63 | 165 | 6.0 / 13.0 / 24.3 | 6.1 / 13.1 | - | 0.9 / 1.2 / 1.5 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-wal | full | 256 clients | 8,760 | 8,368 to 8,902 | 256 / 256 | 103 | 9.8 / 15.2 / 26.0 | 10.0 / 14.1 | - | 2.4 / 2.7 / 2.9 | 0 / 0 / 0 | 0.0 |
| open | sqlite-wal | full | 50% (4,380 jobs/s offered, done in 4.02 s) | 4,358 | 4,357 to 4,361 | 76 / 170 | 171 | 6.0 / 15.0 / 29.3 | 5.9 / 12.2 | 19.9 / 36.9 / 45.9 | 0.8 / 1.5 / 2.2 | 0 / 1 / 0 | 0.1 |
| open | sqlite-wal | full | 80% (7,008 jobs/s offered, done in 4.02 s) | 6,968 | 6,963 to 6,969 | 106 / 254 | 191 | 5.2 / 12.7 / 30.4 | 5.1 / 11.1 | 17.8 / 30.3 / 48.9 | 0.9 / 1.4 / 2.7 | 0 / 1 / 0 | 0.1 |
| open | sqlite-wal | full | 95% (8,322 jobs/s offered, done in 4.03 s) | 8,268 | 8,266 to 8,275 | 150 / 246 | 165 | 6.1 / 14.4 / 21.8 | 6.0 / 12.1 | 20.9 / 32.2 / 44.4 | 1.3 / 2.3 / 2.8 | 0 / 1 / 0 | 0.1 |
| closed | sqlite-delete | full | 1 client | 27 | 26 to 30 | 1 / 1 | 82 | 12.6 / 17.9 / 23.4 | 12.4 / 18.9 | - | 0.5 / 0.9 / 1.2 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-delete | full | 4 clients | 59 | 56 to 62 | 3 / 3 | 88 | 23.0 / 31.5 / 35.2 | 23.1 / 34.8 | - | 0.5 / 1.0 / 1.3 | 0 / 0 / 0 | 0.0 |
| closed | sqlite-delete | full | 16 clients | 333 | 328 to 336 | 13 / 15 | 84 | 13.2 / 29.7 / 33.9 | 13.2 / 29.7 | - | 0.9 / 1.5 / 2.6 | 0 / 1 / 0 | 0.5 |
| closed | sqlite-delete | full | 64 clients | 1,308 | 1,284 to 1,380 | 62 / 63 | 63 | 15.7 / 32.2 / 44.1 | 15.7 / 32.4 | - | 1.6 / 2.4 / 2.7 | 0 / 1 / 0 | 0.2 |
| closed | sqlite-delete | full | 256 clients | 4,594 | 4,526 to 4,748 | 256 / 256 | 54 | 18.6 / 24.1 / 48.7 | 18.6 / 23.8 | - | 2.7 / 3.4 / 4.0 | 0 / 0 / 0 | 0.0 |
| open | sqlite-delete | full | 50% (2,297 jobs/s offered, done in 4.06 s) | 2,266 | 2,261 to 2,267 | 99 / 124 | 71 | 15.1 / 30.2 / 36.8 | 14.9 / 30.1 | 50.0 / 78.9 / 89.4 | 1.7 / 2.3 / 2.3 | 0 / 1 / 0 | 0.2 |
| open | sqlite-delete | full | 80% (3,676 jobs/s offered, done in 4.06 s) | 3,618 | 3,615 to 3,625 | 162 / 259 | 67 | 15.2 / 32.4 / 46.2 | 14.9 / 29.2 | 51.8 / 75.2 / 92.9 | 2.1 / 3.8 / 6.1 | 0 / 1 / 0 | 0.1 |
| open | sqlite-delete | full | 95% (4,365 jobs/s offered, done in 4.07 s) | 4,292 | 4,285 to 4,301 | 188 / 262 | 69 | 15.0 / 29.5 / 36.3 | 14.3 / 20.2 | 50.5 / 65.6 / 90.7 | 2.2 / 4.1 / 7.7 | 0 / 1 / 0 | 0.1 |

sqlite3 in WAL mode with full syncs matched duraq with one client (80 against 82 jobs per second in B3; the ranges touch at 81) and reached about 91% of it with 256 clients (8,760 against 9,580; the ranges do not overlap). DELETE mode did 27 and 4,594. With one client both make one `F_FULLFSYNC` per job step, about 240 per second, and with many clients both batch. What duraq has that this table does not show: nack, backoff, dead letters, the key window, replication, and a log format whose recovery is tested at every disk operation.

## B12: the cost of a follower

`python3 bench/server_bench.py b12`. B3 in mode `full`, run twice: the leader alone (rows "duraq"), and the leader with a follower (rows "follower"), which is a second process, `python -m duraq serve --follow`, on loopback. **Both nodes share one machine and one drive**, so each job step waits for two `F_FULLFSYNC` calls on the same drive, one after the other: the leader sends a batch after its own sync. Two machines with their own drives were not measured. Each run starts when the follower is in sync. The timers are the leader's.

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

- One client: 80 jobs per second alone, 44 with the follower; a request took 4.0 ms alone and 7.9 ms with it at the median. That is the second sync on the same drive.
- Few clients batch poorly with a follower: at 4 and 16 clients the leader committed a median of 1 to 4 records at a time, requests waited 25 to 29 ms at the median, and the pair did 54 and 181 jobs per second against 160 and 930 alone.
- Many clients batch again: 955 jobs per second at 64 clients (3,824 alone) and 4,158 at 256 (10,165 alone), with a median request of 21 to 22 ms.
- Records per commit with the follower vary a lot from commit to commit: at 64 clients the median was 3 and the largest 60.
- Open loop at 50%, 80% and 95% of the best closed-loop rate with the follower (2,079 to 3,950 jobs per second offered): every job finished, 65 to 69 ms at the median from arrival to ack, and 85 to 88 ms at p99.
