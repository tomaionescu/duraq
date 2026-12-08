# duraq

duraq is planned as a single-node durable job queue in Python, standard library only, that owns its storage. The plan is in [DESIGN.md](DESIGN.md).

## Status

Only milestone M1 is built: the write-ahead log, its recovery, a simulated disk with a written power-loss model, a test that crashes the log after every disk operation, and a set of planted bugs that the tests must catch. There is no queue, no server, no snapshot and no segment roll yet. Those are milestones M2 to M6 and are planned only.

Where M1 differs from DESIGN.md, DESIGN.md section 11.1 lists each change.

## What is built

| File | Contents | Lines |
|---|---|---|
| `duraq/disk.py` | `Disk` interface; `RealDisk`. Sync mode `full` uses `F_FULLFSYNC` on macOS and `os.fsync` elsewhere. Modes `fsync` and `none` exist for benchmarks only. Each file stays open from its first write until `unlink` or `close`, and is synced through that descriptor | 91 |
| `duraq/wal.py` | Segment header and batch format, `scan_segment`, `Wal` (`append` copies and buffers; `commit` is one batch, one append, one sync; after a failed commit every later commit raises) | 153 |
| `duraq/recovery.py` | `recover(disk, apply)`: replay the one segment, truncate a torn tail, refuse corruption | 47 |
| `tests/simdisk.py` | `SimDisk` and the crash model | 178 |
| `tests/crashenum.py` | `enumerate_crashes` and the standard workload | 77 |
| `tests/zoo.py` | The planted bugs and their runner | 80 |

A batch is the unit of write, sync and recovery. Recovery decides between a torn write and corruption with one question: is there a valid batch after the first invalid one? If not, the invalid tail is a torn write and is truncated. If so, recovery refuses to start and names the file and byte offset. Damage with no intact batch after it cannot be told from a torn write and is truncated without a report. That covers damage inside the last batch, and damage that starts earlier and reaches the last batch: every batch from the first damaged one is lost (DESIGN.md G4). The bit-flip test checks single bit flips only.

## The crash model

Durability is tested against this model only. **Real power loss is untested.** It cannot be produced on the development laptop, and killing a process does not lose the page cache, so a kill test could not find a missing sync either. Power loss, sync errors and bit flips are simulated only.

After a crash, `SimDisk.crash_states()` yields these disks, at a fixed set of cut points:

- Bytes covered by a sync that returned are intact.
- Each file's operations since its last sync (appends and truncates) are pending. Any prefix of them survives, from none to all.
- The next pending append may be cut at byte 1, 23, 24, 25, half, length - 1, and at the first and last 512-byte file boundary inside it. The missing part is absent, zeros, or seeded garbage.
- The full append with its first, middle or last 512-byte sector replaced by garbage.
- An earlier pending append replaced by garbage while the later operations are kept. The log itself never has two pending operations on one file, so only `tests/test_simdisk.py` reaches this case and the prefixes of several operations.
- Create and unlink are durable only after `sync_dir`. Any prefix of the unsynced directory operations survives, in issue order, combined with every file variant above. Syncing a file does not make its directory entry durable.
- A sync that returns an error drops that file's pending operations. Linux ext4 does not do this: the failed pages stay readable. So `Wal` refuses every commit after a failed one, and a test checks that directly.
- `crash_random(rng)` samples one disk in which a random subset of the directory operations survived.

Out of scope: a drive that reports a flush it did not do, misdirected writes, damage that keeps a valid CRC-32. Garbage is assumed never to form a segment header or a batch whose CRC matches. A stale valid batch from an old file counts as an old block reappearing, which is out of scope.

Known limits of recovery (DESIGN.md 7.1):

- A torn last batch whose payload contains a complete valid batch with a high enough LSN makes recovery refuse to start. No data is lost. Any payload that contains a copy of such a batch is enough, for example a job that carries a copy of another queue's log. Crash enumeration produces this state when such a payload is in the workload.
- The search for a valid batch after an invalid one is quadratic in the size of a crafted torn tail: 12.58 s for a 4095 KiB tail of fake batch headers (command in DESIGN.md 7.1).

## Tests

All tests run with `uv run --with pytest --with hypothesis pytest -q`. In this session, `PYTHONHASHSEED=0` and `PYTHONHASHSEED=987654` with `uv run --python 3.10 ...`, `--python 3.14 ...` and `--python 3.15 ...` printed: `51 passed in 8.73s` and `8.80s` (Python 3.10.4), `7.92s` and `7.99s` (3.14.0), `8.93s` and `8.90s` (3.15.2), on macOS.

| Kind | File | What it checks |
|---|---|---|
| CE | `tests/test_crash_wal.py` | Crash after every disk operation of the workload, check every crash state, and crash again after every operation of the recovery of each state. Invariants I1 to I5 of DESIGN.md 9.2 |
| FLIP | `tests/test_flip.py` | Flip every bit of a small synced log. Header or a non-last batch: `Corruption` at that batch's offset. Last batch: truncated |
| FAULT | `tests/test_fault.py` | Make each sync fail in turn. The workload must stop with `OSError`, nothing after the failed sync is acknowledged, every acknowledged record survives every crash state. A commit after a failed one raises |
| CODEC | `tests/test_codec.py` | Header and batch round trips, single bit flips rejected, the validity rules of DESIGN.md 5.2 and 5.3, the 4 MiB limit of `Wal.append` on both sides, scanning arbitrary bytes never raises |
| DIFF | `tests/test_realdisk.py` | Random operation sequences give the same bytes, names and errors on `RealDisk` and `SimDisk`. Spy tests: which sync call `RealDisk` makes in each mode and which file it reaches; the file stays open from write to sync. Short writes, unknown sync mode, a log reopened by a new `RealDisk` is appended at its end, a `RealDisk` used after `close` |
| Recovery | `tests/test_recovery.py` | A gap in LSNs, a header that names another LSN, two segments, a leftover `*.tmp` file, a full 4 MiB batch, both sides of the LSN test in the later-batch search, a payload buffer changed after `append` |
| Model | `tests/test_simdisk.py` | Each kind of state in the crash model above is produced; `flip` damages the synced bytes |
| Power loss | `tests/test_powerloss.py` | 20,000 seeded random workloads on a second implementation of the crash model that shares no code with `SimDisk`: the power is cut at a random disk operation, also inside recovery, up to five times per seed. Every record whose commit returned comes back, in order and unchanged, and no other record appears |
| ZOO | `tests/test_zoo.py` | Each planted bug makes its named test fail, and each named test passes on an unchanged copy |

The standard CE workload is 20 commits of 1 to 5 records, sizes 0 to 700 bytes, seed 1. Measured with `uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload`, three times, same result each time:

`CE standard workload: 3011 crash states checked {'inside recovery': 2431, 'after workload ops': 580} in 0.3 s`

That is 580 states after the workload's operations and 2,431 states after crashes inside the recovery of those states. The test requires exactly these numbers, so a smaller crash model fails it. The same file also runs 25 small hypothesis-generated workloads through the same enumeration, and 300 `crash_random` states.

CI is configured in `.github/workflows/ci.yml` (Ubuntu and macOS, Python 3.10, 3.14 and 3.15). It has not run yet, so M1's done-condition 6 (CI green) is open. On Linux, `RealDisk` uses `os.fsync` and the Z0 entry is skipped.

## Bug zoo

Each entry is an exact text replacement applied to a copy of the source (DESIGN.md D18). The named test must fail, and its output must contain the expected failure text, so an unrelated error does not count as a catch. Measured with `uv run --with pytest --with hypothesis python tests/zoo.py` (Python 3.15.2):

| # | Planted bug | Test | Caught | Case that failed | Seconds |
|---|---|---|---|---|---|
| Z1 | commit returns without calling sync | `test_ce_standard_workload` | yes | 20 | 0.6 |
| Z2 | the batch CRC is not checked on recovery | `test_ce_standard_workload` | yes | 34 | 0.6 |
| Z3 | a torn tail is not truncated before new appends | `test_ce_standard_workload` | yes | 21 | 0.6 |
| Z4 | recovery truncates at any bad batch (no later-batch check) | `test_flip_every_bit` | yes | 193 | 0.6 |
| Z5 | no sync_dir after creating the segment | `test_ce_standard_workload` | yes | 45 | 0.6 |
| Z6 | a sync error is caught and the sync retried | `test_fault_every_sync` | yes | 2 | 0.6 |
| Z0 | RealDisk.sync uses plain fsync | `test_sync_call` | yes | - | 0.5 |

"Case that failed" counts the cases checked up to and including the first failure: crash states of the outer enumeration for CE, bit flips for FLIP, syncs for FAULT. "Seconds" is the wall time of one run: copy, plant, run pytest in a subprocess.

What made each test fail: Z1 and Z5 broke I1 (a committed record was missing). Z2 broke I2 (a cut batch with zeros was accepted as a record). Z3 made the restart after continuing raise `Corruption` (I4, I5). Z4 truncated where `Corruption` was expected. Z6 kept going after a failed sync.

Z0 cannot be caught in simulation. The spy test sees it on macOS only, so the zoo runs that entry on macOS only.

Outside the zoo, 63 one-line breaks were planted in copies of the source (core, `SimDisk` and the enumerator), and the suite without the zoo was run on each (Python 3.14.7, a script outside the project). 61 made a test fail. The two not caught change no behaviour in M1: `body_len` 0 accepted (rule 4 of DESIGN.md 5.3 already requires at least one record), and `next_lsn` computed without `base_lsn` (M1's only segment starts at LSN 1). One of the 61, removing the sync after the torn-tail truncate, fails only because the number of crash states changes. No recovered record changes. Under the model a later synced append makes the truncate durable with it. The code keeps the sync (DESIGN.md 11.1 items 14 and 15).

A second round planted 20 other one-line breaks the same way (9 in `duraq/`, 8 in `tests/simdisk.py`, 3 in other test files; the zoo was included for breaks in test files), on Python 3.14.0. 15 made a test fail. Three of those, all in `SimDisk` or the enumerator, failed only the exact crash-state count of CE. Tests were added for three of the five misses: a log reopened by a new `RealDisk` was overwritten from byte 0 when the reopen dropped `O_APPEND`; `close` left stale descriptor numbers in use; `SimDisk.flip` did not damage the synced copy. With them, 18 of 20 fail a test. The two left weaken a check inside a test (the file-bytes part of I3, and the crash-state loop of FAULT). No planted bug needs those checks, so they stay untested.

## Benchmarks

Machine for both: macOS 27.2.1, arm64 (Apple silicon), Python 3.15.2, on AC power, 2026-12-08. The machine was not idle: the 1-minute load average was 2.8 when B0 started and 2.4 when B1 started (recorded in each JSON file). The model name was not recorded: the `sysctl` call was refused in the environment where the benchmarks ran. Raw samples are in `bench/results/`. The tables below are printed from those files by `--table`.

### B0: what a sync costs

`uv run python bench/sync_bench.py` (52 s). Each sample appends one block and times only the sync call. `F_FULLFSYNC` succeeded on a directory descriptor, so `RealDisk.sync_dir` uses it.

Runs: 5 of 1000 samples each. F_FULLFSYNC on a directory descriptor: ok.

| Sync call | Write size | p50 µs | p99 µs | max µs | p50 range over runs µs |
|---|---|---|---|---|---|
| fsync (not power-safe on macOS) | 4 KiB | 23 | 31 | 1552 | 23 to 25 |
| fsync (not power-safe on macOS) | 64 KiB | 23 | 33 | 56 | 23 to 25 |
| fsync (not power-safe on macOS) | 1024 KiB | 87 | 101 | 20014 | 86 to 88 |
| F_FULLFSYNC | 4 KiB | 3011 | 3874 | 7214 | 3011 to 3062 |
| F_FULLFSYNC | 64 KiB | 3077 | 3861 | 4779 | 3071 to 3126 |
| F_FULLFSYNC | 1024 KiB | 3760 | 4781 | 7098 | 3707 to 3778 |

The 20.0 ms maximum for `fsync` at 1 MiB and the 1.6 ms maximum at 4 KiB are single samples. Section 1.1 of DESIGN.md had about 47 µs for `fsync` and about 4.9 ms for `F_FULLFSYNC`, measured informally before this run.

### B1: group commit at the log level

`uv run python bench/wal_bench.py` (74 s). The `Wal` in process on `RealDisk`. Commit latency is one `Wal.commit` call: encode the batch, write it through the file's open descriptor, and sync that descriptor. Records/s is records committed divided by the wall time of the loop, including `Wal.append`. In mode `none` a commit makes no sync call, so Commits/s there is not a sync rate.

Runs: 5 of 200 commits each. One sync call per commit (mode none makes no call). Values from the median run by records/s.

| Sync mode | Payload | Records per commit | Records/s | Records/s range | Commits/s | Commit p50 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|---|
| full | 100 B | 1 | 325 | 313 to 331 | 325 | 3.139 | 4.029 | 4.918 |
| full | 100 B | 2 | 672 | 628 to 695 | 336 | 3.115 | 4.131 | 4.219 |
| full | 100 B | 4 | 1,333 | 1,303 to 1,344 | 333 | 3.135 | 4.199 | 4.222 |
| full | 100 B | 8 | 2,746 | 2,664 to 2,874 | 343 | 3.047 | 4.168 | 4.231 |
| full | 100 B | 16 | 5,221 | 5,197 to 5,962 | 326 | 3.101 | 4.221 | 4.272 |
| full | 100 B | 32 | 11,353 | 9,552 to 11,888 | 355 | 2.982 | 4.153 | 4.181 |
| full | 100 B | 64 | 19,456 | 18,582 to 20,141 | 304 | 3.768 | 4.226 | 4.711 |
| full | 100 B | 128 | 39,461 | 34,499 to 41,766 | 308 | 3.135 | 4.225 | 4.312 |
| full | 100 B | 256 | 72,635 | 66,925 to 74,757 | 284 | 3.750 | 4.283 | 4.350 |
| full | 100 B | 512 | 142,285 | 138,022 to 152,032 | 278 | 3.738 | 6.916 | 7.075 |
| full | 100 B | 1024 | 272,724 | 265,594 to 282,651 | 266 | 3.730 | 4.196 | 4.708 |
| full | 1024 B | 1 | 374 | 337 to 413 | 374 | 2.797 | 4.217 | 4.340 |
| full | 1024 B | 2 | 745 | 690 to 762 | 372 | 2.049 | 4.154 | 4.650 |
| full | 1024 B | 4 | 1,365 | 1,358 to 1,466 | 341 | 3.068 | 4.183 | 4.817 |
| full | 1024 B | 8 | 2,717 | 2,497 to 2,937 | 340 | 2.719 | 4.221 | 8.762 |
| full | 1024 B | 16 | 4,961 | 4,822 to 5,919 | 310 | 3.170 | 4.182 | 4.206 |
| full | 1024 B | 32 | 9,291 | 8,865 to 10,178 | 290 | 3.810 | 4.317 | 4.748 |
| full | 1024 B | 64 | 19,310 | 18,184 to 19,636 | 302 | 3.146 | 4.072 | 4.416 |
| full | 1024 B | 128 | 37,934 | 34,054 to 38,210 | 296 | 3.159 | 4.144 | 4.147 |
| full | 1024 B | 256 | 77,369 | 68,092 to 83,825 | 302 | 3.110 | 4.106 | 4.430 |
| full | 1024 B | 512 | 156,862 | 145,793 to 161,291 | 306 | 3.558 | 4.418 | 4.503 |
| full | 1024 B | 1024 | 264,055 | 259,462 to 264,370 | 258 | 3.768 | 5.007 | 8.436 |
| fsync (not power-safe on macOS) | 100 B | 1 | 31,418 | 24,165 to 39,374 | 31,418 | 0.030 | 0.055 | 0.058 |
| fsync (not power-safe on macOS) | 100 B | 2 | 79,028 | 73,235 to 81,774 | 39,514 | 0.024 | 0.040 | 0.046 |
| fsync (not power-safe on macOS) | 100 B | 4 | 163,410 | 157,487 to 167,000 | 40,852 | 0.023 | 0.043 | 0.047 |
| fsync (not power-safe on macOS) | 100 B | 8 | 311,655 | 306,553 to 327,190 | 38,957 | 0.024 | 0.041 | 0.046 |
| fsync (not power-safe on macOS) | 100 B | 16 | 549,486 | 488,714 to 564,972 | 34,343 | 0.026 | 0.040 | 0.041 |
| fsync (not power-safe on macOS) | 100 B | 32 | 955,914 | 943,049 to 977,118 | 29,872 | 0.029 | 0.045 | 0.046 |
| fsync (not power-safe on macOS) | 100 B | 64 | 1,369,814 | 707,798 to 1,414,853 | 21,403 | 0.040 | 0.053 | 0.058 |
| fsync (not power-safe on macOS) | 100 B | 128 | 1,811,604 | 1,016,157 to 2,272,769 | 14,153 | 0.044 | 0.057 | 1.795 |
| fsync (not power-safe on macOS) | 100 B | 256 | 3,341,201 | 3,318,561 to 3,362,264 | 13,052 | 0.051 | 0.060 | 0.062 |
| fsync (not power-safe on macOS) | 100 B | 512 | 4,074,223 | 4,006,625 to 4,094,894 | 7,957 | 0.072 | 0.082 | 0.083 |
| fsync (not power-safe on macOS) | 100 B | 1024 | 4,675,025 | 4,593,641 to 4,691,460 | 4,565 | 0.114 | 0.128 | 0.151 |
| fsync (not power-safe on macOS) | 1024 B | 1 | 44,664 | 38,860 to 45,173 | 44,664 | 0.021 | 0.036 | 0.043 |
| fsync (not power-safe on macOS) | 1024 B | 2 | 79,642 | 79,380 to 84,766 | 39,821 | 0.024 | 0.035 | 0.038 |
| fsync (not power-safe on macOS) | 1024 B | 4 | 134,715 | 127,226 to 138,736 | 33,679 | 0.028 | 0.041 | 0.043 |
| fsync (not power-safe on macOS) | 1024 B | 8 | 147,244 | 75,821 to 178,581 | 18,405 | 0.038 | 0.783 | 1.051 |
| fsync (not power-safe on macOS) | 1024 B | 16 | 303,718 | 202,348 to 366,808 | 18,982 | 0.051 | 0.063 | 0.066 |
| fsync (not power-safe on macOS) | 1024 B | 32 | 769,123 | 759,790 to 779,893 | 24,035 | 0.037 | 0.048 | 0.065 |
| fsync (not power-safe on macOS) | 1024 B | 64 | 1,210,955 | 1,180,803 to 1,246,758 | 18,921 | 0.044 | 0.056 | 0.064 |
| fsync (not power-safe on macOS) | 1024 B | 128 | 1,669,715 | 1,641,925 to 1,676,119 | 13,045 | 0.062 | 0.073 | 0.075 |
| fsync (not power-safe on macOS) | 1024 B | 256 | 1,973,776 | 1,889,819 to 2,009,344 | 7,710 | 0.100 | 0.116 | 0.120 |
| fsync (not power-safe on macOS) | 1024 B | 512 | 2,336,020 | 2,238,645 to 2,393,430 | 4,563 | 0.164 | 0.185 | 0.193 |
| fsync (not power-safe on macOS) | 1024 B | 1024 | 2,454,228 | 2,431,340 to 2,473,276 | 2,397 | 0.309 | 0.337 | 0.345 |
| none (page cache only) | 100 B | 1 | 392,157 | 378,489 to 398,109 | 392,157 | 0.002 | 0.004 | 0.008 |
| none (page cache only) | 100 B | 2 | 728,929 | 672,645 to 745,921 | 364,465 | 0.002 | 0.005 | 0.007 |
| none (page cache only) | 100 B | 4 | 1,242,637 | 1,152,877 to 1,247,725 | 310,659 | 0.002 | 0.005 | 0.007 |
| none (page cache only) | 100 B | 8 | 1,933,633 | 1,861,456 to 1,986,961 | 241,704 | 0.003 | 0.005 | 0.006 |
| none (page cache only) | 100 B | 16 | 2,702,132 | 2,570,797 to 2,753,380 | 168,883 | 0.004 | 0.006 | 0.007 |
| none (page cache only) | 100 B | 32 | 3,481,652 | 3,418,195 to 3,501,175 | 108,802 | 0.006 | 0.009 | 0.010 |
| none (page cache only) | 100 B | 64 | 4,118,183 | 4,018,890 to 4,263,527 | 64,347 | 0.009 | 0.013 | 0.017 |
| none (page cache only) | 100 B | 128 | 4,747,737 | 4,641,324 to 4,791,092 | 37,092 | 0.014 | 0.019 | 0.024 |
| none (page cache only) | 100 B | 256 | 5,153,044 | 5,055,105 to 5,224,556 | 20,129 | 0.024 | 0.027 | 0.029 |
| none (page cache only) | 100 B | 512 | 5,353,257 | 5,345,584 to 5,383,807 | 10,456 | 0.043 | 0.054 | 0.153 |
| none (page cache only) | 100 B | 1024 | 5,520,805 | 5,488,679 to 5,560,074 | 5,391 | 0.081 | 0.101 | 0.201 |
| none (page cache only) | 1024 B | 1 | 331,400 | 322,841 to 340,015 | 331,400 | 0.002 | 0.005 | 0.006 |
| none (page cache only) | 1024 B | 2 | 534,670 | 514,276 to 544,805 | 267,335 | 0.004 | 0.006 | 0.008 |
| none (page cache only) | 1024 B | 4 | 801,569 | 757,486 to 812,595 | 200,392 | 0.004 | 0.005 | 0.008 |
| none (page cache only) | 1024 B | 8 | 1,242,758 | 1,180,449 to 1,278,721 | 155,345 | 0.005 | 0.008 | 0.009 |
| none (page cache only) | 1024 B | 16 | 1,725,804 | 1,671,891 to 1,755,870 | 107,863 | 0.007 | 0.010 | 0.015 |
| none (page cache only) | 1024 B | 32 | 2,143,425 | 2,108,356 to 2,171,117 | 66,982 | 0.011 | 0.014 | 0.016 |
| none (page cache only) | 1024 B | 64 | 2,672,001 | 2,538,213 to 2,734,288 | 41,750 | 0.016 | 0.020 | 0.119 |
| none (page cache only) | 1024 B | 128 | 2,915,745 | 2,836,762 to 2,937,689 | 22,779 | 0.029 | 0.117 | 0.129 |
| none (page cache only) | 1024 B | 256 | 3,072,230 | 3,038,305 to 3,105,885 | 12,001 | 0.054 | 0.145 | 0.151 |
| none (page cache only) | 1024 B | 512 | 3,086,980 | 3,061,865 to 3,166,623 | 6,029 | 0.106 | 0.203 | 0.205 |
| none (page cache only) | 1024 B | 1024 | 3,149,283 | 3,124,936 to 3,188,851 | 3,075 | 0.207 | 0.319 | 0.356 |

What the table shows, in mode `full`: about 260 to 370 commits per second whatever the batch size, so records per second grows with records per commit, from 325 at one record (100 B) to about 273,000 at 1,024 records. DESIGN.md predicted about 200 commits per second for one record per commit; this run measured 325 (100 B) and 374 (1 KiB).

Some rows have a wide range between runs, for example `fsync` at 100 B with 64 and 128 records, and at 1 KiB with 8 and 16 records (p99 0.783 ms at 8). The cause was not found.

This run replaced an earlier B1 result of the same day. It is the first with `RealDisk` keeping each file open (DESIGN.md 11.1 item 18) and the first on Python 3.15.2.

## How to run

```
uv run --with pytest --with hypothesis pytest -q           # all tests, including the zoo
uv run --with pytest --with hypothesis pytest -q -s tests/test_crash_wal.py::test_ce_standard_workload
uv run --with pytest --with hypothesis python tests/zoo.py # the zoo table
uv run python bench/sync_bench.py                          # B0, writes bench/results/b0-DATE.json
uv run python bench/wal_bench.py                           # B1, writes bench/results/b1-DATE.json
uv run python bench/wal_bench.py --table bench/results/b1-2026-12-08.json
```

Both benchmarks accept `--runs`, `--samples` or `--commits`, and `--dir` to measure a directory on another drive.

## Not built yet

Everything after M1 in DESIGN.md section 11 is planned: the queue state machine and the seeded simulation with a history checker (M2), segments, snapshots and admission (M3), the server and a real kill loop (M4), an outside checker (M5), replication (M6).

## License

MIT
