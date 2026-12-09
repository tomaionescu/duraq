# queue-chaos against duraq in Docker

Raw, unedited outputs of GitHub Actions run 48282859613 (2026-12-09, ubuntu-latest, commit f550f08): one directory per fault and seed, as `.github/workflows/chaos.yml` wrote them. The harness is queue-chaos at commit d9b9942 with `chaos/queue-chaos.patch` applied (a `duraq` backend and a copy of the broker log); it is not an unmodified upstream run. The table below is the output of `python chaos/summary.py chaos/results`.

| Fault | Seed | Exit | Jobs | Faults | Completed once | lost | concurrent | dup_unexplained | dup_complete | lease_overlap | redelivered | Worker exits | Enqueue retries |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| broker-restart | seed1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| broker-restart | seed2 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| broker-restart | seed3 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| kill | seed1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 8 | 0 | 0 |
| kill | seed2 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 4 | 0 | 0 |
| kill | seed3 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 8 | 0 | 0 |
| mix | seed1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| mix | seed2 | 0 | 600 | 3 | 596 | 0 | 0 | 0 | 4 | 0 | 0 | 0 | 0 |
| mix | seed3 | 0 | 600 | 3 | 590 | 0 | 0 | 0 | 10 | 0 | 0 | 0 | 0 |
| none | seed1 | 0 | 600 | 0 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| none | seed2 | 0 | 600 | 0 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| none | seed3 | 0 | 600 | 0 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| partition | seed1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| partition | seed2 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| partition | seed3 | 0 | 600 | 3 | 592 | 0 | 0 | 0 | 8 | 0 | 0 | 0 | 0 |
| pause | seed1 | 0 | 600 | 3 | 592 | 0 | 0 | 0 | 8 | 8 | 0 | 0 | 0 |
| pause | seed2 | 0 | 600 | 3 | 596 | 0 | 0 | 0 | 4 | 4 | 0 | 0 | 0 |
| pause | seed3 | 0 | 600 | 3 | 588 | 0 | 0 | 0 | 12 | 12 | 0 | 0 | 0 |
| term | seed1 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| term | seed2 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| term | seed3 | 0 | 600 | 3 | 600 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

None of 21 runs is bad: no lost, concurrent or dup_unexplained job, no missed fault, no failed enqueue.

What this verdict cannot see (DESIGN.md section 12, README.md "The outside checker"):
- A broker restart is a process crash (STOPSIGNAL SIGKILL): the page cache survives, so a missing sync is not found.
- In CI the server runs in a Linux container, where F_FULLFSYNC does not exist; local runs on macOS use it.
  Power loss is tested by CE and SIM only.
- The producer is never cut off, so a retried enqueue is never tested, and a duplicate near a restart is excused.
