"""Print the queue-chaos runs as a Markdown table, and exit with 1 if any run is bad (DESIGN.md 11.5).

    python chaos/summary.py OUT   each OUT/<fault>/<seed>/ holds one run: the harness's files, stdout.txt, exit_code

A run is bad if it has no verdict file or no exit code, an exit code other than 0, lost, concurrent or
dup_unexplained above zero, a fault that failed (the harness logs FAULT_ERROR and goes on) or fewer faults than
--faults asked for, or a failed enqueue (ENQ_RETRY: the producer stalls, and the harness excuses duplicates of those
jobs). For a bad run, its output, the broker's log, the workers' stderr and the timeline of its first bad jobs go to
stderr, so that the job log alone shows what happened. The table ends with what the verdict cannot see (DESIGN.md
section 12).
"""

import glob
import json
import os
import sys

COUNTS = ("lost", "concurrent", "dup_unexplained", "dup_complete", "lease_overlap", "redelivered")
LIMITS = """
What this verdict cannot see (DESIGN.md section 12, README.md "The outside checker"):
- A broker restart is a process crash (STOPSIGNAL SIGKILL): the page cache survives, so a missing sync is not found.
- In CI the server runs in a Linux container, where F_FULLFSYNC does not exist; local runs on macOS use it.
  Power loss is tested by CE and SIM only.
- The producer is never cut off, so a retried enqueue is never tested, and a duplicate near a restart is excused."""


def show(run: str, bad_jobs: list[int]) -> None:
    for path in [f"{run}/stdout.txt", f"{run}/broker-docker.log", *sorted(glob.glob(f"{run}/worker-*.stderr"))]:
        if os.path.exists(path):
            lines = open(path, errors="replace").read().splitlines()
            print(f"--- {path} (last 40 of {len(lines)} lines)", *lines[-40:], sep="\n", file=sys.stderr)
    for path in glob.glob(f"{run}/*.events.tsv"):  # faults (job -1) and the events of the first five bad jobs
        print(f"--- {path}, jobs {bad_jobs[:5]}", file=sys.stderr)
        for line in open(path):
            if line.split("\t")[1] in {"-1", *map(str, bad_jobs[:5])}:
                print(line, end="", file=sys.stderr)


def main(out: str) -> int:
    print("| Fault | Seed | Exit | Jobs | Faults | Completed once | " + " | ".join(COUNTS) +
          " | Worker exits | Enqueue retries |")
    print("|---" * (8 + len(COUNTS)) + "|")
    runs, bad = sorted(glob.glob(f"{out}/*/*/")), 0
    for run in runs:
        run = run.rstrip("/")
        fault, seed = run.split("/")[-2:]
        code = open(f"{run}/exit_code").read().strip() if os.path.exists(f"{run}/exit_code") else "none"
        verdicts = glob.glob(f"{run}/*.json")
        if len(verdicts) != 1:
            print(f"| {fault} | {seed} | {code} | no verdict |" + " |" * (4 + len(COUNTS)))
            bad += 1
            show(run, [])
            continue
        verdict = json.load(open(verdicts[0]))
        result = verdict["result"]
        counts = [len(result[name]) for name in COUNTS]
        events = "".join(open(path).read() for path in glob.glob(f"{run}/*.events.tsv"))
        retries = events.count("ENQ_RETRY\t")
        print(f"| {fault} | {seed} | {code} | {verdict['jobs_enqueued']} | {verdict['faults_injected']} | "
              f"{result['completed_once']} | " + " | ".join(map(str, counts)) +
              f" | {len(verdict['worker_exits'])} | {retries} |")
        cfg = verdict["config"]
        missed = cfg["fault"] != "none" and verdict["faults_injected"] < cfg["faults"]
        if code != "0" or any(counts[:3]) or missed or "FAULT_ERROR\t" in events or retries:
            bad += 1
            show(run, result["lost"] + result["concurrent"] + result["dup_unexplained"])
    print(f"\n{bad} bad runs of {len(runs)}" if bad or not runs else
          f"\nNone of {len(runs)} runs is bad: no lost, concurrent or dup_unexplained job, no missed fault, no failed "
          "enqueue.")
    print(LIMITS)
    return 1 if bad or not runs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
