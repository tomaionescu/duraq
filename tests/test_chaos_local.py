"""JUDGE, local and short (DESIGN.md 11.5): the pinned queue-chaos harness runs the adapter against a local server
through chaos/local_check.py, with kill, term, pause and a server restart by SIGKILL. No Docker, no partition.
The tests that need the harness are skipped unless QUEUE_CHAOS names a checkout of the pinned harness with
chaos/queue-chaos.patch applied (CI does). The adapter alone and chaos/summary.py are tested without it.
"""

import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import threading
import time

import pytest

from duraq.client import Client

HARNESS = os.environ.get("QUEUE_CHAOS")
needs_harness = pytest.mark.skipif(not HARNESS, reason="QUEUE_CHAOS does not name a patched queue-chaos checkout")
ROOT = pathlib.Path(__file__).resolve().parent.parent
SHORT = ["--rate", "20", "--workers", "3", "--concurrency", "4", "--work-ms", "100", "--stuck-ms", "1000",
         "--pause-s", "2", "--fault-window", "3"]


def run(root: pathlib.Path, out: pathlib.Path, *options: str) -> tuple[int, dict, str]:
    """(exit code, the harness's verdict, its output and the events). Later options override SHORT."""
    p = subprocess.Popen([sys.executable, root / "chaos" / "local_check.py", HARNESS, *SHORT, *options, "--out", out],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        output = p.communicate(timeout=60)[0]
    except subprocess.TimeoutExpired:  # SIGTERM, so that local_check.py stops the server and the workers
        p.terminate()
        p.communicate()
        raise
    (verdict,) = out.glob("*.json")
    (events,) = out.glob("*.events.tsv")
    return p.returncode, json.loads(verdict.read_text()), output + events.read_text()


def kill_after(proc: subprocess.Popen, seconds: float) -> None:
    """A hang fails the test instead of stopping the suite."""
    timer = threading.Timer(seconds, proc.kill)
    timer.daemon = True
    timer.start()


def most_in_flight(text: str) -> int:
    """The most runs that one worker had at once (START to END or CANCEL), from the harness's events."""
    open_runs, most = {}, 0
    for kind, _, wid, _ in (line.split("\t") for line in text.splitlines() if line.count("\t") == 3):
        if kind == "START":
            open_runs[wid] = open_runs.get(wid, 0) + 1
            most = max(most, open_runs[wid])
        elif kind in ("END", "CANCEL"):
            open_runs[wid] = max(0, open_runs.get(wid, 0) - 1)
    return most


@needs_harness
def test_kill_term_pause_and_restart_lose_nothing(tmp_path):
    code, verdict, text = run(ROOT, tmp_path, "--fault", "mix", "--mix", "kill,term,pause,broker-restart",
                              "--faults", "6", "--seed", "10", "--drain", "20")
    result = verdict["result"]
    assert code == 0 and not (result["lost"] or result["concurrent"] or result["dup_unexplained"]), text
    # Seed 10 draws each kind of fault at least once.
    assert all(f"\n{kind}\t" in text for kind in ("KILL", "TERM", "PAUSE", "BROKER_DOWN")), text
    assert verdict["faults_injected"] == 6 and verdict["jobs_enqueued"] == 60, text
    # Each restart starts a new server on the same directory, which recovers the jobs of the one before.
    starts = re.findall(r"serving on \S+, last LSN (\d+)", text)
    assert len(starts) == 1 + text.count("\nBROKER_DOWN\t") and all(int(n) > 0 for n in starts[1:]), text
    assert 1 < most_in_flight(text) <= 4, text  # CHAOS_CONCURRENCY


@needs_harness
def test_a_run_without_faults_completes_each_job_once(tmp_path):
    """No fault excuses a duplicate here: an ack that does not end the lease makes every job run twice."""
    code, verdict, text = run(ROOT, tmp_path, "--fault", "none", "--faults", "1", "--drain", "3")
    result = verdict["result"]
    assert code == 0 and result["completed_once"] == verdict["jobs_enqueued"] == 60, text
    assert not (result["dup_complete"] or result["dup_unexplained"]), text


@needs_harness
def test_term_cancels_the_jobs_in_flight_and_nacks_them(tmp_path):
    """Jobs of 1 s, no grace time: each TERM finds jobs running. Their CANCEL comes first, then the nack makes them
    ready again after the 1 s backoff, well before their 5 s lease would end."""
    code, verdict, text = run(ROOT, tmp_path, "--fault", "term", "--grace-s", "0", "--stuck-ms", "5000",
                              "--work-ms", "1000", "--faults", "2", "--drain", "15", "--seed", "1")
    result = verdict["result"]
    assert code == 0 and not (result["lost"] or result["concurrent"] or result["dup_unexplained"]), text
    assert text.count("\nCANCEL\t") > 0 and 0 < max(result["recovery_ms"]) < 5000, text


@needs_harness
def test_a_partition_is_not_emulated_and_is_not_counted(tmp_path):
    code, verdict, text = run(ROOT, tmp_path, "--fault", "partition", "--faults", "1", "--fault-window", "1",
                              "--drain", "2")
    assert verdict["faults_injected"] == 0 and text.count("\nFAULT_ERROR\t") == 1, text


@needs_harness
def test_sigterm_stops_the_server_and_the_workers(tmp_path):
    """A test that times out terminates local_check.py; what it started must not outlive it."""
    p = subprocess.Popen([sys.executable, ROOT / "chaos" / "local_check.py", HARNESS, *SHORT, "--fault", "none",
                          "--out", tmp_path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    kill_after(p, 60)
    while not (match := re.search(r"serving on \S+:(\d+),", p.stdout.readline())):
        assert p.poll() is None
    pidfile = pathlib.Path(HARNESS) / ".chaos-workers.pids"
    while len(pids := [int(n) for n in pidfile.read_text().split()]) < 3:
        assert p.poll() is None
        time.sleep(0.1)
    p.terminate()
    assert p.wait(30) == 1
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", int(match.group(1))), 1).close()
    for pid in pids:
        for _ in range(50):  # gone, or dead and not yet reaped (state Z)
            state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout
            if state.strip()[:1] in ("", "Z"):
                break
            time.sleep(0.1)
        else:
            pytest.fail(f"worker {pid} still runs")


@needs_harness
def test_an_adapter_that_acks_before_the_work_loses_the_jobs_of_a_killed_worker(tmp_path):
    """The verdict must be able to fail: a copy of the adapter acks each job before it prints START. Each kill lands
    just after a START (--phase start), so that job is acked and never ends."""
    copy = tmp_path / "copy"
    for part in ("duraq", "chaos"):
        shutil.copytree(ROOT / part, copy / part, ignore=shutil.ignore_patterns("__pycache__"))
    adapter = copy / "chaos" / "adapter.py"
    old = '                        emit("START", name, wid)\n'
    assert adapter.read_text().count(old) == 1
    adapter.write_text(adapter.read_text().replace(old, "                        client.ack(job_id, attempt)\n" + old))
    code, verdict, text = run(copy, tmp_path / "out", "--fault", "kill", "--phase", "start", "--faults", "2",
                              "--drain", "2")
    assert code == 1 and len(verdict["result"]["lost"]) >= 2, text


def test_a_worker_that_leases_its_own_job_again_acks_only_its_own_run(tmp_path):
    """A lease of 1 s, a job of 2.5 s, one worker with two slots. The lease ends at 1 s, and after the 1 s backoff
    the same worker leases attempt 2. At 2.5 s attempt 1 ends: its END and its ack belong to attempt 1, which is
    STALE, so the job stays until attempt 2 has done its own work."""
    adapter = [sys.executable, str(ROOT / "chaos" / "adapter.py")]
    server = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", tmp_path, "--port", "0"], cwd=ROOT,
                              stdout=subprocess.PIPE, text=True)
    worker = None
    try:
        port = int(re.search(r":(\d+),", server.stdout.readline()).group(1))
        env = dict(os.environ, PYTHONPATH=str(ROOT), CHAOS_URL=f"tcp://127.0.0.1:{port}", CHAOS_STUCK_MS="1000",
                   CHAOS_CONCURRENCY="2", CHAOS_GRACE_MS="0")
        subprocess.run([*adapter, "enqueue", "0", "1", "2500"], env=env, check=True, timeout=30)
        worker = subprocess.Popen([*adapter, "work", "w1"], env=env, stdout=subprocess.PIPE, text=True)
        kill_after(worker, 15)
        lines = [worker.stdout.readline().split() for _ in range(3)]
        time.sleep(0.3)  # the worker acks within 20 ms of an END
        jobs = Client(port=port).stats()[1]["jobs"]
    finally:
        for proc in (worker, server):
            if proc:
                proc.kill()
                proc.wait()
    assert [line[0] for line in lines] == ["START", "START", "END"], lines
    assert int(lines[2][3]) - int(lines[0][3]) >= 2500 and jobs == 1, (lines, jobs)


def fake_run(out: pathlib.Path, fault: str, faults_injected: int = 3, events: str = "", code: str | None = "0",
             dup_unexplained: tuple = ()):
    """A run directory as chaos.yml leaves it, with a verdict that has no bad job unless one is given."""
    run_dir = out / fault / "seed1"
    run_dir.mkdir(parents=True)
    result = dict(completed_once=10, lost=[], concurrent=[], dup_unexplained=dup_unexplained, dup_complete=[],
                  lease_overlap=[], redelivered=[])
    verdict = dict(config=dict(fault=fault, faults=3), faults_injected=faults_injected, jobs_enqueued=10,
                   result=result, worker_exits=[])
    (run_dir / "duraq-run.json").write_text(json.dumps(verdict))
    (run_dir / "duraq-run.events.tsv").write_text(events)
    (run_dir / "stdout.txt").write_text("")
    if code is not None:
        (run_dir / "exit_code").write_text(code + "\n")


@pytest.mark.parametrize("bad", [
    dict(faults_injected=0, events="FAULT_ERROR\t-1\t-\t1\n" * 3),  # the fault was never injected
    dict(events="ENQ_RETRY\t0\t20\t1\n"),  # the producer's enqueue failed: it stalls, and duplicates are excused
    dict(code=None),  # no exit code: the run did not finish
    dict(dup_unexplained=[4]),  # the harness exits 0 on it; only summary.py fails it
    dict(faults_injected=2),  # fewer faults than --faults, with no FAULT_ERROR line
])
def test_summary_fails_a_run_that_did_not_test_what_it_claims(tmp_path, bad):
    fake_run(tmp_path, "kill")
    summary = [sys.executable, ROOT / "chaos" / "summary.py", tmp_path]
    clean = subprocess.run(summary, capture_output=True, text=True)
    assert clean.returncode == 0, clean.stdout + clean.stderr
    fake_run(tmp_path, "partition", **bad)
    r = subprocess.run(summary, capture_output=True, text=True)
    assert r.returncode == 1 and "1 bad runs of 2" in r.stdout and "Traceback" not in r.stderr, r.stdout + r.stderr


def test_summary_fails_when_there_is_no_run(tmp_path):
    """A workflow that ran nothing (the image did not build, say) must not pass."""
    r = subprocess.run([sys.executable, ROOT / "chaos" / "summary.py", tmp_path], capture_output=True, text=True)
    assert r.returncode == 1 and "0 bad runs of 0" in r.stdout, r.stdout + r.stderr


def test_an_enqueue_that_is_run_again_exits_0_on_dup(tmp_path):
    """The harness calls enqueue again after a failure (ENQ_RETRY); the jobs made the first time answer DUP."""
    adapter = [sys.executable, str(ROOT / "chaos" / "adapter.py")]
    server = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", tmp_path, "--port", "0"], cwd=ROOT,
                              stdout=subprocess.PIPE, text=True)
    try:
        port = int(re.search(r":(\d+),", server.stdout.readline()).group(1))
        env = dict(os.environ, PYTHONPATH=str(ROOT), CHAOS_URL=f"tcp://127.0.0.1:{port}")
        first = subprocess.run([*adapter, "enqueue", "0", "2", "10"], env=env, capture_output=True, timeout=30)
        again = subprocess.run([*adapter, "enqueue", "0", "3", "10"], env=env, capture_output=True, timeout=30)
        jobs = Client(port=port).stats()[1]["jobs"]
    finally:
        server.kill()
        server.wait()
    assert first.returncode == 0 and again.returncode == 0 and jobs == 3, (first, again, jobs)
