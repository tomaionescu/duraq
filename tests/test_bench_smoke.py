"""Every benchmark script and every server_bench case runs at its smallest size and writes its result file, so that a
change to the server cannot break a benchmark unseen (B10 broke so in M6: the server read engine.state, which
bench/sqlite_engine.py lacked). The numbers are not looked at. The scripts run at once, in separate processes, and
write to a temporary directory, not to bench/results."""

import contextlib
import os
import pathlib
import signal
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SERVER = ["--runs", "1", "--seconds", "0.1", "--clients", "2", "--shares", "0.5"]
RUNS = {  # result file prefix: arguments
    "b0": ["sync_bench.py", "--runs", "1", "--samples", "20"],
    "b1": ["wal_bench.py", "--runs", "1", "--commits", "5"],
    "b2": ["engine_bench.py", "--runs", "1", "--jobs", "1000"],
    "b4": ["recovery_bench.py", "--runs", "1", "--jobs", "1000"],
    "b5": ["snapshot_bench.py", "--runs", "1"],
    "b6": ["memory_bench.py", "--runs", "1", "--jobs", "1000"],
    "b8": ["sim_bench.py", "--runs", "1", "--seeds", "5"],
    "b3": ["server_bench.py", "b3", *SERVER],
    "b7": ["server_bench.py", "b7", *SERVER, "--preload", "1000"],
    "b10": ["server_bench.py", "b10", *SERVER],
    "b12": ["server_bench.py", "b12", *SERVER],
}


def test_every_benchmark_runs_at_its_smallest_size(tmp_path):
    env = os.environ | {"DURAQ_BENCH_RESULTS": str(tmp_path / "results"), "TMPDIR": str(tmp_path)}
    procs = {name: subprocess.Popen([sys.executable, ROOT / "bench" / args[0], *args[1:]], cwd=ROOT, env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
             for name, args in RUNS.items()}
    try:
        outputs = {name: proc.communicate(timeout=120)[0] for name, proc in procs.items()}
    finally:
        for proc in procs.values():  # the whole group: a server child or a follower must not outlive a failed run
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
    failed = {name: outputs[name][-2000:] for name, proc in procs.items() if proc.returncode}
    assert not failed, failed
    written = sorted(path.name.split("-")[0] for path in (tmp_path / "results").iterdir())
    assert written == sorted(RUNS)
