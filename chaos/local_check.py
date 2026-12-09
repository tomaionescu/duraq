"""Run the pinned queue-chaos harness against a local duraq server, without Docker (DESIGN.md 11.5).

    python chaos/local_check.py HARNESS_DIR [chaos.py options, without --backend and --adapter]

HARNESS_DIR is queue-chaos at the pinned commit with chaos/queue-chaos.patch applied. This runs the harness's own
main(): it enqueues, starts the workers, injects kill, term and pause with signals, and judges the events with its
own analyze(). Only its Docker calls are replaced. The broker is `python -m duraq serve` on a new directory, and
`docker restart` becomes SIGKILL and a restart of that process on the same directory and port, as the image's
STOPSIGNAL does. partition needs Toxiproxy and is not emulated: it is logged as FAULT_ERROR. The adapter runs with
this interpreter and with this checkout on PYTHONPATH. The exit code is the harness's: 0 clean, 1 lost or
concurrent, 2 an invalid run, 1 after SIGTERM. dup_unexplained is only in the JSON file the harness writes to --out.
Each server's first line goes to stderr, so a restart shows the LSN it recovered.
"""

import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main(harness: str, options: list[str]) -> int:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))  # so that the finally blocks stop the workers and servers
    sys.path.insert(0, os.path.abspath(harness))
    import chaos
    if "duraq" not in chaos.BACKENDS:
        sys.exit("apply chaos/queue-chaos.patch to the harness first")
    tmp = tempfile.mkdtemp(prefix="duraq-chaos-")
    data, adapter = os.path.join(tmp, "data"), os.path.join(tmp, "adapter")
    os.mkdir(data)
    with open(adapter, "w") as f:  # the harness runs the adapter as an executable
        f.write(f'#!/bin/sh\nexec "{sys.executable}" "{ROOT}/chaos/adapter.py" "$@"\n')
    os.chmod(adapter, 0o755)
    os.environ["PYTHONPATH"] = ROOT
    server: list[subprocess.Popen] = []
    port = [0]

    def start() -> None:
        proc = subprocess.Popen([sys.executable, "-m", "duraq", "serve", "--dir", data, "--port", str(port[0]),
                                 "--max-attempts", "1000"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
        server.append(proc)
        line = proc.stdout.readline()  # "duraq: serving on HOST:PORT, last LSN N", after recovery
        print(line, end="", file=sys.stderr)
        port[0] = int(re.search(r":(\d+),", line).group(1))

    def start_backend(name, proxied=False):
        start()
        url = f"tcp://127.0.0.1:{port[0]}"
        return "local", url, url  # container, producer URL, worker URL

    def sh(*cmd, check=True):
        if cmd[:2] == ("docker", "restart"):
            server[-1].kill()
            server[-1].wait()
            start()
        return subprocess.CompletedProcess(cmd, 0, "", "")

    def toxi(*args):
        raise RuntimeError("partition needs Toxiproxy; it is not emulated here")

    chaos.start_backend, chaos.sh, chaos.toxi = start_backend, sh, toxi
    sys.argv = ["chaos.py", "--backend", "duraq", "--adapter", adapter, *options]
    try:
        return chaos.main()
    finally:
        for proc in server:
            proc.kill()
            proc.wait()
        shutil.rmtree(tmp)


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] in ("-h", "--help"):
        sys.exit("usage: " + __doc__.split("\n\n")[1].strip())  # the usage line; exit status 1
    sys.exit(main(sys.argv[1], sys.argv[2:]))
