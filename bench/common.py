"""Shared by the benchmarks: machine facts, percentiles, result files."""

import datetime
import gzip
import json
import math
import os
import pathlib
import platform
import subprocess

RESULTS = pathlib.Path(os.environ.get("DURAQ_BENCH_RESULTS") or pathlib.Path(__file__).resolve().parent / "results")
LABELS = {"full": "full", "fsync": "fsync (not power-safe on macOS)", "none": "none (page cache only)"}


def _command(*args: str) -> str | None:
    try:
        return subprocess.run(args, capture_output=True, text=True, check=True).stdout.strip() or None
    except (OSError, subprocess.CalledProcessError):
        return None


def machine() -> dict:
    power = _command("pmset", "-g", "batt")
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "model": _command("sysctl", "-n", "hw.model"),
        "python": platform.python_version(),
        "commit": _command("git", "rev-parse", "HEAD"),
        "date": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "power": power.splitlines()[0] if power else None,
        "load": os.getloadavg(),  # 1, 5 and 15 minute load average when the run started
    }


def pct(samples: list[int], q: float) -> int:
    """Nearest-rank percentile."""
    s = sorted(samples)
    return s[max(0, math.ceil(q * len(s)) - 1)]


def save(name: str, result: dict) -> pathlib.Path:
    RESULTS.mkdir(exist_ok=True)
    text = json.dumps(result)
    big = len(text) > 1_000_000  # the server benchmarks keep every sample: 1 to 14 MB as text
    path = RESULTS / f"{name}-{result['meta']['date'][:19].replace(':', '')}.json{'.gz' if big else ''}"
    with (gzip.open if big else open)(path, "xt") as f:  # x: date and time in the name, never overwrite
        f.write(text)
    return path


def load(path: str) -> dict:
    with (gzip.open if str(path).endswith(".gz") else open)(path, "rt") as f:
        return json.load(f)
