"""The bug zoo: plant a known bug in a copy of the source and check that its named test fails.

Each entry is (id, bug, file, old_text, new_text, test, reason). old_text must occur exactly once.
A bug counts as caught only if the test fails and its output contains reason.
Run `python tests/zoo.py` from the project root to print the table.
"""

import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
CE = "tests/test_crash_wal.py::test_ce_standard_workload"

ENTRIES = [
    ("Z1", "commit returns without calling sync", "duraq/wal.py",
     "            self.disk.sync(self.segment)\n", "", CE, "I1:"),
    ("Z2", "the batch CRC is not checked on recovery", "duraq/wal.py",
     "    if zlib.crc32(data[off + 8:end]) != crc:\n        return None\n", "", CE, "I2:"),
    ("Z3", "a torn tail is not truncated before new appends", "duraq/recovery.py",
     "                disk.truncate(name, end)\n                disk.sync(name)\n", "                pass\n", CE,
     "invalid batch followed by a valid batch"),
    ("Z4", "recovery truncates at any bad batch (no later-batch check)", "duraq/recovery.py",
     "            if later:\n", "            if False:\n", "tests/test_flip.py::test_flip_every_bit",
     "want ('Corruption'"),
    ("Z5", "no sync_dir after creating the segment", "duraq/recovery.py",
     "        disk.sync_dir()\n", "", CE, "I1:"),
    ("Z6", "a sync error is caught and the sync retried", "duraq/wal.py",
     "            self.disk.sync(self.segment)\n",
     "            try:\n"
     "                self.disk.sync(self.segment)\n"
     "            except OSError:\n"
     "                self.disk.sync(self.segment)\n",
     "tests/test_fault.py::test_fault_every_sync", "failed but the workload went on"),
]
if sys.platform == "darwin":
    # Not catchable in simulation; only the spy test sees it, and only on macOS.
    ENTRIES.append(("Z0", "RealDisk.sync uses plain fsync", "duraq/disk.py",
                    "fcntl.fcntl(fd, fcntl.F_FULLFSYNC)", "os.fsync(fd)",
                    "tests/test_realdisk.py::test_sync_call", "'fsync'"))


def run_entry(entry) -> tuple[bool, str]:
    """Copy the source, plant the bug, run the named test. Returns (caught, pytest output)."""
    _, _, file, old, new, test, reason = entry
    with tempfile.TemporaryDirectory() as tmp:
        for part in ("duraq", "tests"):
            shutil.copytree(ROOT / part, pathlib.Path(tmp) / part,
                            ignore=shutil.ignore_patterns("__pycache__", ".hypothesis"))
        path = pathlib.Path(tmp) / file
        source = path.read_text()
        if source.count(old) != 1:
            raise ValueError(f"{entry[0]}: old_text occurs {source.count(old)} times in {file}")
        path.write_text(source.replace(old, new))
        result = subprocess.run([sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", test],
                                cwd=tmp, capture_output=True, text=True)
    # Exit code 1 means a test failed. 2 or more is a usage or collection error, not a catch.
    # The reason must appear too, so a typo or an unrelated error in the copy is not a catch.
    output = result.stdout + result.stderr
    return result.returncode == 1 and reason in output, output


def main() -> None:
    print("| # | Planted bug | Test | Caught | Case that failed | Seconds |")
    print("|---|---|---|---|---|---|")
    for entry in ENTRIES:
        began = time.perf_counter()
        caught, output = run_entry(entry)
        seconds = time.perf_counter() - began
        case = re.search(r"case (\d+):", output)
        print(f"| {entry[0]} | {entry[1]} | `{entry[5].split('::')[1]}` | {'yes' if caught else 'NO'} "
              f"| {case.group(1) if case else '-'} | {seconds:.1f} |")


if __name__ == "__main__":
    main()
