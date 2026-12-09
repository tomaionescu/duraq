"""The line budget of DESIGN.md 1.2: source and test harness together under 3,450 lines (2,500 before replication).
Lines are physical lines, as `wc -l` counts them. The harness is the files of DESIGN.md 4.2 plus the KILL drivers and
SIM2; test_*.py files are not counted, nor chaos/ (glue to the outside queue-chaos checker, DESIGN.md 11.5).
Exits with 1 if the two together are 3,450 or more.

    python tools/line_budget.py
"""

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SOURCE = sorted((ROOT / "duraq").glob("*.py"))
HARNESS = [ROOT / "tests" / name for name in ("simdisk.py", "crashenum.py", "zoo.py", "sim.py", "checker.py", "kill.py",
                                                 "sim2.py", "kill2.py")]
LIMIT = 3450


def lines(paths: list[pathlib.Path]) -> int:
    total = 0
    for path in paths:
        n = len(path.read_text().splitlines())
        print(f"{n:6}  {path.relative_to(ROOT).as_posix()}")
        total += n
    return total


def main() -> int:
    source, harness = lines(SOURCE), lines(HARNESS)
    print(f"source {source}, harness {harness}, together {source + harness} (limit: under {LIMIT:,})")
    return 0 if source + harness < LIMIT else 1


if __name__ == "__main__":
    sys.exit(main())
