"""The line budget of DESIGN.md 1.2: about 1,700 lines of source and about 800 lines of test harness, under 2,500
together. Lines are physical lines, as `wc -l` counts them. The harness is the files of DESIGN.md 4.2 plus the
KILL driver; test_*.py files are not counted, nor chaos/ (the queue-chaos adapter, its local check and the summary
of its runs, DESIGN.md 11.5), which is glue to an outside checker. Exits with 1 if the two together are 2,500 or more.

    python tools/line_budget.py
"""

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SOURCE = sorted((ROOT / "duraq").glob("*.py"))
HARNESS = [ROOT / "tests" / name for name in ("simdisk.py", "crashenum.py", "zoo.py", "sim.py", "checker.py", "kill.py")]


def lines(paths: list[pathlib.Path]) -> int:
    total = 0
    for path in paths:
        n = len(path.read_text().splitlines())
        print(f"{n:6}  {path.relative_to(ROOT).as_posix()}")
        total += n
    return total


def main() -> int:
    source, harness = lines(SOURCE), lines(HARNESS)
    print(f"source {source} (budget about 1,700), harness {harness} (budget about 800), "
          f"together {source + harness} (limit: under 2,500)")
    return 0 if source + harness < 2500 else 1


if __name__ == "__main__":
    sys.exit(main())
