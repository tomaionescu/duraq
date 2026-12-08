"""ZOO: each planted bug must make its named test fail (DESIGN.md 9.5)."""

import pytest

from zoo import ENTRIES, run_entry


@pytest.mark.parametrize("entry", ENTRIES, ids=[entry[0] for entry in ENTRIES])
def test_planted_bug_is_caught(entry):
    caught, output = run_entry(entry)
    assert caught, output[-3000:]


@pytest.mark.parametrize("test", sorted({entry[5] for entry in ENTRIES}))
def test_named_test_passes_on_a_clean_copy(test):
    """Without this, a test that fails for an unrelated reason in the copy would count as a catch."""
    caught, output = run_entry(("clean", "no change", "duraq/wal.py", "import zlib\n", "import zlib\n", test, ""))
    assert not caught and " passed" in output, output[-3000:]
