"""python -m duraq inspect --dir DIR: files with LSN ranges, verification, the canonical-state hash. Changes nothing."""

import hashlib
import os
import pathlib
import subprocess
import sys

from duraq.__main__ import main
from duraq.disk import RealDisk
from duraq.engine import Config, open_engine

ROOT = pathlib.Path(__file__).resolve().parent.parent


def make_dir(path):
    """A snapshot, a sealed segment of two batches and an empty active segment. Returns the canonical state hash."""
    disk = RealDisk(str(path), sync="none")
    e = open_engine(disk, Config(segment_bytes=100))
    for i in range(7):
        e.enqueue(b"payload %d" % i, b"key%d" % i, 1000)
        e.commit()
    e.lease(2, 100, 1000)
    e.ack(1, 1)
    e.commit()
    disk.close()
    return hashlib.sha256(e.state.encode(e.wal.last_lsn)).hexdigest()


def files(path):
    return {name: (path / name).read_bytes() for name in sorted(os.listdir(path))}


def test_inspect_lists_verifies_and_hashes(tmp_path, capsys):
    digest = make_dir(tmp_path)
    before = files(tmp_path)
    assert main(["inspect", "--dir", str(tmp_path)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert files(tmp_path) == before
    assert out[:-2] == [
        "seg-00000000000000000007.log  162 bytes  segment, LSN 7..10",
        "seg-00000000000000000011.log  24 bytes  segment at LSN 11, no records",
        "snap-00000000000000000006.snap  282 bytes  snapshot up to LSN 6: 6 jobs, 0 done keys",
    ]
    assert out[-2:] == ["verify: ok, last LSN 10, epoch 0, paired 0, 6 jobs (5 ready, 1 leased, 0 dead), 7 keys",
                        f"state sha256 {digest}"]


def test_inspect_reports_a_torn_tail_and_does_not_truncate_it(tmp_path, capsys):
    digest = make_dir(tmp_path)
    with open(tmp_path / "seg-00000000000000000011.log", "ab") as f:
        f.write(b"torn")
    before = files(tmp_path)
    assert main(["inspect", "--dir", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "segment at LSN 11, no records; invalid from byte 24\n" in out and f"state sha256 {digest}" in out
    assert files(tmp_path) == before


def test_inspect_reports_corruption(tmp_path, capsys):
    make_dir(tmp_path)
    path = tmp_path / "seg-00000000000000000007.log"
    data = bytearray(path.read_bytes())
    data[30] ^= 1
    path.write_bytes(data)
    (tmp_path / "snap-00000000000000000009.tmp").write_bytes(b"half")
    assert main(["inspect", "--dir", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "segment at LSN 7, no records; invalid from byte 24, with a valid batch after it" in out
    assert "snapshot in progress; recovery removes it" in out
    assert out.endswith("verify: recovery refuses to start: seg-00000000000000000007.log at byte 24: "
                        "invalid batch followed by a valid batch, or in a sealed segment\n")
    assert (tmp_path / "snap-00000000000000000009.tmp").exists()


def test_inspect_reports_a_damaged_snapshot_and_header(tmp_path, capsys):
    make_dir(tmp_path)
    for name, off in (("snap-00000000000000000006.snap", 60), ("seg-00000000000000000011.log", 0)):
        data = bytearray((tmp_path / name).read_bytes())
        data[off] ^= 1
        (tmp_path / name).write_bytes(data)
    assert main(["inspect", "--dir", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "snapshot, damaged: snap-00000000000000000006.snap at byte 48: bad snapshot body" in out
    assert "seg-00000000000000000011.log  24 bytes  segment, bad header" in out


def test_inspect_lists_other_files_as_not_duraq(tmp_path, capsys):
    digest = make_dir(tmp_path)
    (tmp_path / "seg-00000000000000000007.log~").write_bytes(b"editor backup")
    assert main(["inspect", "--dir", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "seg-00000000000000000007.log~  13 bytes  not a duraq file" in out and f"state sha256 {digest}" in out


def test_inspect_names_the_lock_file_of_serve(tmp_path, capsys):
    make_dir(tmp_path)
    (tmp_path / "LOCK").touch()  # serve and promote create it
    assert main(["inspect", "--dir", str(tmp_path)]) == 0
    assert "LOCK  0 bytes  lock file of serve and promote" in capsys.readouterr().out


def test_python_m_duraq(tmp_path):
    digest = make_dir(tmp_path)
    result = subprocess.run([sys.executable, "-m", "duraq", "inspect", "--dir", str(tmp_path)], cwd=ROOT,
                            capture_output=True, text=True)
    assert result.returncode == 0 and result.stdout.endswith(f"state sha256 {digest}\n"), result.stderr


def test_inspect_skips_subdirectories_and_reports_a_missing_dir(tmp_path, capsys):
    (tmp_path / "empty").mkdir()
    (tmp_path / "empty" / "lost+found").mkdir()
    assert main(["inspect", "--dir", str(tmp_path / "empty")]) == 0
    assert "lost+found" not in capsys.readouterr().out
    assert main(["inspect", "--dir", str(tmp_path / "missing")]) == 2
    assert capsys.readouterr().err == f"duraq: {tmp_path / 'missing'} does not exist or is not a directory\n"
