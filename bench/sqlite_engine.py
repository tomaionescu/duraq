"""B10: a plain alternative. A sqlite3 queue table behind the same server loop, protocol and clients as B3.

SqliteEngine has the engine methods that B3's clients call (enqueue with a key, lease, ack), plus tick and stats.
nack and the dead-letter operations are not built. Like duraq it decides and writes at once and replies only after
the commit: one transaction per server loop iteration, committed with PRAGMA fullfsync=ON and synchronous=FULL.
A key is kept only while its job is live; there is no window of completed keys.
"""

import sqlite3
import types


class _Gates:
    """What the server loop reads from a Wal: LSNs for the reply gates, and the size of the open batch."""

    def __init__(self) -> None:
        self.last_lsn = self.durable_lsn = 0
        self.pending: list[None] = []
        self.pending_bytes = 0


class SqliteEngine:
    def __init__(self, path: str, journal: str) -> None:
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.execute("PRAGMA fullfsync=ON")
        self.db.execute("PRAGMA checkpoint_fullfsync=ON")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(f"PRAGMA journal_mode={journal}")
        self.db.execute("CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY, key BLOB UNIQUE, payload BLOB,"
                        " state INTEGER, attempts INTEGER, time_ms INTEGER)")
        self.db.execute("CREATE INDEX IF NOT EXISTS by_time ON jobs (state, time_ms)")
        self.wal = _Gates()
        self.state = types.SimpleNamespace(paired=False)  # the server reads it; sqlite has no follower
        self.db.execute("BEGIN")

    def _wrote(self, size: int) -> None:
        self.wal.last_lsn += 1
        self.wal.pending.append(None)
        self.wal.pending_bytes += size

    def _reply(self, status: str, value: object = None):
        return (status, value), self.wal.last_lsn

    def enqueue(self, payload: bytes, key: bytes, now: int):
        if key:
            row = self.db.execute("SELECT id FROM jobs WHERE key = ?", (key,)).fetchone()
            if row:
                return self._reply("DUP", row[0])
        cur = self.db.execute("INSERT INTO jobs (key, payload, state, attempts, time_ms) VALUES (?, ?, 0, 0, ?)",
                              (key or None, payload, now))
        self._wrote(len(payload) + len(key))
        return self._reply("OK", cur.lastrowid)

    def lease(self, n: int, lease_ms: int, now: int):
        rows = self.db.execute("SELECT id, attempts, payload FROM jobs WHERE state = 0 AND time_ms <= ? "
                               "ORDER BY time_ms LIMIT ?", (now, n)).fetchall()
        taken = []
        for job_id, attempts, payload in rows:
            self.db.execute("UPDATE jobs SET state = 1, attempts = ?, time_ms = ? WHERE id = ?",
                            (attempts + 1, now + lease_ms, job_id))
            self._wrote(20)
            taken.append((job_id, attempts + 1, now + lease_ms, payload))
        return self._reply("OK", taken)

    def ack(self, job_id: int, attempt: int):
        row = self.db.execute("SELECT state, attempts FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            return self._reply("GONE")
        if row != (1, attempt):
            return self._reply("STALE")
        self.db.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
        self._wrote(8)
        return self._reply("OK")

    def stats(self):
        jobs, leased = self.db.execute("SELECT COUNT(*), COALESCE(SUM(state = 1), 0) FROM jobs").fetchone()
        return self._reply("OK", {"jobs": jobs, "leased": leased})

    def tick(self, now: int) -> int | None:
        expired = self.db.execute("UPDATE jobs SET state = 0, time_ms = ? WHERE state = 1 AND time_ms <= ?",
                                  (now, now)).rowcount
        if expired:
            self._wrote(20 * expired)
        return self.db.execute("SELECT MIN(time_ms) FROM jobs WHERE state = 1").fetchone()[0]

    def commit(self) -> int:
        if self.wal.pending:
            self.db.execute("COMMIT")
            self.db.execute("BEGIN")
            self.wal.durable_lsn = self.wal.last_lsn
            self.wal.pending, self.wal.pending_bytes = [], 0
        return self.wal.durable_lsn
