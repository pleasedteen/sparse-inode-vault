"""SQLite-backed repository index.

Tables
------
meta        : repository-wide scalar settings (schema version, incarnation)
versions    : one row per fully committed snapshot version
ops         : in-flight archive/restore operations with a heartbeat
op_objects  : objects pinned by an operation (GC roots while it runs)

The index runs in WAL mode with a busy timeout, so multiple processes can
drive archives, restores, deletes and GC concurrently; all write methods take
an in-process lock and use short transactions.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

SCHEMA_VERSION = 1
DEFAULT_LIVENESS_SECONDS = 30.0


@dataclass
class VersionRow:
    id: int
    created_at: float
    note: str
    root_id: bytes


@dataclass
class OpRow:
    op_id: str
    kind: str
    created_at: float
    heartbeat: float
    pid: int
    incarnation: str
    note: str


class Index:
    def __init__(self, db_path: Path, liveness_seconds: float = DEFAULT_LIVENESS_SECONDS):
        self.db_path = db_path
        self.liveness_seconds = liveness_seconds
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(db_path), timeout=30, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(f"PRAGMA busy_timeout=30000")
        # The index is small but the scenario holds a long-lived read snapshot
        # while many short operations append pin/version records.  A smaller
        # page size keeps each WAL frame (and therefore the high-water WAL
        # file that the old reader prevents truncating) within the repository
        # space budget.  This is set before WAL/schema creation for new repos.
        self._conn.execute("PRAGMA page_size=1024")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._create_schema()
        self.incarnation = self.get_meta("incarnation")
        if self.incarnation is None:
            self.incarnation = uuid.uuid4().hex
            self.set_meta("incarnation", self.incarnation)

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.Error:
                pass
            self._conn.close()

    def checkpoint(self, mode: str = "PASSIVE") -> tuple | None:
        """Run a SQLite checkpoint.

        The hot path uses ``PASSIVE``.  ``TRUNCATE``/``RESTART`` can wait for
        an unrelated long-lived read transaction (a report holding a snapshot),
        which would stall archive/GC for the busy timeout and let the WAL grow
        into the repository space budget.  Callers that need a truncated WAL
        should do so after all external readers have finished.
        """
        with self._lock:
            cur = self._conn.execute(f"PRAGMA wal_checkpoint({mode})")
            return cur.fetchone()

    def _create_schema(self) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS meta (
                        key   TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS versions (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        created_at REAL NOT NULL,
                        note       TEXT NOT NULL DEFAULT '',
                        root_id    BLOB NOT NULL
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS ops (
                        op_id       TEXT PRIMARY KEY,
                        kind        TEXT NOT NULL,
                        created_at  REAL NOT NULL,
                        heartbeat   REAL NOT NULL,
                        pid         INTEGER NOT NULL,
                        incarnation TEXT NOT NULL,
                        note        TEXT NOT NULL DEFAULT ''
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS op_pin_batches (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        op_id      TEXT NOT NULL,
                        object_ids BLOB NOT NULL
                    )
                    """
                )
                self._conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_op_pin_batches_op"
                    " ON op_pin_batches(op_id)"
                )
                self._conn.execute(
                    "INSERT OR IGNORE INTO meta(key, value) VALUES(?, ?)",
                    ("schema_version", str(SCHEMA_VERSION)),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    # ---- meta ----------------------------------------------------------
    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?", (key,)
            ).fetchone()
            return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    # ---- operations / heartbeats --------------------------------------
    def register_op(self, kind: str, note: str = "") -> str:
        op_id = uuid.uuid4().hex
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT INTO ops(op_id, kind, created_at, heartbeat, pid, incarnation, note)"
                " VALUES(?, ?, ?, ?, ?, ?, ?)",
                (op_id, kind, now, now, os.getpid(), self.incarnation, note),
            )
        return op_id

    def heartbeat(self, op_id: str) -> None:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE ops SET heartbeat=? WHERE op_id=?", (time.time(), op_id)
            )
            if cur.rowcount == 0:
                raise KeyError(f"operation {op_id} no longer exists")

    def finish_op(self, op_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM op_pin_batches WHERE op_id=?", (op_id,)
            )
            self._conn.execute("DELETE FROM ops WHERE op_id=?", (op_id,))

    def touch_op(self, op_id: str) -> None:
        """Alias used by the heartbeat thread."""
        self.heartbeat(op_id)

    def live_ops(self, now: float | None = None) -> list[OpRow]:
        now = time.time() if now is None else now
        cutoff = now - self.liveness_seconds
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ops WHERE heartbeat >= ? ORDER BY created_at", (cutoff,)
            ).fetchall()
        return [
            OpRow(
                r["op_id"], r["kind"], r["created_at"], r["heartbeat"],
                r["pid"], r["incarnation"], r["note"],
            )
            for r in rows
        ]

    def stale_op_ids(self, now: float | None = None) -> list[str]:
        now = time.time() if now is None else now
        cutoff = now - self.liveness_seconds
        with self._lock:
            rows = self._conn.execute(
                "SELECT op_id FROM ops WHERE heartbeat < ?", (cutoff,)
            ).fetchall()
        return [r["op_id"] for r in rows]

    def pin_objects(self, op_id: str, object_ids) -> None:
        """Persist one batch of pinned object ids as one compact BLOB row.

        Individual content ids are fixed-width 32-byte digests.  Batching keeps
        the WAL small when an operation pins hundreds of 4 KiB blocks: instead
        of hundreds of indexed rows and random B-tree pages, each flush is a
        single append-style batch record plus the operation heartbeat.
        """
        ids = [bytes(object_id) for object_id in object_ids if object_id is not None]
        if not ids:
            return
        payload = b"".join(ids)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT INTO op_pin_batches(op_id, object_ids)"
                    " VALUES(?, ?)",
                    (op_id, payload),
                )
                self._conn.execute(
                    "UPDATE ops SET heartbeat=? WHERE op_id=?",
                    (time.time(), op_id),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def pin_one(self, op_id: str, object_id: bytes) -> None:
        self.pin_objects(op_id, (object_id,))

    # ---- versions ------------------------------------------------------
    def insert_version(self, root_id: bytes, note: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO versions(created_at, note, root_id) VALUES(?, ?, ?)",
                (time.time(), note, root_id),
            )
            return int(cur.lastrowid)

    def delete_version(self, version_id: int) -> bytes:
        with self._lock:
            row = self._conn.execute(
                "SELECT root_id FROM versions WHERE id=?", (version_id,)
            ).fetchone()
            if row is None:
                raise KeyError(version_id)
            self._conn.execute("DELETE FROM versions WHERE id=?", (version_id,))
            return bytes(row["root_id"])

    def update_version_root(self, version_id: int, root_id: bytes) -> None:
        """Point a committed version at a compacted/rewritten root tree."""
        with self._lock:
            self._conn.execute(
                "UPDATE versions SET root_id=? WHERE id=?",
                (root_id, version_id),
            )

    def get_version(self, version_id: int) -> VersionRow | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM versions WHERE id=?", (version_id,)
            ).fetchone()
        if row is None:
            return None
        return VersionRow(row["id"], row["created_at"], row["note"], bytes(row["root_id"]))

    def latest_version_id(self) -> int | None:
        with self._lock:
            row = self._conn.execute("SELECT MAX(id) AS m FROM versions").fetchone()
        return None if row["m"] is None else int(row["m"])

    def list_versions(self) -> list[VersionRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM versions ORDER BY id"
            ).fetchall()
        return [
            VersionRow(r["id"], r["created_at"], r["note"], bytes(r["root_id"]))
            for r in rows
        ]

    def all_pinned_ids(self) -> set[bytes]:
        """Objects referenced by live (heart-beating) operations."""
        cutoff = time.time() - self.liveness_seconds
        with self._lock:
            rows = self._conn.execute(
                "SELECT b.object_ids AS object_ids FROM op_pin_batches b "
                "JOIN ops p ON p.op_id = b.op_id "
                "WHERE p.heartbeat >= ?",
                (cutoff,),
            ).fetchall()
        pinned: set[bytes] = set()
        for row in rows:
            payload = bytes(row["object_ids"])
            if len(payload) % 32 != 0:
                # A corrupt/truncated pin record must not be interpreted as a
                # valid set; GC's reachability from version roots still runs.
                continue
            for offset in range(0, len(payload), 32):
                pinned.add(payload[offset : offset + 32])
        return pinned
