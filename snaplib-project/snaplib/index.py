"""SQLite-backed repository index.

Tables
------
meta        : repository-wide scalar settings (schema version, incarnation)
versions    : one row per fully committed snapshot version
ops         : in-flight archive/restore operations with a heartbeat
op_objects  : objects pinned by an operation (GC roots while it runs)
inspections           : payload inspections (run id, status)
inspection_versions   : versions locked by an inspection at start time
inspection_refs       : (version, object, repo-relative path) edges, one row
                        per name (hard links therefore get one row each)
inspection_objects    : persisted per-object check results (resume skips these)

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
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            self._conn.close()

    def checkpoint(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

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
                    CREATE TABLE IF NOT EXISTS op_objects (
                        op_id     TEXT NOT NULL,
                        object_id BLOB NOT NULL,
                        PRIMARY KEY (op_id, object_id)
                    )
                    """
                )
                self._conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_op_objects_obj"
                    " ON op_objects(object_id)"
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inspections (
                        run_id     TEXT PRIMARY KEY,
                        status     TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        updated_at REAL NOT NULL,
                        note       TEXT NOT NULL DEFAULT ''
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inspection_versions (
                        run_id     TEXT NOT NULL,
                        version_id INTEGER NOT NULL,
                        root_id    BLOB NOT NULL,
                        note       TEXT NOT NULL DEFAULT '',
                        PRIMARY KEY (run_id, version_id)
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inspection_refs (
                        run_id     TEXT NOT NULL,
                        version_id INTEGER NOT NULL,
                        object_id  BLOB NOT NULL,
                        rel_path   TEXT NOT NULL,
                        PRIMARY KEY (run_id, version_id, object_id, rel_path)
                    )
                    """
                )
                self._conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_inspection_refs_obj"
                    " ON inspection_refs(object_id)"
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inspection_objects (
                        run_id     TEXT NOT NULL,
                        object_id  BLOB NOT NULL,
                        status     TEXT NOT NULL,
                        checked_at REAL NOT NULL,
                        PRIMARY KEY (run_id, object_id)
                    )
                    """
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
            self._conn.execute("DELETE FROM op_objects WHERE op_id=?", (op_id,))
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
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.executemany(
                    "INSERT OR IGNORE INTO op_objects(op_id, object_id) VALUES(?, ?)",
                    ((op_id, oid) for oid in object_ids),
                )
                self._conn.execute(
                    "UPDATE ops SET heartbeat=? WHERE op_id=?", (time.time(), op_id)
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
                "SELECT DISTINCT o.object_id FROM op_objects o "
                "JOIN ops p ON p.op_id = o.op_id WHERE p.heartbeat >= ?",
                (cutoff,),
            ).fetchall()
        return {bytes(r["object_id"]) for r in rows}

    # ---- payload inspections ------------------------------------------
    def create_inspection(self, run_id: str, note: str = "") -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT INTO inspections(run_id, status, created_at,"
                " updated_at, note) VALUES(?, 'running', ?, ?, ?)",
                (run_id, now, now, note),
            )

    def get_inspection(self, run_id: str) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM inspections WHERE run_id=?", (run_id,)
            ).fetchone()

    def set_inspection_status(self, run_id: str, status: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE inspections SET status=?, updated_at=? WHERE run_id=?",
                (status, time.time(), run_id),
            )

    def add_inspection_versions(self, rows) -> None:
        """rows: iterable of (run_id, version_id, root_id bytes, note)."""
        with self._lock:
            self._conn.executemany(
                "INSERT INTO inspection_versions(run_id, version_id, root_id,"
                " note) VALUES(?, ?, ?, ?)",
                rows,
            )

    def list_inspection_versions(self, run_id: str) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM inspection_versions WHERE run_id=? ORDER BY version_id",
                (run_id,),
            ).fetchall()

    def add_inspection_refs(self, rows) -> None:
        """rows: iterable of (run_id, version_id, object_id bytes, rel_path)."""
        with self._lock:
            self._conn.executemany(
                "INSERT OR IGNORE INTO inspection_refs(run_id, version_id,"
                " object_id, rel_path) VALUES(?, ?, ?, ?)",
                rows,
            )

    def all_inspection_ref_ids(self, run_id: str) -> set[bytes]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT object_id FROM inspection_refs WHERE run_id=?",
                (run_id,),
            ).fetchall()
        return {bytes(r["object_id"]) for r in rows}

    def add_inspection_results(self, run_id: str, rows) -> None:
        """rows: iterable of (object_id bytes, status)."""
        now = time.time()
        with self._lock:
            self._conn.executemany(
                "INSERT OR IGNORE INTO inspection_objects(run_id, object_id,"
                " status, checked_at) VALUES(?, ?, ?, ?)",
                ((run_id, oid, status, now) for oid, status in rows),
            )

    def checked_inspection_ids(self, run_id: str) -> set[bytes]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT object_id FROM inspection_objects WHERE run_id=?",
                (run_id,),
            ).fetchall()
        return {bytes(r["object_id"]) for r in rows}

    def bad_inspection_ids(self, run_id: str) -> set[bytes]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT object_id FROM inspection_objects"
                " WHERE run_id=? AND status != 'ok'",
                (run_id,),
            ).fetchall()
        return {bytes(r["object_id"]) for r in rows}

    def inspection_findings(self, run_id: str) -> list[sqlite3.Row]:
        """One row per (bad object, locked version, repo-relative path)."""
        with self._lock:
            return self._conn.execute(
                "SELECT r.version_id, r.rel_path, r.object_id, o.status"
                " FROM inspection_refs r"
                " JOIN inspection_objects o"
                "   ON o.run_id = r.run_id AND o.object_id = r.object_id"
                " WHERE r.run_id=? AND o.status != 'ok'"
                " ORDER BY r.object_id, r.version_id, r.rel_path",
                (run_id,),
            ).fetchall()

    def unpin_objects(self, op_id: str, object_ids) -> None:
        """Release GC pins for objects the operation no longer needs."""
        with self._lock:
            self._conn.executemany(
                "DELETE FROM op_objects WHERE op_id=? AND object_id=?",
                ((op_id, oid) for oid in object_ids),
            )
