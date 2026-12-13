"""SQLite metadata store (meta.sqlite in WAL mode) for sessions, sources, handles, and L0 cache."""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "1"

DDL = """
CREATE TABLE IF NOT EXISTS sessions (
  sid TEXT PRIMARY KEY,
  title TEXT,
  conversation_id TEXT,
  created_at TEXT,
  updated_at TEXT,
  archived INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sources (
  sid TEXT,
  alias TEXT,
  path TEXT,
  format TEXT,
  mode TEXT,
  sheet TEXT,
  attach_table TEXT,
  options_json TEXT,
  schema_json TEXT,
  row_count INT,
  bytes INT,
  file_mtime REAL,
  file_size INT,
  pinned_at TEXT,
  last_used_at TEXT,
  PRIMARY KEY(sid, alias)
);

CREATE TABLE IF NOT EXISTS handles (
  sid TEXT,
  hid TEXT,
  kind TEXT,
  source_aliases TEXT,
  view_state_json TEXT,
  sql TEXT,
  plan_key TEXT,
  row_count INT,
  columns_json TEXT,
  sha256 TEXT,
  wall_ms INT,
  created_at TEXT,
  parent_hids TEXT,
  evicted INT DEFAULT 0,
  PRIMARY KEY(sid, hid)
);

CREATE TABLE IF NOT EXISTS l0_cache (
  plan_key TEXT PRIMARY KEY,
  sid TEXT,
  hid TEXT,
  created_at TEXT,
  hits INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS meta (
  k TEXT PRIMARY KEY,
  v TEXT
);
"""


def utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class MetaStore:
    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.db_path = state_dir / "meta.sqlite"
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.executescript(DDL)
            self._conn.execute(
                "INSERT OR IGNORE INTO meta(k, v) VALUES ('schema_version', ?)",
                (SCHEMA_VERSION,),
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # --- Sessions ---

    def open_session(
        self,
        title: str | None = None,
        conversation_id: str | None = None,
        sid: str | None = None,
    ) -> dict[str, Any]:
        now = utcnow_iso()
        session_id = sid or f"s_{uuid.uuid4().hex[:10]}"
        session_title = title or f"Session {session_id}"
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sessions(sid, title, conversation_id, created_at, updated_at, archived)
                VALUES (?, ?, ?, ?, ?, 0)
                """,
                (session_id, session_title, conversation_id, now, now),
            )
            self._conn.commit()
        return self.get_session(session_id)  # type: ignore[return-value]

    def get_session(self, sid: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM sessions WHERE sid = ?", (sid,)).fetchone()
        return dict(row) if row else None

    def get_or_create_session(
        self,
        sid: str | None = None,
        conversation_id: str | None = None,
    ) -> dict[str, Any]:
        if sid:
            found = self.get_session(sid)
            if found:
                return found
            return self.open_session(title=sid, conversation_id=conversation_id, sid=sid)
        with self._lock:
            if conversation_id:
                row = self._conn.execute(
                    "SELECT * FROM sessions WHERE conversation_id = ? AND archived = 0 "
                    "ORDER BY updated_at DESC LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                if row:
                    return dict(row)
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE archived = 0 ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()
            if row:
                return dict(row)
        return self.open_session(title="Default session", conversation_id=conversation_id)

    def list_sessions(self, include_archived: bool = False) -> list[dict[str, Any]]:
        with self._lock:
            if include_archived:
                rows = self._conn.execute(
                    "SELECT * FROM sessions ORDER BY updated_at DESC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM sessions WHERE archived = 0 ORDER BY updated_at DESC"
                ).fetchall()
        return [dict(r) for r in rows]

    def touch_session(self, sid: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET updated_at = ? WHERE sid = ?",
                (utcnow_iso(), sid),
            )
            self._conn.commit()

    def archive_session(self, sid: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET archived = 1, updated_at = ? WHERE sid = ?",
                (utcnow_iso(), sid),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def delete_session(self, sid: str) -> bool:
        with self._lock:
            self._conn.execute("DELETE FROM l0_cache WHERE sid = ?", (sid,))
            self._conn.execute("DELETE FROM handles WHERE sid = ?", (sid,))
            self._conn.execute("DELETE FROM sources WHERE sid = ?", (sid,))
            cur = self._conn.execute("DELETE FROM sessions WHERE sid = ?", (sid,))
            self._conn.commit()
            return cur.rowcount > 0

    # --- Sources ---

    def upsert_source(self, record: dict[str, Any]) -> None:
        now = utcnow_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sources(
                    sid, alias, path, format, mode, sheet, attach_table,
                    options_json, schema_json, row_count, bytes,
                    file_mtime, file_size, pinned_at, last_used_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(sid, alias) DO UPDATE SET
                    path=excluded.path,
                    format=excluded.format,
                    mode=excluded.mode,
                    sheet=excluded.sheet,
                    attach_table=excluded.attach_table,
                    options_json=excluded.options_json,
                    schema_json=excluded.schema_json,
                    row_count=excluded.row_count,
                    bytes=excluded.bytes,
                    file_mtime=excluded.file_mtime,
                    file_size=excluded.file_size,
                    pinned_at=excluded.pinned_at,
                    last_used_at=excluded.last_used_at
                """,
                (
                    record["sid"],
                    record["alias"],
                    record["path"],
                    record["format"],
                    record["mode"],
                    record.get("sheet"),
                    record.get("attach_table"),
                    json.dumps(record.get("options") or {}),
                    json.dumps(record["schema"]),
                    record["row_count"],
                    record["bytes"],
                    record["file_mtime"],
                    record["file_size"],
                    record.get("pinned_at", now),
                    now,
                ),
            )
            self._conn.commit()
        self.touch_session(record["sid"])

    def _hydrate_source(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["options"] = json.loads(d.pop("options_json") or "{}")
        d["schema"] = json.loads(d.pop("schema_json") or "[]")
        return d

    def get_source(self, sid: str, alias: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sources WHERE sid = ? AND alias = ?",
                (sid, alias),
            ).fetchone()
        return self._hydrate_source(row) if row else None

    def list_sources(self, sid: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sources WHERE sid = ? ORDER BY pinned_at ASC",
                (sid,),
            ).fetchall()
        return [self._hydrate_source(r) for r in rows]

    def delete_source(self, sid: str, alias: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM sources WHERE sid = ? AND alias = ?",
                (sid, alias),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def touch_sources(self, sid: str, aliases: list[str]) -> None:
        if not aliases:
            return
        now = utcnow_iso()
        with self._lock:
            for alias in aliases:
                self._conn.execute(
                    "UPDATE sources SET last_used_at = ? WHERE sid = ? AND alias = ?",
                    (now, sid, alias),
                )
            self._conn.commit()

    def count_materialized(self, sid: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM sources WHERE sid = ? AND mode = 'table'",
                (sid,),
            ).fetchone()
        return int(row["n"])

    def list_materialized_lru(self, sid: str | None = None, exclude_sid: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if sid is not None:
                rows = self._conn.execute(
                    "SELECT * FROM sources WHERE sid = ? AND mode = 'table' ORDER BY last_used_at ASC",
                    (sid,),
                ).fetchall()
            elif exclude_sid is not None:
                rows = self._conn.execute(
                    "SELECT * FROM sources WHERE sid != ? AND mode = 'table' ORDER BY last_used_at ASC",
                    (exclude_sid,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM sources WHERE mode = 'table' ORDER BY last_used_at ASC"
                ).fetchall()
        return [self._hydrate_source(r) for r in rows]

    # --- Handles & L0 Cache ---

    def allocate_and_insert_handle(self, record: dict[str, Any]) -> str:
        """Allocate next rN handle id and insert atomically inside one transaction."""
        sid = record["sid"]
        now = utcnow_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    "SELECT hid FROM handles WHERE sid = ?", (sid,)
                ).fetchall()
                max_num = 0
                for r in rows:
                    hid = str(r["hid"])
                    if hid.startswith("r") and hid[1:].isdigit():
                        max_num = max(max_num, int(hid[1:]))
                new_hid = f"r{max_num + 1}"
                self._conn.execute(
                    """
                    INSERT INTO handles(
                        sid, hid, kind, source_aliases, view_state_json, sql,
                        plan_key, row_count, columns_json, sha256, wall_ms,
                        created_at, parent_hids, evicted
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        sid,
                        new_hid,
                        record["kind"],
                        json.dumps(record.get("source_aliases") or []),
                        json.dumps(record["view_state"]) if record.get("view_state") is not None else None,
                        record["sql"],
                        record.get("plan_key"),
                        record["row_count"],
                        json.dumps(record["columns"]),
                        record["sha256"],
                        record["wall_ms"],
                        now,
                        json.dumps(record.get("parent_hids") or []),
                    ),
                )
                self._conn.commit()
                return new_hid
            except Exception:
                self._conn.rollback()
                raise

    def _hydrate_handle(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["source_aliases"] = json.loads(d.get("source_aliases") or "[]")
        d["view_state"] = json.loads(d["view_state_json"]) if d.get("view_state_json") else None
        d.pop("view_state_json", None)
        d["columns"] = json.loads(d.pop("columns_json") or "[]")
        d["parent_hids"] = json.loads(d.get("parent_hids") or "[]")
        d["evicted"] = bool(d.get("evicted", 0))
        return d

    def get_handle(self, sid: str, hid: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM handles WHERE sid = ? AND hid = ?",
                (sid, hid),
            ).fetchone()
        return self._hydrate_handle(row) if row else None

    def list_handles(self, sid: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM handles WHERE sid = ? ORDER BY created_at ASC, hid ASC",
                (sid,),
            ).fetchall()
        return [self._hydrate_handle(r) for r in rows]

    def list_oldest_non_evicted_handles(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM handles WHERE evicted = 0 ORDER BY created_at ASC"
            ).fetchall()
        return [self._hydrate_handle(r) for r in rows]

    def mark_handle_evicted(self, sid: str, hid: str, evicted: bool = True) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE handles SET evicted = ? WHERE sid = ? AND hid = ?",
                (1 if evicted else 0, sid, hid),
            )
            self._conn.commit()

    def get_l0(self, plan_key: str, sid: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM l0_cache WHERE plan_key = ? AND sid = ?",
                (plan_key, sid),
            ).fetchone()
            if not row:
                return None
            self._conn.execute(
                "UPDATE l0_cache SET hits = hits + 1 WHERE plan_key = ?",
                (plan_key,),
            )
            self._conn.commit()
            return dict(row)

    def put_l0(self, plan_key: str, sid: str, hid: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO l0_cache(plan_key, sid, hid, created_at, hits)
                VALUES (?, ?, ?, ?, 0)
                ON CONFLICT(plan_key) DO UPDATE SET sid=excluded.sid, hid=excluded.hid, created_at=excluded.created_at
                """,
                (plan_key, sid, hid, utcnow_iso()),
            )
            self._conn.commit()
