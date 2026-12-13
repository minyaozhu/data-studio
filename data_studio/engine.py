"""DuckDB session connection pool, per-session ATTACH, settings, locking, and timeout cancellation."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Any

import duckdb

from .paths import DataStudioError


def _memory_limit_str() -> str:
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        half_gb = max(1, int((pages * page_size) // (2 * 1024**3)))
        return f"{half_gb}GB"
    except Exception:
        return "4GB"


class SessionEngine:
    """Owns one DuckDB in-memory connection per session with persistent ATTACH catalog `s`."""

    def __init__(self, sid: str, state_dir: Path) -> None:
        self.sid = sid
        self.state_dir = state_dir
        self.lock = threading.Lock()
        self.db_file = state_dir / "sessions" / f"{sid}.duckdb"
        self.tmp_dir = state_dir / "tmp"
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.db_file.parent.mkdir(parents=True, exist_ok=True)

        self.conn = duckdb.connect(":memory:")
        self._configure()
        self.rehydrated = False

    def _configure(self) -> None:
        escaped_db = str(self.db_file).replace("'", "''")
        escaped_tmp = str(self.tmp_dir).replace("'", "''")
        threads = max(1, os.cpu_count() or 4)
        self.conn.execute(f"SET memory_limit='{_memory_limit_str()}'")
        self.conn.execute(f"SET temp_directory='{escaped_tmp}'")
        self.conn.execute(f"SET threads={threads}")
        self.conn.execute("SET preserve_insertion_order=false")
        self.conn.execute(f"ATTACH '{escaped_db}' AS s")

    def execute_with_timeout(
        self,
        sql: str,
        params: list[Any] | None = None,
        timeout_s: float = 60.0,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Run a SQL statement on a fresh cursor under the session lock with timeout cancellation."""
        with self.lock:
            cur = self.conn.cursor()
            timed_out = threading.Event()

            def _cancel() -> None:
                timed_out.set()
                try:
                    self.conn.interrupt()
                except Exception:
                    pass

            timer = threading.Timer(timeout_s, _cancel)
            timer.daemon = True
            timer.start()
            try:
                if params is not None:
                    cur.execute(sql, params)
                else:
                    cur.execute(sql)
                cols = [d[0] for d in (cur.description or [])]
                rows = cur.fetchall() if cur.description else []
                return cols, rows
            except duckdb.InterruptException as exc:
                raise DataStudioError(
                    "TIMEOUT", f"Query timed out after {timeout_s}s"
                ) from exc
            except duckdb.Error as exc:
                if timed_out.is_set():
                    raise DataStudioError(
                        "TIMEOUT", f"Query timed out after {timeout_s}s"
                    ) from exc
                raise DataStudioError("ENGINE_ERROR", str(exc)) from exc
            finally:
                timer.cancel()
                cur.close()

    def copy_query_to_parquet(
        self,
        sql: str,
        dest_parquet: Path,
        max_rows: int = 1_000_000,
        timeout_s: float = 60.0,
    ) -> tuple[list[dict[str, str]], int, bool]:
        """Execute query, write up to max_rows to Parquet, and return (columns, row_count, truncated)."""
        dest_parquet.parent.mkdir(parents=True, exist_ok=True)
        escaped_dest = str(dest_parquet).replace("'", "''")
        # Fetch max_rows + 1 inside a wrapped query to detect truncation cleanly
        capped_sql = f"SELECT * FROM ({sql}) AS _ds_q LIMIT {max_rows + 1}"
        with self.lock:
            cur = self.conn.cursor()
            timed_out = threading.Event()

            def _cancel() -> None:
                timed_out.set()
                try:
                    self.conn.interrupt()
                except Exception:
                    pass

            timer = threading.Timer(timeout_s, _cancel)
            timer.daemon = True
            timer.start()
            try:
                cur.execute(f"CREATE OR REPLACE TEMP TABLE _ds_res AS {capped_sql}")
                total_captured = int(cur.execute("SELECT COUNT(*) FROM _ds_res").fetchone()[0])
                truncated = total_captured > max_rows
                if truncated:
                    cur.execute(
                        f"COPY (SELECT * FROM _ds_res LIMIT {max_rows}) TO '{escaped_dest}' (FORMAT PARQUET)"
                    )
                    row_count = max_rows
                else:
                    cur.execute(f"COPY _ds_res TO '{escaped_dest}' (FORMAT PARQUET)")
                    row_count = total_captured
                desc_rows = cur.execute("DESCRIBE _ds_res").fetchall()
                columns = [{"name": r[0], "type": map_duckdb_type(r[1])} for r in desc_rows]
                cur.execute("DROP TABLE IF EXISTS _ds_res")
                return columns, row_count, truncated
            except duckdb.InterruptException as exc:
                raise DataStudioError(
                    "TIMEOUT", f"Query timed out after {timeout_s}s"
                ) from exc
            except duckdb.Error as exc:
                if timed_out.is_set():
                    raise DataStudioError(
                        "TIMEOUT", f"Query timed out after {timeout_s}s"
                    ) from exc
                raise DataStudioError("ENGINE_ERROR", str(exc)) from exc
            finally:
                timer.cancel()
                cur.close()

    def close(self) -> None:
        with self.lock:
            try:
                self.conn.close()
            except Exception:
                pass


def map_duckdb_type(raw_type: str) -> str:
    t = raw_type.upper()
    if "VARCHAR" in t or "CHAR" in t or "TEXT" in t or "STRING" in t:
        return "STRING"
    if "BOOL" in t:
        return "BOOL"
    if t.startswith("TIMESTAMP"):
        return "TIMESTAMP"
    if t == "DATE":
        return "DATE"
    if any(k in t for k in ("DOUBLE", "FLOAT", "DECIMAL", "REAL", "NUMERIC")):
        return "FLOAT64"
    if any(k in t for k in ("INT", "HUGEINT")):
        return "INT64"
    return "OTHER"


class EnginePool:
    """Manages per-session DuckDB engines."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self._lock = threading.Lock()
        self._engines: dict[str, SessionEngine] = {}

    def get(self, sid: str) -> SessionEngine:
        with self._lock:
            eng = self._engines.get(sid)
            if eng is None:
                eng = SessionEngine(sid, self.state_dir)
                self._engines[sid] = eng
            return eng

    def close_session(self, sid: str) -> None:
        with self._lock:
            eng = self._engines.pop(sid, None)
        if eng is not None:
            eng.close()

    def close_all(self) -> None:
        with self._lock:
            engines = list(self._engines.values())
            self._engines.clear()
        for eng in engines:
            eng.close()
