"""Source format detection, pinning (view|table|auto), schema introspection, and staleness checks."""

from __future__ import annotations

import os
import re
import time
from pathlib import Path
from typing import Any

from .engine import SessionEngine, map_duckdb_type
from .paths import DataStudioError, validate_source_path
from .store import MetaStore

ALIAS_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
CSV_FULL_SAMPLE_BYTES = 50 * 1024 * 1024


def detect_format(path_str: str, matched_files: list[str]) -> str:
    sample = matched_files[0] if matched_files else path_str
    ext = Path(sample).suffix.lower()
    mapping = {
        ".parquet": "parquet",
        ".csv": "csv",
        ".tsv": "tsv",
        ".json": "json",
        ".jsonl": "jsonl",
        ".ndjson": "jsonl",
        ".xlsx": "xlsx",
        ".duckdb": "duckdb",
    }
    fmt = mapping.get(ext)
    if not fmt:
        raise DataStudioError("UNSUPPORTED_FORMAT", f"Unsupported format for {path_str}")
    return fmt


def normalize_alias(
    requested: str | None,
    path_str: str,
    existing_aliases: set[str],
    allow_replace: bool = False,
) -> str:
    if requested:
        if not ALIAS_RE.match(requested):
            raise DataStudioError(
                "INVALID_VIEW_STATE",
                f"Invalid source alias {requested!r}; must match {ALIAS_RE.pattern}",
                path="alias",
            )
        return requested

    p = Path(path_str.rstrip("/"))
    stem = p.name if p.is_dir() else p.stem
    stem = re.sub(r"[^a-zA-Z0-9_]+", "_", stem).lower().strip("_")
    if not stem or stem[0].isdigit():
        stem = f"t_{stem}" if stem else "source"
    stem = stem[:63]
    if allow_replace or stem not in existing_aliases:
        return stem
    idx = 2
    while f"{stem[:58]}_{idx}" in existing_aliases:
        idx += 1
    return f"{stem[:58]}_{idx}"


def compute_file_stats(matched_files: list[str]) -> tuple[float, int]:
    total_size = 0
    max_mtime = 0.0
    for f in matched_files:
        try:
            st = os.stat(f)
            total_size += st.st_size
            max_mtime = max(max_mtime, st.st_mtime)
        except OSError:
            pass
    return max_mtime, total_size


def _escape_sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _build_reader_expr(
    fmt: str,
    resolved_path: str,
    total_bytes: int,
    options: dict[str, Any],
) -> str:
    # For directories, point DuckDB at recursive glob for parquet/csv/json
    target = resolved_path
    if os.path.isdir(resolved_path):
        ext_map = {"parquet": "*.parquet", "csv": "*.csv", "tsv": "*.tsv", "json": "*.json", "jsonl": "*.jsonl"}
        if fmt in ext_map:
            target = os.path.join(resolved_path, "**", ext_map[fmt])

    lit = _escape_sql_str(target)
    if fmt == "parquet":
        if os.path.isdir(resolved_path) or "*" in resolved_path:
            return f"read_parquet({lit}, union_by_name=true, hive_partitioning=true)"
        return f"read_parquet({lit}, union_by_name=true)"
    if fmt in {"csv", "tsv"}:
        sample_size = -1 if total_bytes <= CSV_FULL_SAMPLE_BYTES else 20480
        delim = options.get("delim") or ("\t" if fmt == "tsv" else None)
        parts = [lit, "auto_detect=true", f"sample_size={sample_size}"]
        if delim is not None:
            parts.append(f"delim={_escape_sql_str(delim)}")
        return f"read_csv({', '.join(parts)})"
    if fmt in {"json", "jsonl"}:
        return f"read_json_auto({lit}, format='auto')"
    if fmt == "xlsx":
        parts = [lit, "header=true"]
        if options.get("sheet"):
            parts.append(f"sheet={_escape_sql_str(options['sheet'])}")
        return f"read_xlsx({', '.join(parts)})"
    raise DataStudioError("UNSUPPORTED_FORMAT", f"No reader for format {fmt!r}")


def _pin_xlsx_openpyxl_fallback(
    eng: SessionEngine,
    alias: str,
    resolved_path: str,
    sheet: str | None,
) -> None:
    import openpyxl

    wb = openpyxl.load_workbook(resolved_path, read_only=True, data_only=True)
    try:
        ws = wb[sheet] if sheet and sheet in wb.sheetnames else wb.active
        rows_iter = ws.iter_rows(values_only=True)
        header_raw = next(rows_iter, None)
        if not header_raw:
            raise DataStudioError("ENGINE_ERROR", f"Empty Excel sheet in {resolved_path}")
        headers: list[str] = []
        seen: set[str] = set()
        for i, h in enumerate(header_raw):
            name = str(h).strip() if h is not None and str(h).strip() else f"col_{i + 1}"
            base = name
            n = 2
            while name in seen:
                name = f"{base}_{n}"
                n += 1
            seen.add(name)
            headers.append(name)

        data_rows = [list(r) for r in rows_iter]
    finally:
        wb.close()

    # Infer simple column types from non-null values
    col_defs: list[str] = []
    for idx, name in enumerate(headers):
        col_vals = [r[idx] for r in data_rows if idx < len(r) and r[idx] is not None]
        if not col_vals:
            dtype = "VARCHAR"
        elif all(isinstance(v, bool) for v in col_vals):
            dtype = "BOOLEAN"
        elif all(isinstance(v, int) and not isinstance(v, bool) for v in col_vals):
            dtype = "BIGINT"
        elif all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in col_vals):
            dtype = "DOUBLE"
        else:
            dtype = "VARCHAR"
        qname = '"' + name.replace('"', '""') + '"'
        col_defs.append(f"{qname} {dtype}")

    qalias = '"' + alias.replace('"', '""') + '"'
    placeholders = ", ".join(["?"] * len(headers))
    with eng.lock:
        cur = eng.conn.cursor()
        try:
            cur.execute(f"CREATE OR REPLACE TABLE s.{qalias} ({', '.join(col_defs)})")
            if data_rows:
                norm_rows = []
                for r in data_rows:
                    padded = list(r[: len(headers)]) + [None] * max(0, len(headers) - len(r))
                    norm_rows.append(tuple(padded))
                cur.executemany(f"INSERT INTO s.{qalias} VALUES ({placeholders})", norm_rows)
            cur.execute(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM s.{qalias}")
        finally:
            cur.close()


def _pin_duckdb_file(
    eng: SessionEngine,
    alias: str,
    resolved_path: str,
    attach_table: str | None,
) -> str:
    ext_db = f"_ext_{alias}"
    lit = _escape_sql_str(resolved_path)
    qalias = '"' + alias.replace('"', '""') + '"'
    with eng.lock:
        cur = eng.conn.cursor()
        try:
            cur.execute(f"DETACH DATABASE IF EXISTS {ext_db}")
            cur.execute(f"ATTACH {lit} AS {ext_db} (READ_ONLY)")
            tables = [
                r[0]
                for r in cur.execute(
                    f"SELECT table_name FROM information_schema.tables WHERE table_catalog = '{ext_db}'"
                ).fetchall()
            ]
            if not tables:
                raise DataStudioError("ENGINE_ERROR", f"No tables found in {resolved_path}")
            chosen = attach_table if attach_table else tables[0]
            if chosen not in tables:
                raise DataStudioError(
                    "ENGINE_ERROR",
                    f"Table {chosen!r} not found in {resolved_path}; available: {tables}",
                )
            qchosen = '"' + chosen.replace('"', '""') + '"'
            cur.execute(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM {ext_db}.{qchosen}")
            return chosen
        finally:
            cur.close()


def choose_mode(requested_mode: str, fmt: str) -> str:
    if requested_mode in {"view", "table"}:
        return requested_mode
    # auto mode: view for parquet/duckdb, table for csv/tsv/json/jsonl/xlsx
    if fmt in {"parquet", "duckdb"}:
        return "view"
    return "table"


def pin_source(
    store: MetaStore,
    eng: SessionEngine,
    sid: str,
    config: dict[str, Any],
    path: str,
    alias: str | None = None,
    mode: str = "auto",
    sheet: str | None = None,
    table: str | None = None,
    csv_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    resolved_path, matched_files = validate_source_path(path, config)
    fmt = detect_format(resolved_path, matched_files)
    file_mtime, total_bytes = compute_file_stats(matched_files)

    existing_sources = store.list_sources(sid)
    existing_aliases = {s["alias"] for s in existing_sources}
    final_alias = normalize_alias(alias, resolved_path, existing_aliases, allow_replace=bool(alias))
    final_mode = choose_mode(mode, fmt)

    # Enforce 8 materialized tables per session limit (unless replacing an existing table-mode alias)
    existing_same = store.get_source(sid, final_alias)
    is_new_table = final_mode == "table" and (not existing_same or existing_same["mode"] != "table")
    max_mat = int(config.get("max_materialized", 8))
    if is_new_table and store.count_materialized(sid) >= max_mat:
        cands = [
            f"{s['alias']} ({s['row_count']} rows, LRU)"
            for s in store.list_materialized_lru(sid=sid)[:3]
        ]
        raise DataStudioError(
            "TOO_MANY_MATERIALIZED",
            f"{max_mat}/{max_mat} table-mode sources in this session. Unpin one: {', '.join(cands)}",
            details={"candidates": [s["alias"] for s in store.list_materialized_lru(sid=sid)]},
        )

    options = dict(csv_options or {})
    if sheet:
        options["sheet"] = sheet

    qalias = '"' + final_alias.replace('"', '""') + '"'
    chosen_table = table

    if fmt == "duckdb":
        final_mode = "view"
        chosen_table = _pin_duckdb_file(eng, final_alias, resolved_path, table)
    elif fmt == "xlsx":
        try:
            reader = _build_reader_expr(fmt, resolved_path, total_bytes, options)
            if final_mode == "table":
                eng.execute_with_timeout(f"CREATE OR REPLACE TABLE s.{qalias} AS SELECT * FROM {reader}")
                eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM s.{qalias}")
            else:
                eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM {reader}")
        except DataStudioError:
            # Fallback to openpyxl PyArrow-free row insert
            final_mode = "table"
            _pin_xlsx_openpyxl_fallback(eng, final_alias, resolved_path, sheet)
    else:
        reader = _build_reader_expr(fmt, resolved_path, total_bytes, options)
        if final_mode == "table":
            eng.execute_with_timeout(f"CREATE OR REPLACE TABLE s.{qalias} AS SELECT * FROM {reader}")
            eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM s.{qalias}")
        else:
            eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM {reader}")

    # Introspect schema, row count, and 5 sample rows
    _, desc_rows = eng.execute_with_timeout(f"DESCRIBE {qalias}")
    schema = [{"name": r[0], "type": map_duckdb_type(r[1])} for r in desc_rows]
    _, cnt_rows = eng.execute_with_timeout(f"SELECT COUNT(*) FROM {qalias}")
    row_count = int(cnt_rows[0][0])
    sample_cols, sample_tuples = eng.execute_with_timeout(f"SELECT * FROM {qalias} LIMIT 5")
    sample_rows = [
        {c: _json_safe(v) for c, v in zip(sample_cols, row, strict=True)} for row in sample_tuples
    ]

    pin_ms = max(1, int((time.perf_counter() - t0) * 1000))
    options["pin_ms"] = pin_ms
    store.upsert_source(
        {
            "sid": sid,
            "alias": final_alias,
            "path": resolved_path,
            "format": fmt,
            "mode": final_mode,
            "sheet": sheet,
            "attach_table": chosen_table,
            "options": options,
            "schema": schema,
            "row_count": row_count,
            "bytes": total_bytes,
            "file_mtime": file_mtime,
            "file_size": total_bytes,
        }
    )
    return {
        "alias": final_alias,
        "format": fmt,
        "mode": final_mode,
        "row_count": row_count,
        "bytes": total_bytes,
        "columns": schema,
        "sample_rows": sample_rows,
        "pin_ms": pin_ms,
    }


def rehydrate_session(store: MetaStore, eng: SessionEngine, sid: str) -> None:
    """Recreate in-memory views for a freshly opened session connection."""
    if eng.rehydrated:
        return
    for src in store.list_sources(sid):
        qalias = '"' + src["alias"].replace('"', '""') + '"'
        try:
            if src["mode"] == "table":
                eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM s.{qalias}")
            elif src["format"] == "duckdb":
                _pin_duckdb_file(eng, src["alias"], src["path"], src.get("attach_table"))
            else:
                reader = _build_reader_expr(
                    src["format"], src["path"], src["file_size"], src.get("options") or {}
                )
                eng.execute_with_timeout(f"CREATE OR REPLACE VIEW {qalias} AS SELECT * FROM {reader}")
        except Exception:
            pass
    eng.rehydrated = True


def check_staleness(src: dict[str, Any]) -> bool:
    """Compare current file (mtime, size) on disk against stored values."""
    p = src["path"]
    if not os.path.exists(p):
        return True
    if os.path.isdir(p):
        files = []
        for root, _, fnames in os.walk(p):
            for fn in fnames:
                files.append(os.path.join(root, fn))
        mtime, size = compute_file_stats(files)
    else:
        mtime, size = compute_file_stats([p])
    return (abs(mtime - float(src["file_mtime"])) > 1e-6) or (size != int(src["file_size"]))


def _json_safe(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, float, str)):
        return val
    return str(val)
