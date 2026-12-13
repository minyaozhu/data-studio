"""Handle exports (csv/parquet/json/markdown), render_insight templates, and session zip export/import."""

from __future__ import annotations

import json
import re
import shutil
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb

from . import handles, paths
from .paths import DataStudioError
from .store import MetaStore

SCALAR_TAG_RE = re.compile(r"\{\{(r\d+)#(row\d+\.[A-Za-z_][A-Za-z0-9_ ]*|count|(?:sum|mean|min|max)\([^)]+\))(?::([^}]+))?\}\}")
TABLE_TAG_RE = re.compile(r"\{\{table:(r\d+)(?::([^}]+))?\}\}")


def export_handle(
    parquet_path: Path,
    hid: str,
    fmt: str,
    dest: str | None,
    state_dir: Path,
    config: dict[str, Any],
) -> dict[str, Any]:
    fmt_l = fmt.lower()
    if fmt_l not in {"csv", "parquet", "json", "markdown"}:
        raise DataStudioError(
            "UNSUPPORTED_FORMAT",
            f"Export format must be csv, parquet, json, or markdown (got {fmt!r})",
        )
    ext = "md" if fmt_l == "markdown" else fmt_l
    out_path = paths.validate_export_path(dest, f"{hid}.{ext}", state_dir, config)

    if fmt_l == "parquet":
        shutil.copyfile(parquet_path, out_path)
    else:
        src_lit = "'" + str(parquet_path).replace("'", "''") + "'"
        dst_lit = "'" + str(out_path).replace("'", "''") + "'"
        con = duckdb.connect(":memory:")
        try:
            if fmt_l == "csv":
                con.execute(f"COPY (SELECT * FROM read_parquet({src_lit})) TO {dst_lit} (HEADER, DELIMITER ',')")
            elif fmt_l == "json":
                con.execute(f"COPY (SELECT * FROM read_parquet({src_lit})) TO {dst_lit} (FORMAT JSON, ARRAY true)")
            elif fmt_l == "markdown":
                cur = con.execute(f"SELECT * FROM read_parquet({src_lit})")
                cols = [d[0] for d in cur.description]
                rows = cur.fetchall()
                out_path.write_text(_format_markdown_table(cols, rows), encoding="utf-8")
        finally:
            con.close()

    return {"path": str(out_path), "bytes": out_path.stat().st_size}


def _format_markdown_table(cols: list[str], rows: list[tuple[Any, ...]] | list[dict[str, Any]]) -> str:
    if not cols:
        return ""
    header = "| " + " | ".join(str(c) for c in cols) + " |"
    sep = "| " + " | ".join("---" for _ in cols) + " |"
    lines = [header, sep]
    for r in rows:
        if isinstance(r, dict):
            vals = [str(r.get(c, "")) for c in cols]
        else:
            vals = [str(v) if v is not None else "" for v in r]
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines) + "\n"


def render_insight_template(
    template: str,
    sid: str,
    read_handle_fn: Callable[[str, str | None, int], dict[str, Any]],
) -> str:
    """Replace {{rN#rowK.col:fmt}} and {{table:rN:cols=a,b:limit=20}} from handle Parquet files."""

    def _replace_scalar(m: re.Match[str]) -> str:
        hid, selector, fmt_spec = m.group(1), m.group(2), m.group(3)
        res = read_handle_fn(hid, selector, 1)
        val = res["value"]
        if fmt_spec and isinstance(val, (int, float)):
            try:
                return format(val, fmt_spec)
            except Exception:
                return str(val)
        return str(val)

    def _replace_table(m: re.Match[str]) -> str:
        hid = m.group(1)
        opts_str = m.group(2) or ""
        cols_filter: list[str] | None = None
        limit = 20
        for part in opts_str.split(":"):
            if part.startswith("cols="):
                cols_filter = [c.strip() for c in part[5:].split(",") if c.strip()]
            elif part.startswith("limit="):
                limit = max(1, min(500, int(part[6:])))
        res = read_handle_fn(hid, None, limit)
        cols = cols_filter if cols_filter else res["columns"]
        return _format_markdown_table(cols, res["rows"]).rstrip("\n")

    out = SCALAR_TAG_RE.sub(_replace_scalar, template)
    out = TABLE_TAG_RE.sub(_replace_table, out)
    return out


def export_session_zip(
    store: MetaStore,
    state_dir: Path,
    config: dict[str, Any],
    sid: str,
    dest: str | None = None,
) -> dict[str, Any]:
    sess = store.get_session(sid)
    if not sess:
        raise DataStudioError("ENGINE_ERROR", f"Session {sid!r} not found")
    srcs = store.list_sources(sid)
    hdls = store.list_handles(sid)
    out_path = paths.validate_export_path(dest, f"{sid}.zip", state_dir, config)

    manifest = {
        "schema_version": 1,
        "session": sess,
        "sources": srcs,  # paths + metadata only, never raw source data
        "handles": hdls,
    }
    with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("session.json", json.dumps(manifest, indent=2, default=str))
        for h in hdls:
            pq = handles.handle_parquet_path(state_dir, sid, h["hid"])
            if pq.exists():
                zf.write(pq, arcname=f"results/{h['hid']}.parquet")

    return {"sid": sid, "path": str(out_path), "bytes": out_path.stat().st_size}


def import_session_zip(
    store: MetaStore,
    state_dir: Path,
    zip_path: Path,
) -> dict[str, Any]:
    if not zip_path.exists():
        raise DataStudioError("PATH_NOT_ALLOWED", f"Session archive not found: {zip_path}")
    with zipfile.ZipFile(zip_path, "r") as zf:
        manifest = json.loads(zf.read("session.json").decode("utf-8"))
        orig_sess = manifest["session"]
        new_sess = store.open_session(title=f"{orig_sess.get('title', 'Imported')} (imported)")
        new_sid = new_sess["sid"]

        for s in manifest.get("sources") or []:
            rec = dict(s)
            rec["sid"] = new_sid
            store.upsert_source(rec)

        for h in manifest.get("handles") or []:
            rec = dict(h)
            rec["sid"] = new_sid
            new_hid = store.allocate_and_insert_handle(rec)
            arc = f"results/{h['hid']}.parquet"
            if arc in zf.namelist():
                dst_pq = handles.handle_parquet_path(state_dir, new_sid, new_hid)
                dst_pq.parent.mkdir(parents=True, exist_ok=True)
                dst_pq.write_bytes(zf.read(arc))

    return new_sess
