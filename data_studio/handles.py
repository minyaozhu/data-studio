"""Result handles: plan_key hashing, sha256, Parquet reading, and selectors (rowN.col, sum/mean/min/max/count)."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import duckdb

from .paths import DataStudioError

ROW_COL_RE = re.compile(r"^row(\d+)\.([A-Za-z_][A-Za-z0-9_ ]*)$")
AGG_RE = re.compile(r"^(sum|mean|min|max)\(([^)]+)\)$")


def compute_plan_key(sql_normalized: str, sources: list[dict[str, Any]]) -> str:
    sig = sorted(
        (s["alias"], float(s["file_mtime"]), int(s["file_size"]))
        for s in sources
    )
    payload = sql_normalized.strip() + "|" + json.dumps(sig, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def handle_parquet_path(state_dir: Path, sid: str, hid: str) -> Path:
    return state_dir / "results" / sid / f"{hid}.parquet"


def _json_safe(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, float, str)):
        return val
    return str(val)


def read_handle_parquet(
    parquet_path: Path,
    sha256_hex: str,
    offset: int = 0,
    limit: int = 50,
    selector: str | None = None,
) -> dict[str, Any]:
    if not parquet_path.exists():
        raise DataStudioError("ENGINE_ERROR", f"Handle parquet missing: {parquet_path.name}")
    if limit < 1 or limit > 500:
        raise DataStudioError("INVALID_VIEW_STATE", "limit must be between 1 and 500", path="limit")
    if offset < 0:
        raise DataStudioError("INVALID_VIEW_STATE", "offset must be >= 0", path="offset")

    lit = "'" + str(parquet_path).replace("'", "''") + "'"
    con = duckdb.connect(":memory:")
    try:
        if selector:
            sel = selector.strip()
            if sel == "count":
                val = int(con.execute(f"SELECT COUNT(*) FROM read_parquet({lit})").fetchone()[0])
                return {"selector": sel, "value": val, "sha256": sha256_hex}

            m_row = ROW_COL_RE.match(sel)
            if m_row:
                row_num = int(m_row.group(1))
                col_name = m_row.group(2)
                if row_num < 1:
                    raise DataStudioError("INVALID_VIEW_STATE", "rowN is 1-based", path="selector")
                qcol = '"' + col_name.replace('"', '""') + '"'
                res = con.execute(
                    f"SELECT {qcol} FROM read_parquet({lit}) LIMIT 1 OFFSET {row_num - 1}"
                ).fetchone()
                if res is None:
                    raise DataStudioError("ENGINE_ERROR", f"Row {row_num} out of bounds")
                return {"selector": sel, "value": _json_safe(res[0]), "sha256": sha256_hex}

            m_agg = AGG_RE.match(sel)
            if m_agg:
                fn = "AVG" if m_agg.group(1) == "mean" else m_agg.group(1).upper()
                col_name = m_agg.group(2).strip()
                qcol = '"' + col_name.replace('"', '""') + '"'
                val = con.execute(f"SELECT {fn}({qcol}) FROM read_parquet({lit})").fetchone()[0]
                return {"selector": sel, "value": _json_safe(val), "sha256": sha256_hex}

            raise DataStudioError(
                "INVALID_VIEW_STATE",
                f"Unsupported selector {selector!r}; use count, rowN.col, or sum|mean|min|max(col)",
                path="selector",
            )

        cur = con.execute(f"SELECT * FROM read_parquet({lit}) LIMIT {limit} OFFSET {offset}")
        cols = [d[0] for d in cur.description]
        rows = [{c: _json_safe(v) for c, v in zip(cols, r, strict=True)} for r in cur.fetchall()]
        total = int(con.execute(f"SELECT COUNT(*) FROM read_parquet({lit})").fetchone()[0])
        return {
            "columns": cols,
            "rows": rows,
            "offset": offset,
            "limit": limit,
            "total_rows": total,
            "sha256": sha256_hex,
        }
    except DataStudioError:
        raise
    except duckdb.Error as exc:
        raise DataStudioError("ENGINE_ERROR", str(exc)) from exc
    finally:
        con.close()
