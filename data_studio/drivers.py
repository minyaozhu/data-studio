"""SQL-only find_drivers: GROUPING SETS single-population impact and Oaxaca mix/rate compare."""

from __future__ import annotations

import itertools
import time
from pathlib import Path
from typing import Any

import duckdb

from . import handles, sources, view_state
from .engine import SessionEngine, map_duckdb_type
from .paths import DataStudioError
from .store import MetaStore

ALLOWED_TARGET_FNS = frozenset({"count", "sum", "avg", "rate"})
CANDIDATE_TYPES = frozenset({"STRING", "BOOL", "DATE"})


def _target_metric_expr(target: dict[str, Any]) -> str:
    fn = target.get("fn")
    if fn not in ALLOWED_TARGET_FNS:
        raise DataStudioError(
            "INVALID_VIEW_STATE",
            f"find_drivers target.fn must be one of {sorted(ALLOWED_TARGET_FNS)}",
            path="target.fn",
        )
    col = view_state.quote_ident(target["col"]) if target.get("col") else None
    where = target.get("where")
    flt = f" FILTER (WHERE {view_state._filter_to_sql(where)})" if where else ""
    if fn == "count":
        return f"CAST(COUNT(*){flt} AS DOUBLE)"
    if fn == "sum":
        if not col:
            raise DataStudioError("INVALID_VIEW_STATE", "sum target requires col", path="target.col")
        return f"CAST(COALESCE(SUM({col}){flt}, 0) AS DOUBLE)"
    if fn == "avg":
        if not col:
            raise DataStudioError("INVALID_VIEW_STATE", "avg target requires col", path="target.col")
        return f"CAST(AVG({col}){flt} AS DOUBLE)"
    if fn == "rate":
        if not where:
            raise DataStudioError("INVALID_VIEW_STATE", "rate target requires where", path="target.where")
        cond = view_state._filter_to_sql(where)
        return f"CASE WHEN COUNT(*)=0 THEN NULL ELSE COUNT(*) FILTER (WHERE {cond})*1.0/COUNT(*) END"
    raise DataStudioError("INVALID_VIEW_STATE", f"Unsupported target fn: {fn}")


def _filters_where(filters: list[dict[str, Any]] | None) -> str:
    if not filters:
        return "TRUE"
    return " AND ".join(view_state._filter_to_sql(f) for f in filters)


def _select_candidate_dimensions(
    eng: SessionEngine,
    src_alias: str,
    schema: list[dict[str, str]],
    requested: list[str] | None,
) -> list[str]:
    col_map = {c["name"]: c["type"] for c in schema}
    if requested:
        for d in requested:
            if d not in col_map:
                raise DataStudioError("INVALID_VIEW_STATE", f"Unknown dimension: {d!r}", path="dimensions")
        return list(requested)[:12]

    qsrc = view_state.quote_ident(src_alias)
    candidates: list[str] = []
    for c in schema:
        if c["type"] not in CANDIDATE_TYPES:
            continue
        qcol = view_state.quote_ident(c["name"])
        _, rows = eng.execute_with_timeout(f"SELECT APPROX_COUNT_DISTINCT({qcol}) FROM {qsrc}")
        card = int(rows[0][0] or 0)
        if 2 <= card <= 200:
            candidates.append(c["name"])
        if len(candidates) >= 12:
            break
    return candidates


def _run_grouping_sets(
    eng: SessionEngine,
    qsrc: str,
    where_sql: str,
    metric_expr: str,
    dim_sets: list[tuple[str, ...]],
) -> tuple[int, float, dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]]]:
    """Run one GROUP BY GROUPING SETS query over dim_sets + overall ()."""
    all_dims = sorted({d for ds in dim_sets for d in ds})
    if not all_dims:
        _, rows = eng.execute_with_timeout(
            f"SELECT COUNT(*), {metric_expr} FROM {qsrc} WHERE {where_sql}"
        )
        total_n = int(rows[0][0] or 0)
        total_m = float(rows[0][1]) if rows[0][1] is not None else 0.0
        return total_n, total_m, {}

    dim_selects = [f"CAST({view_state.quote_ident(d)} AS VARCHAR) AS {view_state.quote_ident(d)}" for d in all_dims]
    gid_selects = [f"GROUPING({view_state.quote_ident(d)})" for d in all_dims]
    gs_clauses = ["()"] + [
        "(" + ", ".join(view_state.quote_ident(d) for d in ds) + ")" for ds in dim_sets
    ]
    sql = (
        f"SELECT {', '.join(dim_selects)}, {', '.join(gid_selects)}, COUNT(*) AS _n, {metric_expr} AS _m "
        f"FROM {qsrc} WHERE {where_sql} "
        f"GROUP BY GROUPING SETS ({', '.join(gs_clauses)})"
    )
    _, rows = eng.execute_with_timeout(sql)
    k = len(all_dims)
    total_n = 0
    total_m = 0.0
    stats: dict[tuple[tuple[str, ...], tuple[str, ...]], tuple[int, float]] = {}

    for r in rows:
        vals = r[:k]
        gids = r[k : 2 * k]
        n = int(r[2 * k] or 0)
        m = float(r[2 * k + 1]) if r[2 * k + 1] is not None else 0.0
        active_dims = tuple(all_dims[i] for i in range(k) if gids[i] == 0)
        if not active_dims:
            total_n = n
            total_m = m
            continue
        active_vals = tuple("NULL" if vals[i] is None else str(vals[i]) for i in range(k) if gids[i] == 0)
        stats[(active_dims, active_vals)] = (n, m)
    return total_n, total_m, stats


def run_find_drivers(
    store: MetaStore,
    eng: SessionEngine,
    state_dir: Path,
    sid: str,
    args: dict[str, Any],
) -> dict[str, Any]:
    t0 = time.perf_counter()
    src_alias = args.get("source")
    src = store.get_source(sid, src_alias) if src_alias else None
    if not src:
        raise DataStudioError("SOURCE_NOT_PINNED", f"Source {src_alias!r} is not pinned", path="source")

    target = args.get("target")
    if not isinstance(target, dict):
        raise DataStudioError("INVALID_VIEW_STATE", "target metric spec is required", path="target")
    metric_expr = _target_metric_expr(target)
    target_fn = target["fn"]

    depth = int(args.get("depth", 2))
    if depth not in {1, 2}:
        raise DataStudioError("INVALID_VIEW_STATE", "depth must be 1 or 2", path="depth")
    min_share = float(args.get("min_share", 0.01))
    top_k = int(args.get("top_k", 20))
    base_filters = args.get("filters") or []
    compare = args.get("compare")

    dims = _select_candidate_dimensions(eng, src_alias, src["schema"], args.get("dimensions"))
    qsrc = view_state.quote_ident(src_alias)
    one_dim_sets = [(d,) for d in dims]

    result_rows: list[dict[str, Any]] = []
    if compare:
        b_where = _filters_where(base_filters + (compare.get("baseline") or []))
        t_where = _filters_where(base_filters + (compare.get("test") or []))

        nb_all, mb_all, b1 = _run_grouping_sets(eng, qsrc, b_where, metric_expr, one_dim_sets)
        nt_all, mt_all, t1 = _run_grouping_sets(eng, qsrc, t_where, metric_expr, one_dim_sets)

        dim_sets_all = list(one_dim_sets)
        if depth == 2 and len(dims) >= 2:
            # Score 1-dim drivers to pick top 6 single dims
            dim_scores: dict[str, float] = {d: 0.0 for d in dims}
            for key in set(b1.keys()) | set(t1.keys()):
                dname = key[0][0]
                nb, mb = b1.get(key, (0, 0.0))
                nt, mt = t1.get(key, (0, 0.0))
                sb = nb / nb_all if nb_all else 0.0
                st = nt / nt_all if nt_all else 0.0
                contrib = (st - sb) * mb + st * (mt - mb)
                dim_scores[dname] = max(dim_scores[dname], abs(contrib))
            top6 = [d for d, _ in sorted(dim_scores.items(), key=lambda kv: kv[1], reverse=True)[:6]]
            pair_sets = list(itertools.combinations(top6, 2))
            if pair_sets:
                _, _, b2 = _run_grouping_sets(eng, qsrc, b_where, metric_expr, pair_sets)
                _, _, t2 = _run_grouping_sets(eng, qsrc, t_where, metric_expr, pair_sets)
                b1.update(b2)
                t1.update(t2)
                dim_sets_all.extend(pair_sets)

        delta = mt_all - mb_all
        for key in set(b1.keys()) | set(t1.keys()):
            nb, mb = b1.get(key, (0, 0.0))
            nt, mt = t1.get(key, (0, 0.0))
            sb = nb / nb_all if nb_all else 0.0
            st = nt / nt_all if nt_all else 0.0
            if max(sb, st) < min_share:
                continue
            mix = (st - sb) * mb
            rate = st * (mt - mb)
            contrib = mix + rate
            pct_of_delta = (contrib / delta * 100.0) if abs(delta) > 1e-12 else 0.0
            result_rows.append(
                {
                    "dims": " x ".join(key[0]),
                    "values": " x ".join(key[1]),
                    "n_base": nb,
                    "n_test": nt,
                    "share_base": round(sb, 6),
                    "share_test": round(st, 6),
                    "metric_base": round(mb, 6),
                    "metric_test": round(mt, 6),
                    "mix": round(mix, 6),
                    "rate": round(rate, 6),
                    "contribution": round(contrib, 6),
                    "pct_of_delta": round(pct_of_delta, 4),
                    "delta": round(delta, 6),
                }
            )
        result_rows.sort(key=lambda r: abs(r["contribution"]), reverse=True)
        result_rows = result_rows[:top_k]
        col_specs = [
            ("dims", "VARCHAR"), ("values", "VARCHAR"), ("n_base", "BIGINT"), ("n_test", "BIGINT"),
            ("share_base", "DOUBLE"), ("share_test", "DOUBLE"), ("metric_base", "DOUBLE"),
            ("metric_test", "DOUBLE"), ("mix", "DOUBLE"), ("rate", "DOUBLE"),
            ("contribution", "DOUBLE"), ("pct_of_delta", "DOUBLE"), ("delta", "DOUBLE"),
        ]
    else:
        w_sql = _filters_where(base_filters)
        n_all, m_all, s1 = _run_grouping_sets(eng, qsrc, w_sql, metric_expr, one_dim_sets)
        if depth == 2 and len(dims) >= 2:
            dim_scores = {d: 0.0 for d in dims}
            for key, (n, m) in s1.items():
                sh = n / n_all if n_all else 0.0
                imp = (m - sh * m_all) if target_fn in {"count", "sum"} else sh * (m - m_all)
                dim_scores[key[0][0]] = max(dim_scores[key[0][0]], abs(imp))
            top6 = [d for d, _ in sorted(dim_scores.items(), key=lambda kv: kv[1], reverse=True)[:6]]
            pair_sets = list(itertools.combinations(top6, 2))
            if pair_sets:
                _, _, s2 = _run_grouping_sets(eng, qsrc, w_sql, metric_expr, pair_sets)
                s1.update(s2)

        for key, (n, m) in s1.items():
            sh = n / n_all if n_all else 0.0
            if sh < min_share:
                continue
            imp = (m - sh * m_all) if target_fn in {"count", "sum"} else sh * (m - m_all)
            result_rows.append(
                {
                    "dims": " x ".join(key[0]),
                    "values": " x ".join(key[1]),
                    "n": n,
                    "share": round(sh, 6),
                    "metric": round(m, 6),
                    "metric_all": round(m_all, 6),
                    "impact": round(imp, 6),
                }
            )
        result_rows.sort(key=lambda r: abs(r["impact"]), reverse=True)
        result_rows = result_rows[:top_k]
        col_specs = [
            ("dims", "VARCHAR"), ("values", "VARCHAR"), ("n", "BIGINT"),
            ("share", "DOUBLE"), ("metric", "DOUBLE"), ("metric_all", "DOUBLE"), ("impact", "DOUBLE"),
        ]

    # Write ranked drivers table to handle Parquet
    wall_ms = max(1, int((time.perf_counter() - t0) * 1000))
    tmp_pq = state_dir / "tmp" / f"drv_{sid}_{time.time_ns()}.parquet"
    tmp_pq.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        defs = ", ".join(f"{name} {dtype}" for name, dtype in col_specs)
        con.execute(f"CREATE TABLE _drv ({defs})")
        if result_rows:
            ph = ", ".join(["?"] * len(col_specs))
            names = [c[0] for c in col_specs]
            con.executemany(
                f"INSERT INTO _drv VALUES ({ph})",
                [tuple(r[nm] for nm in names) for r in result_rows],
            )
        lit = "'" + str(tmp_pq).replace("'", "''") + "'"
        con.execute(f"COPY _drv TO {lit} (FORMAT PARQUET)")
    finally:
        con.close()

    sha = handles.file_sha256(tmp_pq)
    columns = [{"name": nm, "type": map_duckdb_type(dt)} for nm, dt in col_specs]
    hid = store.allocate_and_insert_handle(
        {
            "sid": sid,
            "kind": "drivers",
            "source_aliases": [src_alias],
            "view_state": None,
            "sql": f"-- find_drivers on {src_alias} ({target_fn})",
            "plan_key": None,
            "row_count": len(result_rows),
            "columns": columns,
            "sha256": sha,
            "wall_ms": wall_ms,
            "parent_hids": args.get("parent_hids") or [],
        }
    )
    final_pq = handles.handle_parquet_path(state_dir, sid, hid)
    final_pq.parent.mkdir(parents=True, exist_ok=True)
    tmp_pq.replace(final_pq)

    stale = [src_alias] if sources.check_staleness(src) else []
    return {
        "handle": hid,
        "engine_badge": f"⚡ duckdb · {wall_ms} ms",
        "row_count": len(result_rows),
        "columns": columns,
        "segments": result_rows,
        "stale_sources": stale,
        "cite_example": f"[{hid}#row1.{'pct_of_delta' if compare else 'impact'}]",
    }
