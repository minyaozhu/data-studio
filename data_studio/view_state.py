"""view_state v1 contract: normalize, validate, and deterministic DuckDB SQL compiler.

Stdlib-only by design so this module is portable and independently testable.
"""

from __future__ import annotations

import copy
import re
from typing import Any

SIMPLE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
METRIC_ID_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

FILTER_OPS = frozenset(
    {"in", "not_in", "eq", "ne", "lt", "le", "gt", "ge", "between", "is_null", "not_null", "like"}
)
METRIC_FNS = frozenset(
    {"count", "sum", "avg", "min", "max", "count_distinct", "approx_count_distinct", "quantile", "rate"}
)
NUMERIC_FNS = frozenset({"sum", "avg", "quantile"})
DATE_BUCKETS = frozenset({"day", "week", "month"})
HAVING_OPS = frozenset({">=", ">", "<=", "<", "=", "!="})
CHART_TYPES = frozenset({"bar", "line", "hist", "scatter", "heatmap", "pivot", "table"})
NUMERIC_TYPES = frozenset({"INT64", "FLOAT64"})
DATE_TYPES = frozenset({"DATE", "TIMESTAMP"})

MAX_FILTERS = 16
MAX_BY = 3
MAX_METRICS = 12
MAX_COLUMNS = 32
DEFAULT_LIMIT = 200


def quote_ident(name: str) -> str:
    if SIMPLE_IDENT_RE.match(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def quote_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return str(val)
    return "'" + str(val).replace("'", "''") + "'"


def _schema_map(schema: list[dict[str, str]] | dict[str, str]) -> dict[str, str]:
    if isinstance(schema, dict):
        return dict(schema)
    return {c["name"]: c["type"] for c in schema}


def _by_alias(item: Any) -> str:
    if isinstance(item, str):
        return item
    if isinstance(item, dict):
        col = item.get("col", "")
        bucket = item.get("bucket")
        return f"{col}_{bucket}" if bucket else col
    return ""


def _by_expr(item: Any) -> tuple[str, str]:
    """Return (select_expr, alias) for a by entry."""
    if isinstance(item, str):
        ident = quote_ident(item)
        return ident, item
    col = item["col"]
    bucket = item.get("bucket")
    if bucket:
        alias = f"{col}_{bucket}"
        return f"DATE_TRUNC('{bucket}', {quote_ident(col)}) AS {quote_ident(alias)}", alias
    ident = quote_ident(col)
    return ident, col


def normalize(
    vs: dict[str, Any],
    schema: list[dict[str, str]] | dict[str, str] | None = None,
) -> dict[str, Any]:
    """Return a normalized deep copy of view_state with all defaults populated."""
    out = copy.deepcopy(vs) if isinstance(vs, dict) else {}
    out.setdefault("v", 1)
    out.setdefault("filters", [])
    out.setdefault("by", [])
    out.setdefault("metrics", [])
    out.setdefault("having", [])
    out.setdefault("sort", [])
    out.setdefault("limit", DEFAULT_LIMIT)

    is_detail = len(out.get("metrics") or []) == 0 and "columns" in out
    if is_detail:
        if not out.get("columns") and schema is not None:
            out["columns"] = list(_schema_map(schema).keys())[:MAX_COLUMNS]
    else:
        out.setdefault("columns", [])

    if "chart" not in out or out["chart"] is None:
        if out["by"] and out["metrics"]:
            first_metric = out["metrics"][0].get("id")
            out["chart"] = {"type": "bar", "y": [first_metric] if first_metric else []}
        else:
            out["chart"] = {"type": "table"}
    return out


def _err(path: str, message: str) -> dict[str, str]:
    return {"code": "INVALID_VIEW_STATE", "path": path, "message": message}


def _validate_filter(
    flt: Any,
    path: str,
    col_types: dict[str, str],
    errors: list[dict[str, str]],
) -> None:
    if not isinstance(flt, dict):
        errors.append(_err(path, "filter must be an object"))
        return
    col = flt.get("col")
    op = flt.get("op")
    if not isinstance(col, str) or col not in col_types:
        errors.append(_err(f"{path}.col", f"unknown column: {col!r}"))
    elif col_types[col] == "OTHER":
        errors.append(_err(f"{path}.col", f"column {col!r} of type OTHER cannot be filtered"))
    if op not in FILTER_OPS:
        errors.append(_err(f"{path}.op", f"unsupported filter op: {op!r}"))
        return
    if op in {"is_null", "not_null"}:
        return
    values = flt.get("values")
    if op == "between":
        if not isinstance(values, list) or len(values) != 2:
            errors.append(_err(f"{path}.values", "between requires a 2-element list"))
    elif op in {"in", "not_in"}:
        if not isinstance(values, list) or len(values) == 0:
            errors.append(_err(f"{path}.values", f"{op} requires a non-empty list"))
    else:
        if isinstance(values, list):
            if len(values) != 1:
                errors.append(_err(f"{path}.values", f"{op} requires exactly 1 value"))
        elif "value" not in flt:
            errors.append(_err(f"{path}.values", f"{op} requires values (or value)"))


def validate(
    vs: dict[str, Any],
    schema: list[dict[str, str]] | dict[str, str],
    max_rows: int = 10000,
) -> list[dict[str, str]]:
    """Validate a view_state against a source schema. Returns list of INVALID_VIEW_STATE errors."""
    errors: list[dict[str, str]] = []
    if not isinstance(vs, dict):
        return [_err("$", "view_state must be a JSON object")]

    col_types = _schema_map(schema)

    if vs.get("v", 1) != 1:
        errors.append(_err("v", "only view_state v=1 is supported"))

    source = vs.get("source")
    if not isinstance(source, str) or not source:
        errors.append(_err("source", "source alias is required"))

    # filters
    filters = vs.get("filters") or []
    if not isinstance(filters, list):
        errors.append(_err("filters", "filters must be a list"))
    else:
        if len(filters) > MAX_FILTERS:
            errors.append(_err("filters", f"at most {MAX_FILTERS} filters allowed"))
        for i, flt in enumerate(filters):
            _validate_filter(flt, f"filters[{i}]", col_types, errors)

    # date_range
    dr = vs.get("date_range")
    if dr is not None:
        if not isinstance(dr, dict):
            errors.append(_err("date_range", "date_range must be an object"))
        else:
            dcol = dr.get("col")
            if dcol not in col_types:
                errors.append(_err("date_range.col", f"unknown column: {dcol!r}"))
            elif col_types[dcol] not in DATE_TYPES:
                errors.append(
                    _err("date_range.col", f"date_range column {dcol!r} must be DATE or TIMESTAMP")
                )
            if not dr.get("start") or not dr.get("end"):
                errors.append(_err("date_range", "date_range requires start and end"))

    # by
    by_list = vs.get("by") or []
    by_aliases: list[str] = []
    if not isinstance(by_list, list):
        errors.append(_err("by", "by must be a list"))
    else:
        if len(by_list) > MAX_BY:
            errors.append(_err("by", f"at most {MAX_BY} group-by keys allowed"))
        for i, item in enumerate(by_list):
            if isinstance(item, str):
                if item not in col_types:
                    errors.append(_err(f"by[{i}]", f"unknown column: {item!r}"))
                by_aliases.append(item)
            elif isinstance(item, dict):
                col = item.get("col")
                bucket = item.get("bucket")
                if col not in col_types:
                    errors.append(_err(f"by[{i}].col", f"unknown column: {col!r}"))
                elif bucket and col_types[col] not in DATE_TYPES:
                    errors.append(
                        _err(f"by[{i}].col", f"bucketed column {col!r} must be DATE or TIMESTAMP")
                    )
                if bucket is not None and bucket not in DATE_BUCKETS:
                    errors.append(_err(f"by[{i}].bucket", f"invalid bucket: {bucket!r}"))
                by_aliases.append(_by_alias(item))
            else:
                errors.append(_err(f"by[{i}]", "by entry must be column name or {col, bucket}"))

    # series
    series = vs.get("series")
    if series is not None:
        if not isinstance(series, str) or series not in col_types:
            errors.append(_err("series", f"unknown series column: {series!r}"))

    # metrics vs detail columns
    metrics = vs.get("metrics") or []
    columns = vs.get("columns") or []
    metric_ids: list[str] = []

    if not isinstance(metrics, list):
        errors.append(_err("metrics", "metrics must be a list"))
    else:
        if len(metrics) > MAX_METRICS:
            errors.append(_err("metrics", f"at most {MAX_METRICS} metrics allowed"))
        seen_ids: set[str] = set()
        for i, m in enumerate(metrics):
            mpath = f"metrics[{i}]"
            if not isinstance(m, dict):
                errors.append(_err(mpath, "metric must be an object"))
                continue
            mid = m.get("id")
            if not isinstance(mid, str) or not METRIC_ID_RE.match(mid):
                errors.append(_err(f"{mpath}.id", f"invalid metric id: {mid!r}"))
            elif mid in seen_ids:
                errors.append(_err(f"{mpath}.id", f"duplicate metric id: {mid!r}"))
            else:
                seen_ids.add(mid)
                metric_ids.append(mid)

            fn = m.get("fn")
            if fn not in METRIC_FNS:
                errors.append(_err(f"{mpath}.fn", f"unsupported metric fn: {fn!r}"))
                continue

            col = m.get("col")
            if fn in {"count", "rate"}:
                if col is not None and col not in col_types:
                    errors.append(_err(f"{mpath}.col", f"unknown column: {col!r}"))
            else:
                if not isinstance(col, str) or col not in col_types:
                    errors.append(_err(f"{mpath}.col", f"unknown column: {col!r}"))
                elif fn in NUMERIC_FNS and col_types[col] not in NUMERIC_TYPES:
                    errors.append(
                        _err(
                            f"{mpath}.col",
                            f"numeric fn {fn!r} cannot be applied to {col_types[col]} column {col!r}",
                        )
                    )

            if fn == "quantile":
                q = m.get("q")
                if not isinstance(q, (int, float)) or isinstance(q, bool) or not (0 < q < 1):
                    errors.append(_err(f"{mpath}.q", "quantile requires 0 < q < 1"))

            if fn == "rate":
                if "where" not in m or not isinstance(m["where"], dict):
                    errors.append(_err(f"{mpath}.where", "rate metric requires a where filter"))
                else:
                    _validate_filter(m["where"], f"{mpath}.where", col_types, errors)
            elif "where" in m and m["where"] is not None:
                _validate_filter(m["where"], f"{mpath}.where", col_types, errors)

    if not isinstance(columns, list):
        errors.append(_err("columns", "columns must be a list"))
    else:
        if len(columns) > MAX_COLUMNS:
            errors.append(_err("columns", f"at most {MAX_COLUMNS} columns allowed"))
        for i, c in enumerate(columns):
            if not isinstance(c, str) or c not in col_types:
                errors.append(_err(f"columns[{i}]", f"unknown column: {c!r}"))

    if len(metrics) == 0 and len(columns) == 0:
        errors.append(_err("metrics", "provide at least one metric or detail columns"))

    # having
    having = vs.get("having") or []
    if not isinstance(having, list):
        errors.append(_err("having", "having must be a list"))
    else:
        for i, h in enumerate(having):
            hpath = f"having[{i}]"
            if not isinstance(h, dict):
                errors.append(_err(hpath, "having entry must be an object"))
                continue
            if h.get("metric") not in metric_ids:
                errors.append(_err(f"{hpath}.metric", f"unknown metric: {h.get('metric')!r}"))
            if h.get("op") not in HAVING_OPS:
                errors.append(_err(f"{hpath}.op", f"unsupported having op: {h.get('op')!r}"))
            if not isinstance(h.get("value"), (int, float)) or isinstance(h.get("value"), bool):
                errors.append(_err(f"{hpath}.value", "having value must be numeric"))

    # sort
    valid_sort_keys = set(by_aliases) | set(metric_ids) | set(columns)
    if series:
        valid_sort_keys.add(series)
    sort_list = vs.get("sort") or []
    if not isinstance(sort_list, list):
        errors.append(_err("sort", "sort must be a list"))
    else:
        for i, s in enumerate(sort_list):
            spath = f"sort[{i}]"
            if not isinstance(s, dict):
                errors.append(_err(spath, "sort entry must be an object"))
                continue
            key = s.get("metric") or s.get("col")
            if key not in valid_sort_keys:
                errors.append(_err(f"{spath}.metric", f"unknown sort key: {key!r}"))
            direction = s.get("dir", "asc")
            if direction not in {"asc", "desc"}:
                errors.append(_err(f"{spath}.dir", f"invalid sort dir: {direction!r}"))

    # limit
    limit = vs.get("limit", DEFAULT_LIMIT)
    if not isinstance(limit, int) or isinstance(limit, bool) or not (1 <= limit <= max_rows):
        errors.append(_err("limit", f"limit must be an integer between 1 and {max_rows}"))

    # chart
    chart = vs.get("chart")
    if chart is not None:
        if not isinstance(chart, dict):
            errors.append(_err("chart", "chart must be an object"))
        else:
            ctype = chart.get("type")
            if ctype not in CHART_TYPES:
                errors.append(_err("chart.type", f"unsupported chart type: {ctype!r}"))
            elif ctype == "hist":
                hcol = chart.get("col")
                if hcol not in col_types or col_types[hcol] not in NUMERIC_TYPES:
                    errors.append(_err("chart.col", "hist requires a numeric chart.col"))
                scale = chart.get("scale", "linear")
                if scale not in {"linear", "sym_log_2"}:
                    errors.append(_err("chart.scale", f"invalid hist scale: {scale!r}"))
                if scale == "linear":
                    bw = chart.get("bucket_width")
                    if not isinstance(bw, (int, float)) or isinstance(bw, bool) or bw <= 0:
                        errors.append(_err("chart.bucket_width", "linear hist requires bucket_width > 0"))
            elif ctype == "scatter":
                if chart.get("x") not in metric_ids:
                    errors.append(_err("chart.x", "scatter requires chart.x metric id"))
                y = chart.get("y")
                if not isinstance(y, list) or not y or y[0] not in metric_ids:
                    errors.append(_err("chart.y", "scatter requires chart.y[0] metric id"))
            elif ctype == "heatmap":
                has_two_keys = len(by_aliases) >= 2 or (len(by_aliases) >= 1 and bool(series))
                if not has_two_keys:
                    errors.append(_err("chart", "heatmap requires 2 keys: by[0] x (by[1] or series)"))

    return errors


def _filter_to_sql(flt: dict[str, Any]) -> str:
    col = quote_ident(flt["col"])
    op = flt["op"]
    if op == "is_null":
        return f"{col} IS NULL"
    if op == "not_null":
        return f"{col} IS NOT NULL"
    values = flt.get("values")
    if values is None and "value" in flt:
        values = [flt["value"]]
    if op == "in":
        inner = ", ".join(quote_literal(v) for v in values)
        return f"{col} IN ({inner})"
    if op == "not_in":
        inner = ", ".join(quote_literal(v) for v in values)
        return f"{col} NOT IN ({inner})"
    if op == "between":
        return f"{col} BETWEEN {quote_literal(values[0])} AND {quote_literal(values[1])}"
    if op == "like":
        return f"{col} LIKE {quote_literal(values[0])}"
    op_map = {"eq": "=", "ne": "!=", "lt": "<", "le": "<=", "gt": ">", "ge": ">="}
    return f"{col} {op_map[op]} {quote_literal(values[0])}"


def _metric_to_sql(m: dict[str, Any]) -> str:
    fn = m["fn"]
    mid = quote_ident(m["id"])
    col = quote_ident(m["col"]) if m.get("col") else None
    where = m.get("where")
    flt_clause = f" FILTER (WHERE {_filter_to_sql(where)})" if where else ""

    if fn == "count":
        expr = f"COUNT(*){flt_clause}"
    elif fn == "sum":
        if where:
            expr = f"COALESCE(SUM({col}){flt_clause}, 0)"
        else:
            expr = f"SUM({col})"
    elif fn in {"avg", "min", "max"}:
        expr = f"{fn.upper()}({col}){flt_clause}"
    elif fn == "count_distinct":
        expr = f"COUNT(DISTINCT {col}){flt_clause}"
    elif fn == "approx_count_distinct":
        expr = f"APPROX_COUNT_DISTINCT({col}){flt_clause}"
    elif fn == "quantile":
        expr = f"APPROX_QUANTILE({col}, {m['q']}){flt_clause}"
    elif fn == "rate":
        cond = _filter_to_sql(where)
        expr = f"CASE WHEN COUNT(*)=0 THEN NULL ELSE COUNT(*) FILTER (WHERE {cond})*1.0/COUNT(*) END"
    else:
        raise ValueError(f"Unsupported metric fn: {fn}")
    return f"{expr} AS {mid}"


def to_sql(
    vs: dict[str, Any],
    schema: list[dict[str, str]] | dict[str, str],
) -> str:
    """Compile a validated view_state v1 object to deterministic DuckDB SQL."""
    norm = normalize(vs, schema)
    errs = validate(norm, schema)
    if errs:
        raise ValueError(f"Invalid view_state: {errs[0]['path']}: {errs[0]['message']}")

    source = quote_ident(norm["source"])
    metrics = norm["metrics"]
    by_list = norm["by"]
    series = norm.get("series")
    is_detail = len(metrics) == 0

    select_parts: list[str] = []
    group_keys: list[str] = []

    if is_detail:
        for c in norm["columns"]:
            select_parts.append(quote_ident(c))
    else:
        for item in by_list:
            expr, alias = _by_expr(item)
            select_parts.append(expr)
            group_keys.append(quote_ident(alias))
        if series:
            s_ident = quote_ident(series)
            select_parts.append(s_ident)
            group_keys.append(s_ident)
        for m in metrics:
            select_parts.append(_metric_to_sql(m))

    clauses = [f"SELECT {', '.join(select_parts)}", f"FROM {source}"]

    where_parts: list[str] = []
    for flt in norm["filters"]:
        where_parts.append(_filter_to_sql(flt))
    dr = norm.get("date_range")
    if dr:
        dcol = quote_ident(dr["col"])
        where_parts.append(f"{dcol} BETWEEN {quote_literal(dr['start'])} AND {quote_literal(dr['end'])}")
    if where_parts:
        clauses.append("WHERE " + " AND ".join(where_parts))

    if group_keys:
        clauses.append("GROUP BY " + ", ".join(group_keys))

    having_parts: list[str] = []
    for h in norm["having"]:
        having_parts.append(f"{quote_ident(h['metric'])} {h['op']} {quote_literal(h['value'])}")
    if having_parts:
        clauses.append("HAVING " + " AND ".join(having_parts))

    order_parts: list[str] = []
    if norm["sort"]:
        for s in norm["sort"]:
            key = quote_ident(s.get("metric") or s["col"])
            order_parts.append(f"{key} DESC" if s.get("dir") == "desc" else key)
    elif group_keys:
        order_parts = list(group_keys)
    if order_parts:
        clauses.append("ORDER BY " + ", ".join(order_parts))

    clauses.append(f"LIMIT {norm['limit']}")
    return "\n".join(clauses)
