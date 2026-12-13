"""Free-form SQL AST guard using DuckDB's json_serialize_sql + keyword defense-in-depth."""

from __future__ import annotations

import json
import re
from typing import Any

import duckdb

from .paths import DataStudioError

FORBIDDEN_KEYWORDS_RE = re.compile(
    r"\b(ATTACH|DETACH|COPY|INSTALL|LOAD|PRAGMA|SET|EXPORT|IMPORT|CALL|CREATE|DROP|ALTER|INSERT|UPDATE|DELETE|TRUNCATE)\b",
    re.IGNORECASE,
)


def _walk_ast(node: Any, base_tables: set[str], ctes: set[str], table_fns: set[str]) -> None:
    if isinstance(node, dict):
        # Collect CTE names
        cte_map = node.get("cte_map")
        if isinstance(cte_map, dict):
            entries = cte_map.get("map")
            if isinstance(entries, list):
                for entry in entries:
                    if isinstance(entry, dict) and isinstance(entry.get("key"), str):
                        ctes.add(entry["key"].lower())

        ntype = node.get("type")
        if ntype == "BASE_TABLE":
            tname = node.get("table_name")
            if isinstance(tname, str) and tname:
                base_tables.add(tname.lower())
        elif ntype == "TABLE_FUNCTION":
            fn_node = node.get("function")
            fn_name = "table_function"
            if isinstance(fn_node, dict) and isinstance(fn_node.get("function_name"), str):
                fn_name = fn_node["function_name"]
            table_fns.add(fn_name)

        for v in node.values():
            _walk_ast(v, base_tables, ctes, table_fns)
    elif isinstance(node, list):
        for item in node:
            _walk_ast(item, base_tables, ctes, table_fns)


def _strip_string_literals_and_comments(sql: str) -> str:
    # Remove single-quoted strings and SQL comments before keyword check
    cleaned = re.sub(r"--[^\n]*", " ", sql)
    cleaned = re.sub(r"/\*.*?\*/", " ", cleaned, flags=re.DOTALL)
    cleaned = re.sub(r"'(?:''|[^'])*'", "''", cleaned)
    return cleaned


def validate_sql(sql: str, pinned_aliases: set[str]) -> list[str]:
    """Validate free-form SQL and return referenced pinned source aliases.

    Raises DataStudioError('SQL_NOT_ALLOWED', ...) on any violation.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise DataStudioError("SQL_NOT_ALLOWED", "SQL query must be a non-empty string")

    stripped = _strip_string_literals_and_comments(sql)
    m_kw = FORBIDDEN_KEYWORDS_RE.search(stripped)
    if m_kw:
        raise DataStudioError(
            "SQL_NOT_ALLOWED",
            f"Keyword {m_kw.group(1).upper()} is not permitted in free-form SQL",
        )

    con = duckdb.connect(":memory:")
    try:
        raw_json = con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0]
    except duckdb.Error as exc:
        raise DataStudioError("SQL_NOT_ALLOWED", f"SQL parse failed: {exc}") from exc
    finally:
        con.close()

    parsed = json.loads(raw_json)
    if parsed.get("error"):
        raise DataStudioError(
            "SQL_NOT_ALLOWED",
            f"SQL parse error: {parsed.get('error_message', 'invalid SQL')}",
        )

    statements = parsed.get("statements") or []
    if len(statements) != 1:
        raise DataStudioError("SQL_NOT_ALLOWED", "Only a single SELECT statement is allowed")

    stmt = statements[0]
    node = stmt.get("node") or {}
    if node.get("type") not in {"SELECT_NODE", "SET_OPERATION_NODE", "CTE_NODE"}:
        raise DataStudioError(
            "SQL_NOT_ALLOWED",
            f"Only SELECT statements are allowed (got {node.get('type')})",
        )

    base_tables: set[str] = set()
    ctes: set[str] = set()
    table_fns: set[str] = set()
    _walk_ast(stmt, base_tables, ctes, table_fns)

    if table_fns:
        fn_list = ", ".join(sorted(table_fns))
        raise DataStudioError(
            "SQL_NOT_ALLOWED",
            f"table function {fn_list}() not permitted; pin the file with pin_source first",
        )

    lower_to_actual = {a.lower(): a for a in pinned_aliases}
    referenced: list[str] = []
    for tbl in sorted(base_tables):
        if tbl in ctes:
            continue
        if tbl not in lower_to_actual:
            raise DataStudioError(
                "SQL_NOT_ALLOWED",
                f"Table {tbl!r} is not pinned in this session; call pin_source first",
            )
        referenced.append(lower_to_actual[tbl])

    return referenced
