"""Stdlib-only stdio JSON-RPC 2.0 MCP server (protocol 2024-11-05) forwarding to the sidecar.

CRITICAL: This module NEVER imports duckdb. One process (the sidecar) owns DuckDB.
"""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = "2024-11-05"

TOOLS: list[dict[str, Any]] = [
    {
        "name": "pin_source",
        "description": "Pin a local Parquet, CSV/TSV, JSON/JSONL, Excel (.xlsx), or DuckDB (.duckdb) file into the session.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "alias": {"type": "string"},
                "mode": {"type": "string", "enum": ["auto", "view", "table"]},
                "sheet": {"type": "string"},
                "table": {"type": "string"},
                "csv_options": {"type": "object"},
                "session": {"type": "string"},
            },
            "required": ["path"],
        },
    },
    {
        "name": "list_sources",
        "description": "List all pinned sources in the session with schema and staleness status.",
        "inputSchema": {"type": "object", "properties": {"session": {"type": "string"}}},
    },
    {
        "name": "unpin_source",
        "description": "Unpin a source alias and drop its view/materialized table.",
        "inputSchema": {
            "type": "object",
            "properties": {"alias": {"type": "string"}, "session": {"type": "string"}},
            "required": ["alias"],
        },
    },
    {
        "name": "query",
        "description": "Execute a structured view_state v1 query (preferred) or safe SELECT SQL and return a citable handle rN.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "view_state": {"type": "object"},
                "sql": {"type": "string"},
                "max_rows": {"type": "integer"},
                "timeout_s": {"type": "number"},
                "parent_hids": {"type": "array", "items": {"type": "string"}},
                "session": {"type": "string"},
            },
        },
    },
    {
        "name": "read_handle",
        "description": "Read paginated rows or a selector (count, rowN.col, sum|mean|min|max(col)) from an existing handle.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "handle": {"type": "string"},
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
                "selector": {"type": "string"},
                "session": {"type": "string"},
            },
            "required": ["handle"],
        },
    },
    {
        "name": "find_drivers",
        "description": "SQL-only segment driver analysis (GROUPING SETS single population or Oaxaca mix/rate compare mode).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "target": {"type": "object"},
                "dimensions": {"type": "array", "items": {"type": "string"}},
                "filters": {"type": "array", "items": {"type": "object"}},
                "compare": {"type": "object"},
                "depth": {"type": "integer"},
                "min_share": {"type": "number"},
                "top_k": {"type": "integer"},
                "parent_hids": {"type": "array", "items": {"type": "string"}},
                "session": {"type": "string"},
            },
            "required": ["source", "target"],
        },
    },
    {
        "name": "export",
        "description": "Export a handle to csv, parquet, json, or markdown without overwriting existing files.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "handle": {"type": "string"},
                "format": {"type": "string", "enum": ["csv", "parquet", "json", "markdown"]},
                "dest": {"type": "string"},
                "session": {"type": "string"},
            },
            "required": ["handle", "format"],
        },
    },
    {
        "name": "render_insight",
        "description": "Render markdown templates with {{rN#row1.col:fmt}} and {{table:rN:cols=a,b:limit=20}} filled from handle files.",
        "inputSchema": {
            "type": "object",
            "properties": {"template": {"type": "string"}, "session": {"type": "string"}},
            "required": ["template"],
        },
    },
    {
        "name": "session_open",
        "description": "Create and switch to a new Data Studio session.",
        "inputSchema": {"type": "object", "properties": {"title": {"type": "string"}}},
    },
    {
        "name": "session_list",
        "description": "List Data Studio sessions.",
        "inputSchema": {"type": "object", "properties": {"include_archived": {"type": "boolean"}}},
    },
    {
        "name": "session_use",
        "description": "Switch the active session for this conversation.",
        "inputSchema": {
            "type": "object",
            "properties": {"sid": {"type": "string"}},
            "required": ["sid"],
        },
    },
    {
        "name": "session_archive",
        "description": "Archive a session.",
        "inputSchema": {"type": "object", "properties": {"sid": {"type": "string"}}},
    },
    {
        "name": "session_delete",
        "description": "Delete a session and its materialized tables/results.",
        "inputSchema": {
            "type": "object",
            "properties": {"sid": {"type": "string"}},
            "required": ["sid"],
        },
    },
    {
        "name": "session_export",
        "description": "Export a session metadata + handle parquet files + source paths as a .zip.",
        "inputSchema": {
            "type": "object",
            "properties": {"sid": {"type": "string"}, "path": {"type": "string"}},
        },
    },
    {
        "name": "session_import",
        "description": "Import a session .zip archive.",
        "inputSchema": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        },
    },
]


def _state_dir() -> Path:
    if os.environ.get("DATA_STUDIO_STATE_DIR"):
        p = Path(os.environ["DATA_STUDIO_STATE_DIR"]).expanduser().resolve()
    elif os.environ.get("PLUGIN_DATA"):
        p = Path(os.environ["PLUGIN_DATA"]).expanduser().resolve()
    else:
        p = Path("~/Library/Application Support/data_studio").expanduser().resolve()
    p.mkdir(parents=True, exist_ok=True)
    return p


def _read_sidecar_info(state_dir: Path) -> dict[str, Any] | None:
    p = state_dir / "sidecar.json"
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


_LOCAL_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _health_ok(info: dict[str, Any] | None) -> bool:
    if not info or not info.get("port"):
        return False
    url = f"http://127.0.0.1:{info['port']}/api/health"
    try:
        with _LOCAL_OPENER.open(url, timeout=1.0) as resp:
            return resp.status == 200
    except Exception:
        return False


def ensure_sidecar(state_dir: Path) -> dict[str, Any]:
    info = _read_sidecar_info(state_dir)
    if _health_ok(info):
        return info  # type: ignore[return-value]

    lock_path = state_dir / "sidecar.lock"
    with lock_path.open("a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            info = _read_sidecar_info(state_dir)
            if _health_ok(info):
                return info  # type: ignore[return-value]

            log_path = state_dir / "sidecar.log"
            env = dict(os.environ)
            env["DATA_STUDIO_STATE_DIR"] = str(state_dir)
            with log_path.open("ab") as logf:
                subprocess.Popen(
                    [sys.executable, "-B", "-m", "data_studio.sidecar_server"],
                    stdin=subprocess.DEVNULL,
                    stdout=logf,
                    stderr=logf,
                    start_new_session=True,
                    env=env,
                )

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                info = _read_sidecar_info(state_dir)
                if _health_ok(info):
                    return info  # type: ignore[return-value]
                time.sleep(0.08)
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    return {}


def call_sidecar_tool(tool_name: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    state_dir = _state_dir()
    info = ensure_sidecar(state_dir)
    if not info:
        return (
            {"error": {"code": "SIDECAR_UNAVAILABLE", "message": "Could not start or reach sidecar"}},
            True,
        )

    url = f"http://127.0.0.1:{info['port']}/api/{tool_name}"
    body = json.dumps(arguments).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "X-DS-Token": str(info.get("token", "")),
        },
    )
    try:
        with _LOCAL_OPENER.open(req, timeout=120.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data, False
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return json.loads(raw), True
        except Exception:
            return {"error": {"code": "ENGINE_ERROR", "message": raw or str(exc)}}, True
    except Exception as exc:
        return {"error": {"code": "SIDECAR_UNAVAILABLE", "message": str(exc)}}, True


def handle_rpc(msg: dict[str, Any]) -> dict[str, Any] | None:
    req_id = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "data_studio", "version": "0.1.0"},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        name = params.get("name", "")
        arguments = params.get("arguments") or {}
        payload, is_err = call_sidecar_tool(name, arguments)
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": json.dumps(payload, indent=2, default=str)}],
                "isError": is_err,
            },
        }

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def main() -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        resp = handle_rpc(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, default=str) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
