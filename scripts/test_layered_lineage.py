"""Test a 6-layer (Sources + Layers 1..5) lineage DAG against the live Data Studio sidecar."""

from __future__ import annotations

import json
import os
import signal
import time
import urllib.request
from pathlib import Path
from typing import Any

from data_studio import mcp_server

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
STATE_DIR = Path("~/.gemini/antigravity/plugin_data/data-studio").expanduser()
DATA_DIR = Path(__file__).resolve().parent.parent / "examples" / "stress_50"


def restart_sidecar_if_running() -> tuple[str, str]:
    """Restart the sidecar cleanly so it loads the latest service.py + static/index.html."""
    info_path = STATE_DIR / "sidecar.json"
    if info_path.exists():
        try:
            old = json.loads(info_path.read_text(encoding="utf-8"))
            os.kill(int(old["pid"]), signal.SIGTERM)
            time.sleep(0.3)
        except Exception:
            pass
    info = mcp_server.ensure_sidecar(STATE_DIR)
    assert info and info.get("port"), "Failed to start sidecar"
    return f"http://127.0.0.1:{info['port']}", info["token"]


def api_post(base: str, token: str, tool: str, args: dict[str, Any]) -> dict[str, Any]:
    req = urllib.request.Request(
        f"{base}/api/{tool}",
        data=json.dumps(args).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json", "X-DS-Token": token},
    )
    with OPENER.open(req, timeout=30.0) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    assert "error" not in body, f"{tool} error: {body}"
    return body


def api_get(base: str, token: str, path: str) -> dict[str, Any]:
    req = urllib.request.Request(f"{base}{path}", headers={"X-DS-Token": token})
    with OPENER.open(req, timeout=30.0) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    base, token = restart_sidecar_if_running()

    sess = api_post(base, token, "session_open", {"title": "6-Layer Lineage DAG"})
    sid = sess["sid"]

    # Layer 0: 4 Sources (Parquet, CSV, XLSX, DuckDB)
    api_post(base, token, "pin_source", {"session": sid, "path": str(DATA_DIR / "sales.parquet"), "alias": "sales"})
    api_post(base, token, "pin_source", {"session": sid, "path": str(DATA_DIR / "customers.csv"), "alias": "customers"})
    api_post(base, token, "pin_source", {"session": sid, "path": str(DATA_DIR / "targets.xlsx"), "alias": "targets", "sheet": "Q4"})
    api_post(base, token, "pin_source", {"session": sid, "path": str(DATA_DIR / "returns.duckdb"), "alias": "returns", "table": "returns"})

    # Layer 1: 3 Base Queries (parents = sources)
    r1 = api_post(base, token, "query", {
        "session": sid,
        "view_state": {
            "source": "sales",
            "by": ["product"],
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}, {"id": "orders", "fn": "count"}],
            "sort": [{"metric": "rev", "dir": "desc"}],
        },
    })
    r2 = api_post(base, token, "query", {
        "session": sid,
        "view_state": {
            "source": "sales",
            "by": ["region"],
            "series": "channel",
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}, {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}}],
        },
    })
    r3 = api_post(base, token, "query", {
        "session": sid,
        "sql": (
            "SELECT c.tier, COUNT(*) AS ret_cnt, ROUND(SUM(r.restocking_fee), 2) AS fees "
            "FROM sales s JOIN customers c ON s.customer_id = c.customer_id "
            "JOIN returns r ON s.order_id = r.order_id GROUP BY c.tier ORDER BY fees DESC"
        ),
    })

    # Layer 2: Derived Joins & Trends (parents = Layer 1 handles)
    r4 = api_post(base, token, "query", {
        "session": sid,
        "parent_hids": [r1["handle"]],
        "sql": (
            "SELECT s.product, t.owner, ROUND(SUM(s.revenue), 2) AS actual_rev, t.q4_target, "
            "ROUND(SUM(s.revenue)/t.q4_target*100, 1) AS attainment_pct "
            "FROM sales s JOIN targets t ON s.product = t.product "
            "GROUP BY s.product, t.owner, t.q4_target ORDER BY attainment_pct ASC"
        ),
    })
    r5 = api_post(base, token, "query", {
        "session": sid,
        "parent_hids": [r2["handle"]],
        "view_state": {
            "source": "sales",
            "by": [{"col": "dt", "bucket": "week"}],
            "series": "channel",
            "metrics": [{"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}}],
            "chart": {"type": "line", "y": ["refund_rate"]},
        },
    })
    r6 = api_post(base, token, "query", {
        "session": sid,
        "parent_hids": [r2["handle"], r3["handle"]],
        "sql": (
            "SELECT s.region, c.tier, r.reason, COUNT(*) AS n, ROUND(SUM(s.revenue), 2) AS refunded_rev "
            "FROM sales s JOIN customers c ON s.customer_id = c.customer_id "
            "JOIN returns r ON s.order_id = r.order_id "
            "GROUP BY s.region, c.tier, r.reason ORDER BY refunded_rev DESC LIMIT 10"
        ),
    })

    # Layer 3: Deep-Dive & Driver Analysis (parents = Layer 2 handles)
    r7 = api_post(base, token, "query", {
        "session": sid,
        "parent_hids": [r4["handle"]],
        "sql": (
            "SELECT s.product, t.owner, ROUND(SUM(s.revenue) - t.q4_target, 2) AS gap_to_target "
            "FROM sales s JOIN targets t ON s.product = t.product "
            "GROUP BY s.product, t.owner, t.q4_target "
            "HAVING SUM(s.revenue) < t.q4_target ORDER BY gap_to_target ASC"
        ),
    })
    r8 = api_post(base, token, "find_drivers", {
        "session": sid,
        "parent_hids": [r5["handle"], r6["handle"]],
        "source": "sales",
        "target": {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}},
        "dimensions": ["region", "channel", "product"],
        "compare": {
            "baseline": [{"col": "dt", "op": "between", "values": ["2026-10-01", "2026-10-31"]}],
            "test": [{"col": "dt", "op": "between", "values": ["2026-12-01", "2026-12-31"]}],
        },
        "depth": 2,
        "top_k": 5,
    })

    # Layer 4: Root-Cause Confirmation Slice (converging parents = r7 + r8)
    r9 = api_post(base, token, "query", {
        "session": sid,
        "parent_hids": [r7["handle"], r8["handle"]],
        "view_state": {
            "source": "sales",
            "filters": [
                {"col": "channel", "op": "eq", "values": ["web"]},
                {"col": "region", "op": "in", "values": ["CA", "US"]},
            ],
            "date_range": {"col": "dt", "start": "2026-12-01", "end": "2026-12-31"},
            "by": ["region", "product"],
            "metrics": [
                {"id": "orders", "fn": "count"},
                {"id": "rev", "fn": "sum", "col": "revenue"},
                {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}},
            ],
            "sort": [{"metric": "refund_rate", "dir": "desc"}],
        },
    })

    # Layer 5: Terminal Exports (parents = r9)
    r10 = api_post(base, token, "export", {"session": sid, "handle": r9["handle"], "format": "csv"})
    r11 = api_post(base, token, "export", {"session": sid, "handle": r9["handle"], "format": "markdown"})

    # Verify full lineage graph via GET /api/state
    state = api_get(base, token, f"/api/state?sid={sid}")
    hmap = {h["hid"]: h for h in state["handles"]}

    def depth(hid: str) -> int:
        ps = [p for p in hmap[hid]["parent_hids"] if p in hmap]
        return 1 + max((depth(p) for p in ps), default=0)

    layer_map = {hid: depth(hid) for hid in hmap}
    max_depth = max(layer_map.values())
    assert max_depth == 5, f"Expected 5 handle layers (+ layer 0 sources = 6 layers), got {max_depth}: {layer_map}"

    # Verify diamond convergence at r6 and r9
    assert set(hmap[r6["handle"]]["parent_hids"]) == {r2["handle"], r3["handle"]}
    assert set(hmap[r9["handle"]]["parent_hids"]) == {r7["handle"], r8["handle"]}
    assert hmap[r10["handle"]]["kind"] == "export" and hmap[r10["handle"]]["parent_hids"] == [r9["handle"]]
    assert hmap[r11["handle"]]["kind"] == "export" and hmap[r11["handle"]]["parent_hids"] == [r9["handle"]]

    print(json.dumps({
        "session_id": sid,
        "total_layers_including_sources": max_depth + 1,
        "source_count": len(state["sources"]),
        "handle_count": len(state["handles"]),
        "layers": layer_map,
        "top_root_cause_row": r9["preview_rows"][0],
        "r9_engine": r9["engine_badge"],
        "exports": [r10["path"], r11["path"]],
    }, indent=2))


if __name__ == "__main__":
    main()
