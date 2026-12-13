"""Integration tests: sidecar HTTP server on ephemeral port + stdio MCP JSON-RPC round-trip."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import urllib.request
from pathlib import Path

from data_studio import sidecar_server

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def test_sidecar_http_round_trip(state_dir: Path, data_dir: Path) -> None:
    srv = sidecar_server.create_server(state_dir=state_dir, port=0)
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        with _OPENER.open(f"{base}/api/health", timeout=2.0) as r:
            assert json.loads(r.read())["ok"] is True

        # Pin parquet over HTTP with X-DS-Token
        req = urllib.request.Request(
            f"{base}/api/pin_source",
            data=json.dumps({"path": str(data_dir / "sales.parquet")}).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json", "X-DS-Token": srv.token},
        )
        with _OPENER.open(req, timeout=5.0) as r:
            pin_res = json.loads(r.read())
        assert pin_res["alias"] == "sales"
        assert pin_res["row_count"] == 8

        # Query over HTTP
        q_body = {
            "view_state": {
                "source": "sales",
                "by": ["product"],
                "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
                "sort": [{"metric": "rev", "dir": "desc"}],
                "limit": 10,
            }
        }
        req_q = urllib.request.Request(
            f"{base}/api/query",
            data=json.dumps(q_body).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json", "X-DS-Token": srv.token},
        )
        with _OPENER.open(req_q, timeout=5.0) as r:
            q_res = json.loads(r.read())
        assert q_res["handle"] == "r1"
        assert q_res["preview_rows"][0]["product"] == "Pixel 10"
        assert q_res["cite_example"].startswith("[r1#row1.")

        # GET / serves live 3-panel UI with injected token
        with _OPENER.open(f"{base}/", timeout=2.0) as r:
            html = r.read().decode("utf-8")
        assert srv.token in html
        assert 'data-panel="sources"' in html
        assert 'data-panel="flow"' in html
        assert 'data-panel="data"' in html

        # GET /api/state
        req_s = urllib.request.Request(
            f"{base}/api/state",
            headers={"X-DS-Token": srv.token},
        )
        with _OPENER.open(req_s, timeout=5.0) as r:
            st = json.loads(r.read())
        assert len(st["sources"]) == 1
        assert len(st["handles"]) == 1
    finally:
        srv.shutdown()
        srv.service.close()
        srv.server_close()


def test_mcp_stdio_round_trip_and_autostart(state_dir: Path, data_dir: Path) -> None:
    env = dict(os.environ)
    env["DATA_STUDIO_STATE_DIR"] = str(state_dir)

    proc = subprocess.Popen(
        [sys.executable, "-B", "-m", "data_studio.mcp_server"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        def rpc(obj: dict) -> dict:
            assert proc.stdin and proc.stdout
            proc.stdin.write(json.dumps(obj) + "\n")
            proc.stdin.flush()
            line = proc.stdout.readline()
            assert line, f"Empty stdout; stderr={proc.stderr.read() if proc.stderr else ''}"
            return json.loads(line)

        init = rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        assert init["result"]["protocolVersion"] == "2024-11-05"

        tl = rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        names = {t["name"] for t in tl["result"]["tools"]}
        assert {"pin_source", "query", "read_handle", "find_drivers", "export", "render_insight"} <= names

        pin = rpc(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "pin_source", "arguments": {"path": str(data_dir / "sales.parquet")}},
            }
        )
        assert pin["result"]["isError"] is False
        pin_payload = json.loads(pin["result"]["content"][0]["text"])
        assert pin_payload["alias"] == "sales"

        q = rpc(
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "query",
                    "arguments": {
                        "view_state": {
                            "source": "sales",
                            "by": ["product"],
                            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
                            "sort": [{"metric": "rev", "dir": "desc"}],
                            "limit": 10,
                        }
                    },
                },
            }
        )
        assert q["result"]["isError"] is False
        q_payload = json.loads(q["result"]["content"][0]["text"])
        assert q_payload["handle"] == "r1"
        assert q_payload["preview_rows"][0]["rev"] == 3100.0
    finally:
        proc.terminate()
        proc.wait(timeout=5)
        # Clean up autostarted sidecar process
        info_file = state_dir / "sidecar.json"
        if info_file.exists():
            try:
                pid = json.loads(info_file.read_text())["pid"]
                os.kill(pid, 15)
            except Exception:
                pass
