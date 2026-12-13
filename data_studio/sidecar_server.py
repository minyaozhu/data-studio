"""Stdlib ThreadingHTTPServer sidecar: /api/*, SSE /api/events, and static/index.html."""

from __future__ import annotations

import json
import os
import queue
import secrets
import signal
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .paths import DataStudioError
from .service import DataStudioService

STATIC_DIR = Path(__file__).parent / "static"


class SidecarHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        service: DataStudioService,
        token: str,
    ) -> None:
        self.service = service
        self.token = token
        super().__init__(server_address, SidecarHandler)


class SidecarHandler(BaseHTTPRequestHandler):
    server: SidecarHTTPServer  # type: ignore[assignment]

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress default stderr noise; write minimal log if needed
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _check_token(self, query_params: dict[str, list[str]] | None = None) -> bool:
        for hdr_name in ("X-DS-Token", "X-Sidecar-Token"):
            hdr = self.headers.get(hdr_name)
            if hdr and secrets.compare_digest(hdr, self.server.token):
                return True
        if query_params and "token" in query_params:
            if secrets.compare_digest(query_params["token"][0], self.server.token):
                return True
        return False

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        qparams = parse_qs(parsed.query)

        if parsed.path in {"/api/health", "/health"}:
            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "pid": os.getpid(), "port": self.server.server_port},
            )
            return

        if parsed.path in {"/", "/index.html"}:
            html_path = STATIC_DIR / "index.html"
            if html_path.exists():
                html = html_path.read_text(encoding="utf-8")
            else:
                html = "<!doctype html><html><body><h1>Data Studio Sidecar</h1></body></html>"
            # Inject auth token cleanly for the side pane
            inject = f"<script>window.__DS_TOKEN__ = {json.dumps(self.server.token)};</script>"
            if "</head>" in html:
                html = html.replace("</head>", inject + "\n</head>", 1)
            else:
                html = inject + html
            body = html.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/state":
            if not self._check_token(qparams):
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": {"code": "UNAUTHORIZED", "message": "Invalid X-DS-Token"}})
                return
            sid = qparams.get("sid", [None])[0]
            try:
                self._send_json(HTTPStatus.OK, self.server.service.get_state(sid))
            except DataStudioError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())
            return

        if parsed.path == "/api/events":
            if not self._check_token(qparams):
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": {"code": "UNAUTHORIZED", "message": "Invalid X-DS-Token"}})
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            sub = self.server.service.events.subscribe()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while True:
                    try:
                        msg = sub.get(timeout=15.0)
                        frame = (
                            f"event: {msg['event']}\n"
                            f"data: {json.dumps(msg['data'], default=str)}\n\n"
                        ).encode()
                        self.wfile.write(frame)
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                self.server.service.events.unsubscribe(sub)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": {"code": "NOT_FOUND", "message": parsed.path}})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if not parsed.path.startswith("/api/"):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": {"code": "NOT_FOUND", "message": parsed.path}})
            return
        if not self._check_token():
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": {"code": "UNAUTHORIZED", "message": "Invalid X-DS-Token"}})
            return

        tool_name = parsed.path[len("/api/") :]
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            args = json.loads(raw.decode("utf-8")) if raw else {}
            if not isinstance(args, dict):
                raise DataStudioError("INVALID_VIEW_STATE", "Request body must be a JSON object")
            res = self.server.service.dispatch(tool_name, args)
            self._send_json(HTTPStatus.OK, res)
        except DataStudioError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())
        except json.JSONDecodeError as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": {"code": "INVALID_VIEW_STATE", "message": f"Invalid JSON: {exc}"}},
            )
        except Exception as exc:
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": {"code": "ENGINE_ERROR", "message": str(exc)}},
            )


def write_sidecar_info(state_dir: Path, port: int, token: str) -> Path:
    info_path = state_dir / "sidecar.json"
    tmp_path = state_dir / f"sidecar.json.{os.getpid()}.tmp"
    payload = json.dumps({"port": port, "pid": os.getpid(), "token": token})
    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, payload.encode("utf-8"))
    finally:
        os.close(fd)
    os.chmod(tmp_path, 0o600)
    os.replace(tmp_path, info_path)
    return info_path


def create_server(
    state_dir: str | Path | None = None,
    port: int | None = None,
    token: str | None = None,
) -> SidecarHTTPServer:
    svc = DataStudioService(state_dir=state_dir)
    if port is None:
        env_port = os.environ.get("ANTIGRAVITY_SIDECAR_WEB_PORT", "").strip()
        port = int(env_port) if env_port.isdigit() else 0
    tok = token or os.environ.get("ANTIGRAVITY_SIDECAR_UI_TOKEN") or secrets.token_hex(24)
    srv = SidecarHTTPServer(("127.0.0.1", port), svc, tok)
    write_sidecar_info(svc.state_dir, srv.server_port, tok)
    return srv


def main() -> None:
    srv = create_server()

    def _shutdown(_sig: int, _frame: Any) -> None:
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        srv.serve_forever(poll_interval=0.5)
    finally:
        srv.service.close()
        srv.server_close()


if __name__ == "__main__":
    main()
