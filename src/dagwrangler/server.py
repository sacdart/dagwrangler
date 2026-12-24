"""Standalone stdlib HTTP workbench server for non-notebook IDEs and terminals."""

from __future__ import annotations

import json
import threading
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self

from dagwrangler.audit import PipelineAuditReport
from dagwrangler.compiler import TargetName
from dagwrangler.spec import PipelineSpec
from dagwrangler.widget.session import OutputFormat, WorkbenchSession

STATIC_DIR = Path(__file__).resolve().parent / "static"

_INDEX_HTML = """<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>dagwrangler Workbench</title>
    <link rel="stylesheet" href="/static/widget.css" />
    <style>
      html, body, #root {
        margin: 0;
        padding: 0;
        height: 100%;
        width: 100%;
      }
      body {
        font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont,
          "Segoe UI", sans-serif;
      }
    </style>
  </head>
  <body>
    <div id="root"></div>
    <script type="module">
      import { mountStandalone } from "/static/widget.js";
      mountStandalone(document.getElementById("root"), { baseUrl: "" });
    </script>
  </body>
</html>
"""


def _make_handler(
    session: WorkbenchSession,
    lock: threading.Lock,
) -> type[BaseHTTPRequestHandler]:
    class WorkbenchRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Keep terminal/notebook output clean during interactive use.
            return

        def _send_bytes(
            self,
            body: bytes,
            *,
            content_type: str,
            status: HTTPStatus = HTTPStatus.OK,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, payload: dict[str, Any], status: HTTPStatus = HTTPStatus.OK) -> None:
            raw = json.dumps(payload, allow_nan=False).encode("utf-8")
            self._send_bytes(raw, content_type="application/json; charset=utf-8", status=status)

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path in ("/", "/index.html"):
                self._send_bytes(
                    _INDEX_HTML.encode("utf-8"),
                    content_type="text/html; charset=utf-8",
                )
                return

            if path == "/api/health":
                self._send_json({"status": "ok"})
                return

            if path == "/api/state":
                with lock:
                    state = session.snapshot()
                self._send_json({"ok": True, "state": state})
                return

            if path in ("/static/widget.js", "/static/widget.css"):
                asset_name = path.rsplit("/", 1)[-1]
                asset_path = STATIC_DIR / asset_name
                if not asset_path.is_file():
                    self._send_json(
                        {"ok": False, "error": f"Missing built asset: {asset_name}"},
                        status=HTTPStatus.NOT_FOUND,
                    )
                    return
                ctype = (
                    "application/javascript; charset=utf-8"
                    if asset_name.endswith(".js")
                    else "text/css; charset=utf-8"
                )
                self._send_bytes(asset_path.read_bytes(), content_type=ctype)
                return

            self._send_json({"ok": False, "error": "Not found"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path != "/api/action":
                self._send_json({"ok": False, "error": "Not found"}, status=HTTPStatus.NOT_FOUND)
                return

            length_raw = self.headers.get("Content-Length", "0")
            try:
                length = int(length_raw)
            except ValueError:
                self._send_json(
                    {"ok": False, "error": "Invalid Content-Length"},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return

            raw_body = self.rfile.read(max(0, length))
            try:
                action = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._send_json(
                    {"ok": False, "error": f"Malformed JSON payload: {exc}"},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return

            if not isinstance(action, dict):
                self._send_json(
                    {"ok": False, "error": "Action payload must be a JSON object"},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return

            with lock:
                response = session.handle_action(action)
            self._send_json(response)

    return WorkbenchRequestHandler


class BrowserWorkbench:
    """Running standalone local HTTP server wrapping a `WorkbenchSession`."""

    def __init__(
        self,
        session: WorkbenchSession,
        *,
        host: str = "127.0.0.1",
        port: int = 8765,
        open_browser: bool = True,
    ) -> None:
        self._session = session
        self._lock = threading.Lock()
        handler = _make_handler(session, self._lock)
        self._server = ThreadingHTTPServer((host, port), handler)
        self._host = host
        self._port = int(self._server.server_address[1])
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        if open_browser:
            webbrowser.open(self.url)

    @property
    def url(self) -> str:
        return f"http://{self._host}:{self._port}"

    @property
    def port(self) -> int:
        return self._port

    @property
    def session(self) -> WorkbenchSession:
        return self._session

    @property
    def spec(self) -> PipelineSpec:
        with self._lock:
            return self._session.spec

    def result(self, as_type: OutputFormat = "pandas") -> Any:
        with self._lock:
            return self._session.output_table(as_type=as_type)

    def audit_report(self) -> PipelineAuditReport:
        with self._lock:
            return self._session.audit_report()

    def run_full_audit(self) -> PipelineAuditReport:
        with self._lock:
            return self._session.run_full_audit()

    def sign_off(
        self,
        node_id: str,
        check: str,
        *,
        max_allowed: float,
        reason: str,
    ) -> PipelineAuditReport:
        with self._lock:
            return self._session.sign_off(node_id, check, max_allowed=max_allowed, reason=reason)

    def save_spec(self, path: str | Path | None = None) -> Path:
        with self._lock:
            return self._session.save_spec(path)

    def export_code(
        self,
        target: TargetName = "pandas",
        path: str | Path | None = None,
        *,
        require_verified: bool = True,
    ) -> str:
        with self._lock:
            return self._session.export_code(
                target=target,
                path=path,
                require_verified=require_verified,
            )

    def export_py(
        self,
        path: str | Path | None = None,
        *,
        target: TargetName = "pandas",
        require_verified: bool = True,
    ) -> str:
        with self._lock:
            return self._session.export_py(
                path=path,
                target=target,
                require_verified=require_verified,
            )

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
