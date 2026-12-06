"""The local server: GET only, loopback only, Host and Origin allowlist, a random token in the
path and no CORS headers (ADR-0076)."""

from __future__ import annotations

import json
import secrets
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from typing import Any, Final
from urllib.parse import parse_qs, unquote, urlsplit

from pipeloom_ui.store import Store

LOOPBACK: Final = "127.0.0.1"
_CSP: Final = (
    "default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self'; "
    "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)


def asset(name: str) -> bytes:
    return resources.files("pipeloom_ui").joinpath("static", name).read_bytes()


class UiServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, store: Store, port: int = 0, token: str | None = None) -> None:
        super().__init__((LOOPBACK, port), Handler)
        self.store = store
        self.token = token or secrets.token_urlsafe(24)
        bound = self.server_address[1]
        self.hosts = frozenset({f"{LOOPBACK}:{bound}", f"localhost:{bound}"})

    @property
    def url(self) -> str:
        return f"http://{LOOPBACK}:{self.server_address[1]}/{self.token}/"


class Handler(BaseHTTPRequestHandler):
    server: UiServer
    server_version = "pipeloom-ui"
    sys_version = ""

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _send(
        self, status: int, body: bytes = b"", ctype: str = "text/plain; charset=utf-8", **more: str
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", _CSP)
        self.send_header("Referrer-Policy", "no-referrer")
        for key, value in more.items():
            self.send_header(key.replace("_", "-"), value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, doc: Any) -> None:
        if doc is None:
            self._send(HTTPStatus.NOT_FOUND, b"not found")
        else:
            self._send(HTTPStatus.OK, json.dumps(doc).encode(), "application/json")

    def _allowed(self) -> bool:
        """A foreign Host (DNS rebinding) or a foreign Origin is rejected with 403."""
        if self.headers.get("Host", "") not in self.server.hosts:
            return False
        origin = self.headers.get("Origin")
        return origin is None or origin in {f"http://{h}" for h in self.server.hosts}

    def do_GET(self) -> None:
        if not self._allowed():
            self._send(HTTPStatus.FORBIDDEN, b"forbidden")
            return
        parts = urlsplit(self.path)
        segs = parts.path.split("/")
        token = self.server.token.encode()
        if len(segs) < 2 or segs[0] != "" or not secrets.compare_digest(segs[1].encode(), token):
            self._send(HTTPStatus.NOT_FOUND, b"not found")
            return
        rest = [unquote(s) for s in segs[2:]]
        if any("/" in s or "\\" in s or "\0" in s for s in rest):
            self._send(HTTPStatus.NOT_FOUND, b"not found")
            return
        query = parse_qs(parts.query)
        store = self.server.store
        match rest:
            case []:
                self._send(HTTPStatus.FOUND, b"", Location=f"/{self.server.token}/")
            case [""]:
                html = asset("index.html").replace(b"<!--DATA-->", b"")
                self._send(HTTPStatus.OK, html, "text/html; charset=utf-8")
            case ["app.js"]:
                self._send(HTTPStatus.OK, asset("app.js"), "text/javascript; charset=utf-8")
            case ["api", "runs"]:
                self._json(store.runs())
            case ["api", "run", run_id, "graph"]:
                self._json(store.graph(run_id))
            case ["api", "run", run_id, "events"]:
                raw = (query.get("offset") or ["0"])[0]
                self._json(store.events(run_id, int(raw) if raw.isdigit() else 0))
            case ["api", "diff"]:
                a, b = (query.get("a") or [""])[0], (query.get("b") or [""])[0]
                self._json(store.diff(a, b))
            case _:
                self._send(HTTPStatus.NOT_FOUND, b"not found")

    def _deny(self) -> None:
        self._send(HTTPStatus.METHOD_NOT_ALLOWED, b"GET only", Allow="GET")

    do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = do_TRACE = do_CONNECT = _deny
