from __future__ import annotations

import http.client
import json
from urllib.parse import quote

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from pipeloom_ui.server import Handler, UiServer

RUN = "20261206T000000Z-abc123"
RUN2 = "20261207T000000Z-def456"

# Windows corpus: drive letters, backslashes, UNC paths, reserved names, case folding, dots.
CORPUS = [
    "..",
    "../..",
    "..%2f..",
    "%2e%2e",
    "....//",
    "C:",
    "C:\\Windows",
    "c:/windows/win.ini",
    "\\\\server\\share\\x",
    "\\..\\..",
    "CON",
    "con",
    "NUL.txt",
    "aux.json",
    "COM1",
    "LPT9.log",
    RUN.lower(),
    RUN.upper(),
    RUN + ".",
    RUN + " ",
    RUN + "::$DATA",
    RUN + "/../" + RUN,
    "runs/" + RUN,
    "",
    "%00",
    RUN + "\x00",
    "\N{TWO DOT LEADER}/",
    "~1",
    "RUN~1",
]


def get(srv: UiServer, path: str, method: str = "GET", **headers: str) -> http.client.HTTPResponse:
    port = srv.server_address[1]
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request(method, path, headers={"Host": f"127.0.0.1:{port}", **headers})
    return conn.getresponse()


def test_serves_index_and_api(server: UiServer) -> None:
    base = f"/{server.token}"
    assert get(server, base + "/").status == 200
    assert get(server, base + "/app.js").status == 200
    assert get(server, base).status == 302
    runs = json.loads(get(server, base + "/api/runs").read())
    assert runs[0]["run_id"] == RUN2
    graph = json.loads(get(server, f"{base}/api/run/{RUN}/graph").read())
    assert {n["name"]: n["status"] for n in graph["nodes"]} == {"a": "succeeded", "b": "failed"}
    page = json.loads(get(server, f"{base}/api/run/{RUN}/events").read())
    assert [e["seq"] for e in page["events"]] == [0, 1, 2]
    rest = json.loads(get(server, f"{base}/api/run/{RUN}/events?cursor={page['next']}").read())
    assert rest["events"] == []
    diff = json.loads(get(server, f"{base}/api/diff?a={RUN}&b={RUN2}").read())
    assert diff["changed"] == {"model.p.b": ["code"]}


def test_no_non_get_route(server: UiServer) -> None:
    handlers = {n for n in dir(Handler) if n.startswith("do_")}
    assert "do_GET" in handlers
    assert all(getattr(Handler, n) is Handler._deny for n in handlers - {"do_GET"})
    for method in ("POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD", "TRACE"):
        r = get(server, f"/{server.token}/api/runs", method)
        assert r.status == 405, method
        assert r.getheader("Access-Control-Allow-Origin") is None
        r.read()


def test_wrong_token_is_404(server: UiServer) -> None:
    assert get(server, "/nope/api/runs").status == 404
    assert get(server, "/api/runs").status == 404


def test_foreign_host_and_origin_rejected(server: UiServer) -> None:
    path = f"/{server.token}/api/runs"
    assert get(server, path, Host="evil.example:80").status == 403
    assert get(server, path, Host="127.0.0.1:1").status == 403
    assert get(server, path, Origin="http://evil.example").status == 403
    port = server.server_address[1]
    ok = get(server, path, Origin=f"http://localhost:{port}", Host=f"localhost:{port}")
    assert ok.status == 200 and ok.getheader("Access-Control-Allow-Origin") is None


@pytest.mark.parametrize("bad", CORPUS)
def test_traversal_corpus_is_404(server: UiServer, bad: str) -> None:
    enc = bad if "%" in bad else quote(bad, safe="")
    for tail in ("graph", "events"):
        assert get(server, f"/{server.token}/api/run/{enc}/{tail}").status == 404


@settings(max_examples=150, deadline=None)
@given(st.text(max_size=40))
def test_traversal_fuzz(server: UiServer, text: str) -> None:
    if text in {RUN, RUN2}:
        return
    assert get(server, f"/{server.token}/api/run/{quote(text, safe='')}/graph").status == 404
