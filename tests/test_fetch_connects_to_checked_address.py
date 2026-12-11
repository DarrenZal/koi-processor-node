"""A fetch connects only to an address that was checked (issue #6, offline).

``URLValidator`` looked a hostname up and checked the answers, then each HTTP client
looked the name up again when it connected, so the check did not cover the address
used. Each test here uses a name that answers with a public address on its first
lookup and 127.0.0.1 on every later one, and a loopback fixture that serves a marker
page. The public address is never contacted.

NEGATIVE CONTROL: this file imports nothing added by the fix. On the commit before it
(a1533b59) the validator accepts the URL and the requests, aiohttp, fetch_and_preview
and image paths all return or reach the loopback fixture, so these tests fail there.
"""
from __future__ import annotations

import asyncio
import http.server
import socket
import threading

import pytest

from api import vision_ocr, web_fetcher
from api.web_fetcher import URLValidator

MARKER = "loopback-marker-6c1e"
PUBLIC = "8.8.8.8"  # returned for the first lookup only; never contacted
_real_getaddrinfo = socket.getaddrinfo


class _Fixture(http.server.BaseHTTPRequestHandler):
    hits: list = []

    def do_GET(self):  # noqa: N802
        type(self).hits.append(self.path)
        if self.path.endswith(".png"):
            body, ctype = b"\x89PNG\r\n\x1a\n" + b"0" * 64, "image/png"
        else:
            body = f"<html><body><p>{MARKER}</p></body></html>".encode()
            ctype = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture
def loopback_site():
    _Fixture.hits = []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Fixture)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def rebinding_name(monkeypatch):
    """rebind.test answers PUBLIC on the first lookup and 127.0.0.1 afterwards."""
    calls = {"n": 0}

    def fake_getaddrinfo(host, port, *args, **kwargs):
        if host != "rebind.test":
            return _real_getaddrinfo(host, port, *args, **kwargs)
        calls["n"] += 1
        addr = PUBLIC if calls["n"] == 1 else "127.0.0.1"
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (addr, port or 0))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    return calls


def _url(port, path="/"):
    return f"http://rebind.test:{port}{path}"


def test_the_validator_alone_accepts_the_name(loopback_site, rebinding_name):
    # The precondition for every test below: the first lookup is public.
    assert URLValidator().validate(_url(loopback_site)) == _url(loopback_site)


def test_requests_fallback_never_reaches_the_rebound_address(loopback_site, rebinding_name):
    url = URLValidator().validate(_url(loopback_site))
    html, _status = web_fetcher._fetch_html_requests_sync(url)
    assert html is None
    assert _Fixture.hits == []


def test_aiohttp_never_reaches_the_rebound_address(loopback_site, rebinding_name):
    url = URLValidator().validate(_url(loopback_site))
    html, _status = asyncio.run(web_fetcher._fetch_html_aiohttp(url))
    assert html is None
    assert _Fixture.hits == []


def test_fetch_and_preview_never_reaches_the_rebound_address(loopback_site, rebinding_name, monkeypatch):
    monkeypatch.setattr(web_fetcher, "PLAYWRIGHT_AVAILABLE", False)
    monkeypatch.setattr(web_fetcher, "SCRAPLING_AVAILABLE", False)
    preview = asyncio.run(web_fetcher.fetch_and_preview(_url(loopback_site)))
    assert MARKER not in (preview.content_text or "")
    assert MARKER not in (preview.raw_html or "")
    assert _Fixture.hits == []


def test_image_fetch_never_reaches_the_rebound_address(loopback_site, rebinding_name, monkeypatch):
    monkeypatch.setattr(vision_ocr, "_PROXY_URL", "")
    result = asyncio.run(vision_ocr.fetch_image_bytes(_url(loopback_site, "/a.png")))
    assert result is None
    assert _Fixture.hits == []
