"""api.public_net: checked connections for every fetch tier (issue #6, offline).

Covers the address predicate, the aiohttp resolver and requests session (with positive
controls that the checked path really fetches), the local proxy the browser tiers use,
and the wiring that makes Playwright and Scrapling send all traffic through that proxy.
Nothing here opens a socket to anything but 127.0.0.1.
"""
from __future__ import annotations

import asyncio
import base64
import http.server
import socket
import threading
import time

import pytest

from api import public_net, web_fetcher
from api.public_net import PublicOnlyProxy, UnsafeAddressError, is_public_address

MARKER = "checked-path-marker-41d0"
_real_getaddrinfo = socket.getaddrinfo


class _Fixture(http.server.BaseHTTPRequestHandler):
    hits: list = []
    headers_seen: list = []

    def do_GET(self):  # noqa: N802
        type(self).hits.append(self.path)
        type(self).headers_seen.append({k.lower(): v for k, v in self.headers.items()})
        body = f"<html><body><p>{MARKER}</p></body></html>".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture
def site():
    _Fixture.hits, _Fixture.headers_seen = [], []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Fixture)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def names(monkeypatch):
    """evil.test and stable.test both answer 127.0.0.1 on every lookup."""
    def fake(host, port, *args, **kwargs):
        if host in ("evil.test", "stable.test"):
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port or 0))]
        if host == "nowhere.test":
            raise socket.gaierror(socket.EAI_NONAME, "not found")
        return _real_getaddrinfo(host, port, *args, **kwargs)
    monkeypatch.setattr(socket, "getaddrinfo", fake)


@pytest.fixture
def loopback_counts_as_public(monkeypatch):
    """For positive controls only: treat 127.0.0.1 as public so the checked path can
    reach the loopback fixture. Every other address keeps the real rule."""
    real = public_net.is_public_address

    def lenient(addr):
        return addr == "127.0.0.1" or real(addr)
    monkeypatch.setattr(public_net, "is_public_address", lenient)
    monkeypatch.setattr(web_fetcher, "is_public_address", lenient)


# --- the predicate ---------------------------------------------------------

@pytest.mark.parametrize("addr", ["127.0.0.1", "10.0.0.1", "100.64.0.1", "169.254.169.254",
                                  "224.0.0.1", "::1", "ff02::1", "fe80::1%en0",
                                  "::ffff:127.0.0.1", "::ffff:10.0.0.1", "0.0.0.0"])
def test_non_public_addresses(addr):
    assert not is_public_address(addr)


@pytest.mark.parametrize("addr", ["8.8.8.8", "93.184.216.34", "2606:4700:4700::1111", "::ffff:8.8.8.8"])
def test_public_addresses(addr):
    assert is_public_address(addr)


def test_resolve_public_refuses_when_any_answer_is_not_public(monkeypatch):
    answer = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 80)),
              (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 80))]
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: answer)
    with pytest.raises(UnsafeAddressError):
        public_net.resolve_public("mixed.test", 80)


# --- aiohttp and requests: refusal and positive control ----------------------

def test_aiohttp_refuses_a_name_that_answers_loopback(site, names):
    html, _ = asyncio.run(web_fetcher._fetch_html_aiohttp(f"http://evil.test:{site}/"))
    assert html is None and _Fixture.hits == []


def test_aiohttp_checked_path_fetches_when_the_address_passes(site, names, loopback_counts_as_public):
    html, status = asyncio.run(web_fetcher._fetch_html_aiohttp(f"http://stable.test:{site}/p"))
    assert status == 200 and MARKER in html
    assert _Fixture.hits == ["/p"]
    assert _Fixture.headers_seen[0]["host"] == f"stable.test:{site}"


def test_requests_refuses_a_name_that_answers_loopback(site, names):
    html, _ = web_fetcher._fetch_html_requests_sync(f"http://evil.test:{site}/")
    assert html is None and _Fixture.hits == []


def test_requests_checked_path_fetches_when_the_address_passes(site, names, loopback_counts_as_public):
    html, status = web_fetcher._fetch_html_requests_sync(f"http://stable.test:{site}/q")
    assert status == 200 and MARKER in html
    assert _Fixture.hits == ["/q"]
    assert _Fixture.headers_seen[0]["host"] == f"stable.test:{site}"


def test_requests_session_ignores_environment_proxies_and_refuses_explicit_ones(site, names, monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", f"http://127.0.0.1:{site}")
    session = public_net.public_requests_session()
    assert session.trust_env is False
    with pytest.raises(Exception):
        session.get(f"http://example.invalid:{site}/", proxies={"http": f"http://127.0.0.1:{site}"},
                    timeout=5)
    assert _Fixture.hits == []
    session.close()


# --- the browser proxy -------------------------------------------------------

async def _exchange(proxy_url: str, data: bytes) -> bytes:
    host, port = proxy_url.removeprefix("http://").split(":")
    reader, writer = await asyncio.open_connection(host, int(port))
    writer.write(data)
    await writer.drain()
    out = await asyncio.wait_for(reader.read(), 10)  # until the proxy closes
    writer.close()
    return out


def _run_with_proxy(fn):
    async def main():
        async with PublicOnlyProxy() as proxy:
            return await fn(proxy), proxy.refused
    return asyncio.run(main())


def _auth(proxy, username=None, password=None) -> str:
    """A Proxy-Authorization header line carrying ``proxy``'s credentials."""
    pair = f"{username or proxy.username}:{password or proxy.password}".encode()
    return f"Proxy-Authorization: Basic {base64.b64encode(pair).decode()}\r\n"


@pytest.mark.parametrize("target", ["evil.test", "127.0.0.1", "[::1]"])
def test_proxy_refuses_connect_to_a_non_public_destination(site, names, target):
    out, refused = _run_with_proxy(lambda p: _exchange(
        p.url, f"CONNECT {target}:{site} HTTP/1.1\r\nHost: {target}:{site}\r\n{_auth(p)}\r\n".encode()))
    assert out.startswith(b"HTTP/1.1 403")
    assert refused == 1 and _Fixture.hits == []


def test_proxy_refuses_a_plain_http_request_to_a_non_public_destination(site, names):
    out, refused = _run_with_proxy(lambda p: _exchange(
        p.url, f"GET http://evil.test:{site}/ HTTP/1.1\r\nHost: evil.test:{site}\r\n{_auth(p)}\r\n".encode()))
    assert out.startswith(b"HTTP/1.1 403")
    assert refused == 1 and _Fixture.hits == []


def test_proxy_answers_502_for_a_name_that_does_not_resolve(names):
    out, refused = _run_with_proxy(lambda p: _exchange(
        p.url, f"CONNECT nowhere.test:443 HTTP/1.1\r\n{_auth(p)}\r\n".encode()))
    assert out.startswith(b"HTTP/1.1 502") and refused == 0


def test_proxy_answers_400_for_a_malformed_request(names):
    out, _ = _run_with_proxy(lambda p: _exchange(p.url, b"NONSENSE\r\n\r\n"))
    assert out.startswith(b"HTTP/1.1 400")


@pytest.mark.parametrize("request_head", [
    "CONNECT example.com:99999 HTTP/1.1\r\n",
    "CONNECT example.com:abc HTTP/1.1\r\n",
    "GET http://example.com:99999/ HTTP/1.1\r\nHost: example.com\r\n",
])
def test_proxy_answers_400_for_a_bad_port(names, request_head):
    out, refused = _run_with_proxy(lambda p: _exchange(
        p.url, f"{request_head}{_auth(p)}\r\n".encode()))
    assert out.startswith(b"HTTP/1.1 400") and refused == 0


def test_proxy_forwards_plain_http_without_proxy_headers(site, names, loopback_counts_as_public):
    def req(p):
        return (f"GET http://stable.test:{site}/r?x=1 HTTP/1.1\r\nHost: stable.test:{site}\r\n"
                f"{_auth(p)}Proxy-Connection: keep-alive\r\n"
                f"X-Kept: yes\r\n\r\n").encode()
    out, refused = _run_with_proxy(lambda p: _exchange(p.url, req(p)))
    assert out.startswith(b"HTTP/1.0 200") or out.startswith(b"HTTP/1.1 200")
    assert MARKER.encode() in out and refused == 0
    assert _Fixture.hits == ["/r?x=1"]
    seen = _Fixture.headers_seen[0]
    assert "proxy-authorization" not in seen and "proxy-connection" not in seen
    assert seen["x-kept"] == "yes" and seen["connection"] == "close"


def test_proxy_tunnels_connect_when_the_address_passes(site, names, loopback_counts_as_public):
    async def tunnel(proxy):
        host, port = proxy.url.removeprefix("http://").split(":")
        reader, writer = await asyncio.open_connection(host, int(port))
        writer.write(f"CONNECT stable.test:{site} HTTP/1.1\r\n{_auth(proxy)}\r\n".encode())
        await writer.drain()
        established = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
        writer.write(f"GET /t HTTP/1.1\r\nHost: stable.test:{site}\r\nConnection: close\r\n\r\n".encode())
        await writer.drain()
        body = await asyncio.wait_for(reader.read(), 10)  # until the tunnel closes
        writer.close()
        return established + body

    out, refused = _run_with_proxy(tunnel)
    assert out.startswith(b"HTTP/1.1 200 Connection Established")
    assert MARKER.encode() in out and refused == 0
    assert _Fixture.hits == ["/t"]


@pytest.fixture
def raw_site():
    """Starts a raw upstream that ignores Connection: close. It answers the first request
    after ``delay`` seconds and keeps the connection open, recording every byte it
    receives until the client side goes quiet for ``idle`` seconds or closes."""
    servers = []

    def start(delay=0.0, idle=0.5):
        received = bytearray()
        server = socket.create_server(("127.0.0.1", 0))
        server.settimeout(10)
        servers.append(server)

        def serve():
            try:
                conn, _ = server.accept()
            except OSError:
                return
            conn.settimeout(idle)
            answered = False
            with conn:
                while True:
                    try:
                        data = conn.recv(65536)
                    except (socket.timeout, OSError):
                        break
                    if not data:
                        break
                    received.extend(data)
                    if not answered and b"\r\n\r\n" in received:
                        time.sleep(delay)
                        try:
                            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        except OSError:
                            break
                        answered = True

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        return server.getsockname()[1], received, thread

    yield start
    for server in servers:
        server.close()


def test_proxy_relays_one_request_per_plain_http_connection(raw_site, names,
                                                             loopback_counts_as_public):
    """Two pipelined requests: the second never reaches the upstream, and the client
    gets 502 at once instead of waiting for an answer to the first."""
    port, received, thread = raw_site(delay=0.5)

    async def two_requests(p):
        first = (f"GET http://stable.test:{port}/one HTTP/1.1\r\nHost: stable.test:{port}\r\n"
                 f"{_auth(p)}\r\n")
        second = (f"GET http://evil.test:{port}/two HTTP/1.1\r\nHost: evil.test:{port}\r\n"
                  f"{_auth(p)}\r\n")
        return await _exchange(p.url, (first + second).encode())

    out, refused = _run_with_proxy(two_requests)
    thread.join(10)
    assert out.startswith(b"HTTP/1.1 502") and refused == 0
    assert bytes(received).startswith(b"GET /one HTTP/1.1\r\n")
    assert b"/two" not in received and b"Proxy-Authorization" not in received


@pytest.mark.parametrize("extra", [b"", b"EXTRA-BYTES"], ids=["exact", "bytes-past-the-body"])
def test_proxy_forwards_exactly_the_request_body(raw_site, names, loopback_counts_as_public,
                                                 extra):
    port, received, thread = raw_site(delay=0.5)

    async def post(p):
        head = (f"POST http://stable.test:{port}/form HTTP/1.1\r\nHost: stable.test:{port}\r\n"
                f"Content-Length: 5\r\n{_auth(p)}\r\n")
        return await _exchange(p.url, head.encode() + b"hello" + extra)

    out, _ = _run_with_proxy(post)
    thread.join(10)
    if extra:  # sent before any answer: 502 at once, and the extra bytes go nowhere
        assert out.startswith(b"HTTP/1.1 502")
    else:
        assert out.endswith(b"ok")
    assert bytes(received).endswith(b"\r\n\r\nhello")
    assert b"EXTRA-BYTES" not in received


def test_proxy_closes_a_reused_connection_at_once(raw_site, names, loopback_counts_as_public):
    """After a full response, a second request on the same connection closes it right
    away, though the upstream holds its side open for 5 s."""
    port, received, thread = raw_site(idle=5)

    async def reuse(p):
        host, proxy_port = p.url.removeprefix("http://").split(":")
        reader, writer = await asyncio.open_connection(host, int(proxy_port))
        writer.write((f"GET http://stable.test:{port}/one HTTP/1.1\r\n"
                      f"Host: stable.test:{port}\r\n{_auth(p)}\r\n").encode())
        await writer.drain()
        first = await asyncio.wait_for(reader.readuntil(b"\r\n\r\nok"), 10)
        writer.write((f"GET http://stable.test:{port}/two HTTP/1.1\r\n"
                      f"Host: stable.test:{port}\r\n{_auth(p)}\r\n").encode())
        await writer.drain()
        started = time.monotonic()
        try:
            rest = await asyncio.wait_for(reader.read(), 10)
        except ConnectionResetError:
            rest = b""
        elapsed = time.monotonic() - started
        writer.close()
        return first, rest, elapsed

    (first, rest, elapsed), refused = _run_with_proxy(reuse)
    thread.join(10)
    assert first.startswith(b"HTTP/1.1 200") and rest == b"" and refused == 0
    assert elapsed < 2, f"the proxy held the reused connection for {elapsed:.1f} s"
    assert b"/two" not in received


@pytest.mark.parametrize("header", ["X-A: 1\nX-Injected: yes", "X-A: 1\rX-Injected: yes",
                                    "X-A: 1\r\n X-Folded: yes", "X-A: 1\r\n\tX-Folded: yes"],
                         ids=["bare-lf", "bare-cr", "obs-fold-sp", "obs-fold-tab"])
def test_proxy_answers_400_for_a_bare_cr_lf_or_folded_line(site, names, loopback_counts_as_public,
                                                           header):
    out, refused = _run_with_proxy(lambda p: _exchange(p.url, (
        f"GET http://stable.test:{site}/t HTTP/1.1\r\nHost: stable.test:{site}\r\n"
        f"{header}\r\n{_auth(p)}\r\n").encode()))
    assert out.startswith(b"HTTP/1.1 400") and refused == 0
    assert _Fixture.hits == []


def test_proxy_does_not_forward_expect(raw_site, names, loopback_counts_as_public):
    port, received, thread = raw_site()

    async def post(p):
        head = (f"POST http://stable.test:{port}/form HTTP/1.1\r\nHost: stable.test:{port}\r\n"
                f"Expect: 100-continue\r\nContent-Length: 5\r\n{_auth(p)}\r\n")
        return await _exchange(p.url, head.encode() + b"hello")

    out, _ = _run_with_proxy(post)
    thread.join(10)
    assert out.endswith(b"ok")
    assert b"expect" not in bytes(received).lower()
    assert bytes(received).endswith(b"\r\n\r\nhello")


@pytest.mark.parametrize("framing, status", [
    ("Transfer-Encoding: chunked\r\n", b"HTTP/1.1 411"),
    ("Content-Length: 5\r\nContent-Length: 6\r\n", b"HTTP/1.1 400"),
    ("Content-Length: -1\r\n", b"HTTP/1.1 400"),
])
def test_proxy_refuses_a_plain_http_body_it_cannot_bound(site, names, loopback_counts_as_public,
                                                          framing, status):
    out, refused = _run_with_proxy(lambda p: _exchange(p.url, (
        f"POST http://stable.test:{site}/ HTTP/1.1\r\nHost: stable.test:{site}\r\n"
        f"{framing}{_auth(p)}\r\n").encode()))
    assert out.startswith(status) and refused == 0
    assert _Fixture.hits == []


def _unauthorized_attempt(site, request_head, header):
    async def main():
        async with PublicOnlyProxy() as proxy:
            line = header(proxy) if callable(header) else header
            out = await _exchange(proxy.url, f"{request_head}{line}\r\n".encode())
            return out, proxy.unauthorized, proxy.refused
    return asyncio.run(main())


_WRONG_CREDENTIALS = {
    "missing": "",
    "wrong password": lambda p: _auth(p, password="not-the-password"),
    "wrong username": lambda p: _auth(p, username="someone"),
    "another proxy's credentials": lambda p: _auth(PublicOnlyProxy()),
    "bearer scheme": lambda p: f"Proxy-Authorization: Bearer {p.password}\r\n",
}


@pytest.mark.parametrize("header", list(_WRONG_CREDENTIALS.values()), ids=list(_WRONG_CREDENTIALS))
@pytest.mark.parametrize("method", ["CONNECT", "GET"])
def test_proxy_refuses_a_request_without_its_credentials(site, names, loopback_counts_as_public,
                                                          method, header):
    # The destination would pass the address check, so only the credentials refuse it.
    if method == "CONNECT":
        head = f"CONNECT stable.test:{site} HTTP/1.1\r\n"
    else:
        head = f"GET http://stable.test:{site}/ HTTP/1.1\r\nHost: stable.test:{site}\r\n"
    out, unauthorized, refused = _unauthorized_attempt(site, head, header)
    assert out.startswith(b"HTTP/1.1 407")
    assert b'Proxy-Authenticate: Basic realm="koi"' in out
    assert unauthorized == 1 and refused == 0
    assert _Fixture.hits == []


def test_each_proxy_makes_its_own_password():
    a, b = PublicOnlyProxy(), PublicOnlyProxy()
    assert a.password != b.password and len(a.password) >= 40


def test_proxy_stops_listening_on_exit():
    async def main():
        async with PublicOnlyProxy() as proxy:
            port = int(proxy.url.rsplit(":", 1)[1])
        return port
    port = asyncio.run(main())
    with pytest.raises(OSError):
        socket.create_connection(("127.0.0.1", port), timeout=2).close()


# --- browser wiring ----------------------------------------------------------

class _FakePage:
    def __init__(self, on_goto):
        self.on_goto = on_goto

    async def route(self, *a, **k):
        return None

    async def goto(self, url, **k):
        await self.on_goto()

    async def wait_for_load_state(self, *a, **k):
        return None

    def locator(self, *a, **k):
        raise RuntimeError("no banners")

    async def evaluate(self, script):
        return "body text long enough to skip the shadow DOM path"

    async def content(self):
        return f"<html><body>{MARKER}</body></html>"


def _fake_playwright(launched: dict, on_goto):
    class Browser:
        async def new_context(self, **k):
            class Ctx:
                async def new_page(self):
                    return _FakePage(on_goto)

                async def close(self):
                    return None
            return Ctx()

        async def close(self):
            return None

    class Chromium:
        async def launch(self, **kwargs):
            launched.update(kwargs)
            return Browser()

    class PW:
        chromium = Chromium()

        async def stop(self):
            return None

    class Starter:
        async def start(self):
            return PW()

    return lambda: Starter()


def _listening(url: str) -> bool:
    host, port = url.removeprefix("http://").split(":")
    try:
        socket.create_connection((host, int(port)), timeout=2).close()
        return True
    except OSError:
        return False


def test_playwright_sends_all_traffic_through_the_checked_proxy(monkeypatch):
    launched, during = {}, {}

    async def on_goto():
        server = launched["proxy"]["server"]
        during["listening"] = await asyncio.get_running_loop().run_in_executor(None, _listening, server)

    monkeypatch.setattr(web_fetcher, "PLAYWRIGHT_AVAILABLE", True)
    monkeypatch.setattr(web_fetcher, "async_playwright", _fake_playwright(launched, on_goto))
    monkeypatch.setattr(web_fetcher, "PLAYWRIGHT_WAIT", 0)
    monkeypatch.setattr(web_fetcher.asyncio, "sleep", _no_sleep)
    html = asyncio.run(web_fetcher.fetch_html_with_playwright("https://example.org/"))
    assert MARKER in html
    proxy = launched["proxy"]
    assert proxy["server"].startswith("http://127.0.0.1:")
    assert proxy["username"] == "koi" and len(proxy["password"]) >= 40
    assert "bypass" not in proxy  # Playwright then proxies loopback too
    assert "--force-webrtc-ip-handling-policy=disable_non_proxied_udp" in launched["args"]
    assert during["listening"] is True
    assert not _listening(proxy["server"])


def test_playwright_uses_an_explicit_proxy_as_given(monkeypatch):
    launched = {}

    async def on_goto():
        return None

    monkeypatch.setattr(web_fetcher, "PLAYWRIGHT_AVAILABLE", True)
    monkeypatch.setattr(web_fetcher, "async_playwright", _fake_playwright(launched, on_goto))
    monkeypatch.setattr(web_fetcher.asyncio, "sleep", _no_sleep)
    asyncio.run(web_fetcher.fetch_html_with_playwright("https://example.org/", proxy="http://proxy.example:8080"))
    assert launched["proxy"] == {"server": "http://proxy.example:8080"}


def test_scrapling_sends_all_traffic_through_the_checked_proxy(monkeypatch):
    seen = {}

    class FakeStealthy:
        @staticmethod
        def fetch(url, **kwargs):
            seen.update(kwargs)
            seen["listening"] = _listening(kwargs["proxy"]["server"])

            class Page:
                html_content = f"<html><body>{MARKER}{'x' * 120}</body></html>"
            return Page()

    monkeypatch.setattr(web_fetcher, "SCRAPLING_AVAILABLE", True)
    monkeypatch.setattr(web_fetcher, "StealthyFetcher", FakeStealthy)
    monkeypatch.setattr(web_fetcher, "_PROXY_URL", "")
    html = asyncio.run(web_fetcher.fetch_html_with_scrapling("https://example.org/"))
    assert MARKER in html
    assert seen["proxy"]["server"].startswith("http://127.0.0.1:")
    assert seen["proxy"]["username"] == "koi" and len(seen["proxy"]["password"]) >= 40
    assert seen["listening"] is True
    assert seen["block_webrtc"] is True
    assert not _listening(seen["proxy"]["server"])


def test_scrapling_uses_the_operator_proxy_when_configured(monkeypatch):
    seen = {}

    class FakeStealthy:
        @staticmethod
        def fetch(url, **kwargs):
            seen.update(kwargs)

            class Page:
                html_content = "<html>" + "y" * 200 + "</html>"
            return Page()

    monkeypatch.setattr(web_fetcher, "SCRAPLING_AVAILABLE", True)
    monkeypatch.setattr(web_fetcher, "StealthyFetcher", FakeStealthy)
    monkeypatch.setattr(web_fetcher, "_PROXY_URL", "http://residential.example:3128")
    asyncio.run(web_fetcher.fetch_html_with_scrapling("https://example.org/"))
    assert seen["proxy"] == "http://residential.example:3128"
    assert seen["block_webrtc"] is True


_real_sleep = asyncio.sleep


async def _no_sleep(*_a, **_k):
    await _real_sleep(0)


# --- TLS still uses the hostname -----------------------------------------------

def _make_ca_and_leaf(tmp_path, dns_name):
    """A throwaway CA and a leaf certificate valid only for ``dns_name``."""
    import datetime
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    now = datetime.datetime.now(datetime.timezone.utc)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - datetime.timedelta(minutes=5))
          .not_valid_after(now + datetime.timedelta(hours=1))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .add_extension(x509.KeyUsage(digital_signature=False, content_commitment=False,
                                       key_encipherment=False, data_encipherment=False,
                                       key_agreement=False, key_cert_sign=True, crl_sign=True,
                                       encipher_only=False, decipher_only=False), critical=True)
          .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()),
                         critical=False)
          .sign(ca_key, hashes.SHA256()))
    key = ec.generate_private_key(ec.SECP256R1())
    leaf = (x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, dns_name)]))
            .issuer_name(ca_name).public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(dns_name)]), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
                           critical=False)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()),
                           critical=False)
            .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]),
                           critical=False)
            .sign(ca_key, hashes.SHA256()))
    ca_path, cert_path, key_path = tmp_path / "ca.pem", tmp_path / "leaf.pem", tmp_path / "leaf.key"
    ca_path.write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    cert_path.write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                           serialization.PrivateFormat.PKCS8,
                                           serialization.NoEncryption()))
    return str(ca_path), str(cert_path), str(key_path)


@pytest.fixture
def tls_site(tmp_path):
    import ssl
    ca, cert, key = _make_ca_and_leaf(tmp_path, "stable.test")
    sni_seen = []
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    ctx.sni_callback = lambda sock, name, c: sni_seen.append(name)
    _Fixture.hits, _Fixture.headers_seen = [], []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Fixture)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server.server_address[1], ca, sni_seen
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def tls_names(monkeypatch):
    """stable.test (on the certificate) and other.test (not on it) both answer 127.0.0.1."""
    def fake(host, port, *args, **kwargs):
        if host in ("stable.test", "other.test"):
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port or 0))]
        return _real_getaddrinfo(host, port, *args, **kwargs)
    monkeypatch.setattr(socket, "getaddrinfo", fake)


def test_requests_tls_sends_and_verifies_the_hostname(tls_site, tls_names, loopback_counts_as_public):
    port, ca, sni_seen = tls_site
    session = public_net.public_requests_session()
    try:
        resp = session.get(f"https://stable.test:{port}/s", verify=ca, timeout=10)
        assert resp.status_code == 200 and MARKER in resp.text
        assert sni_seen == ["stable.test"]
        import requests
        with pytest.raises(requests.exceptions.SSLError):
            session.get(f"https://other.test:{port}/", verify=ca, timeout=10)
    finally:
        session.close()
    assert _Fixture.hits == ["/s"]


def test_aiohttp_tls_sends_and_verifies_the_hostname(tls_site, tls_names, loopback_counts_as_public):
    import ssl
    port, ca, sni_seen = tls_site
    ctx = ssl.create_default_context(cafile=ca)

    async def main():
        import aiohttp
        async with aiohttp.ClientSession(connector=public_net.public_only_connector()) as s:
            async with s.get(f"https://stable.test:{port}/a", ssl=ctx) as r:
                ok = (r.status, await r.text())
            with pytest.raises(aiohttp.ClientConnectorCertificateError):
                async with s.get(f"https://other.test:{port}/", ssl=ctx):
                    pass
        return ok

    status, text = asyncio.run(main())
    assert status == 200 and MARKER in text
    assert sni_seen[0] == "stable.test"
    assert _Fixture.hits == ["/a"]


def test_requests_moves_on_after_a_connect_timeout(site, monkeypatch):
    """A timeout on the first checked address tries the next one."""
    from urllib3.connection import HTTPConnection
    from urllib3.exceptions import ConnectTimeoutError

    slow = "203.0.113.5"  # treated as public in this test only, and never contacted

    def fake(host, port, *args, **kwargs):
        if host == "two.test":
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (slow, port)),
                    (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
        return _real_getaddrinfo(host, port, *args, **kwargs)

    real_new_conn = HTTPConnection._new_conn
    tried = []

    def new_conn(self):
        tried.append(self._dns_host)
        if self._dns_host == slow:
            raise ConnectTimeoutError(self, "simulated connect timeout")
        return real_new_conn(self)

    monkeypatch.setattr(socket, "getaddrinfo", fake)
    monkeypatch.setattr(HTTPConnection, "_new_conn", new_conn)
    monkeypatch.setattr(public_net, "is_public_address",
                        lambda a: a in (slow, "127.0.0.1"))
    session = public_net.public_requests_session()
    try:
        resp = session.get(f"http://two.test:{site}/m", timeout=10)
    finally:
        session.close()
    assert resp.status_code == 200 and MARKER in resp.text
    assert tried == [slow, "127.0.0.1"]
