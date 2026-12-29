"""Outbound connections that reach only public addresses.

``URLValidator`` looks a URL's hostname up once and refuses it if any answer is not a
public address. The HTTP clients used to look the name up again when they connected,
so a name could answer with a public address for the check and a private one for the
connection. Everything here looks the name up when it connects, refuses the
connection if any answer is not public, and connects only to the addresses it
checked:

- ``public_only_connector()`` gives aiohttp a resolver that does this.
- ``public_requests_session()`` gives a requests session whose connections do this.
  It ignores proxy settings from the environment, because a proxy would make the
  connection on our behalf to an address we never checked.
- ``PublicOnlyProxy`` is a local HTTP proxy for the browser tiers (Playwright and
  Scrapling). The browser sends every request through it, including redirects,
  subresources and websockets, and the proxy makes the checked connection. Playwright
  sends loopback traffic through a configured proxy too, unless the proxy's bypass
  list names a loopback host, so this module never sets one. Each proxy has its own
  random password, so other local processes cannot use it while it listens.

An IP literal in a URL is checked by ``URLValidator`` before each request and needs
no lookup, so there is nothing for a second lookup to change.
"""
from __future__ import annotations

import asyncio
import base64
import hmac
import ipaddress
import logging
import secrets
import socket
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlsplit

import aiohttp
from aiohttp.abc import AbstractResolver

logger = logging.getLogger(__name__)


class UnsafeAddressError(OSError):
    """A host has an answer that is not a public address.

    An OSError, so each HTTP client treats it as a failed connection.
    """


def is_public_address(addr: str) -> bool:
    """True when ``addr`` is globally routable and not multicast.

    An IPv4-mapped IPv6 address is judged by the IPv4 address it maps to, and an IPv6
    zone index is ignored.
    """
    ip = ipaddress.ip_address(addr.split("%", 1)[0])
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_global and not ip.is_multicast


def resolve_public(host: str, port: int, family: int = socket.AF_UNSPEC) -> List[tuple]:
    """Look ``host`` up once and return getaddrinfo's answers.

    Raises UnsafeAddressError if there is no answer or if any answer is not public:
    the same all-or-nothing rule as ``URLValidator``. Raises socket.gaierror when the
    name does not resolve.
    """
    host = host.strip("[]")
    infos = socket.getaddrinfo(host, port, family, socket.SOCK_STREAM)
    if not infos:
        raise UnsafeAddressError(f"{host!r} has no address")
    for info in infos:
        addr = info[4][0]
        if not is_public_address(addr):
            raise UnsafeAddressError(f"{host!r} resolves to a non-public address {addr}")
    return infos


# ---------------------------------------------------------------------------
# aiohttp
# ---------------------------------------------------------------------------

class PublicOnlyResolver(AbstractResolver):
    """An aiohttp resolver that returns only checked public addresses."""

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET) -> List[Any]:
        loop = asyncio.get_running_loop()
        infos = await loop.run_in_executor(None, resolve_public, host, port, family)
        return [
            {
                "hostname": host,
                "host": sockaddr[0],
                "port": sockaddr[1],
                "family": af,
                "proto": proto,
                "flags": socket.AI_NUMERICHOST | socket.AI_NUMERICSERV,
            }
            for af, _type, proto, _canon, sockaddr in infos
        ]

    async def close(self) -> None:
        return None


def public_only_connector() -> aiohttp.TCPConnector:
    """A TCPConnector whose lookups go through PublicOnlyResolver. Call inside a coroutine."""
    return aiohttp.TCPConnector(resolver=PublicOnlyResolver())


# ---------------------------------------------------------------------------
# requests / urllib3
# ---------------------------------------------------------------------------

def public_requests_session():
    """A requests Session that connects only to checked public addresses.

    ``trust_env`` is off, so proxy variables and .netrc in the environment are not
    used, and the adapter refuses an explicit proxy for the same reason.
    """
    import requests

    session = requests.Session()
    session.trust_env = False
    adapter = _public_only_adapter_class()()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


_ADAPTER_CLASS = None


def _public_only_adapter_class():
    """Build the adapter class on first use, so importing this module needs neither
    requests nor urllib3."""
    global _ADAPTER_CLASS
    if _ADAPTER_CLASS is not None:
        return _ADAPTER_CLASS

    from requests.adapters import HTTPAdapter
    from urllib3.connection import HTTPConnection, HTTPSConnection
    from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool
    from urllib3.exceptions import ConnectTimeoutError, NameResolutionError, NewConnectionError

    class _PublicOnlyConnectionMixin:
        def _new_conn(self):
            # urllib3 connects to self._dns_host (the hostname) and looks it up
            # itself. Look it up here instead, check every answer, then let urllib3
            # connect to each checked address in turn by swapping _dns_host.
            # In urllib3 2.x `host` is a property that returns _dns_host, so during
            # the swap self.host is the IP. SNI and the certificate check still use
            # the hostname only because HTTPSConnection.connect reads self.host for
            # server_hostname after _new_conn() returns, and the finally below has
            # restored _dns_host by then. The Host header is built before connecting.
            # tests/test_public_net.py's TLS tests fail if that order changes.
            name = self._dns_host
            try:
                infos = resolve_public(name, self.port)
            except socket.gaierror as e:
                raise NameResolutionError(self.host, self, e) from e
            except UnsafeAddressError as e:
                raise NewConnectionError(self, f"Refused to connect: {e}") from e
            last: Optional[Exception] = None
            for info in infos:
                self._dns_host = info[4][0]
                try:
                    return super()._new_conn()
                except ConnectTimeoutError as e:
                    # NewConnectionError is a subclass, so a refused connection and a
                    # connect timeout both move on to the next checked address.
                    last = e
                finally:
                    self._dns_host = name
            assert last is not None
            raise last

    class _PublicHTTPConnection(_PublicOnlyConnectionMixin, HTTPConnection):
        pass

    class _PublicHTTPSConnection(_PublicOnlyConnectionMixin, HTTPSConnection):
        pass

    class _PublicHTTPPool(HTTPConnectionPool):
        ConnectionCls = _PublicHTTPConnection

    class _PublicHTTPSPool(HTTPSConnectionPool):
        ConnectionCls = _PublicHTTPSConnection

    class PublicOnlyAdapter(HTTPAdapter):
        def init_poolmanager(self, *args, **kwargs):
            super().init_poolmanager(*args, **kwargs)
            self.poolmanager.pool_classes_by_scheme = {
                "http": _PublicHTTPPool,
                "https": _PublicHTTPSPool,
            }

        def proxy_manager_for(self, proxy, **proxy_kwargs):
            raise UnsafeAddressError("a checked fetch does not go through a proxy")

    _ADAPTER_CLASS = PublicOnlyAdapter
    return _ADAPTER_CLASS


# ---------------------------------------------------------------------------
# Browser tiers: a local proxy that makes only checked connections
# ---------------------------------------------------------------------------

_HOP_BY_HOP = {b"connection", b"keep-alive", b"proxy-connection", b"proxy-authorization"}
# Not forwarded on the plain HTTP path. Expect: the proxy reads the whole body before
# it relays any response, so an interim 100 Continue could only arrive after the body.
# Without Expect the upstream sends none, and a client that asked for one sends its body
# when its own wait runs out.
_NOT_FORWARDED = _HOP_BY_HOP | {b"expect"}
_REFUSED = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
_BAD_GATEWAY = b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
_BAD_REQUEST = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
_TOO_LARGE = (b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\n"
              b"Connection: close\r\n\r\n")
_LENGTH_REQUIRED = b"HTTP/1.1 411 Length Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
_AUTH_REQUIRED = (b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                  b'Proxy-Authenticate: Basic realm="koi"\r\n'
                  b"Content-Length: 0\r\nConnection: close\r\n\r\n")


class PublicOnlyProxy:
    """A local HTTP proxy that connects only to checked public addresses.

    Use it as an async context manager and give the browser ``proxy.browser_proxy``.
    It listens on 127.0.0.1 on a free port and accepts only requests that carry its
    credentials (Basic Proxy-Authorization). The password is random and made for each
    proxy, so another local process cannot use the proxy while it runs. It answers
    CONNECT (HTTPS and websockets) by opening the checked connection and relaying
    bytes, and forwards one absolute-form plain HTTP request per connection with
    ``Connection: close`` and without ``Expect``: the request head, then exactly
    Content-Length body bytes, and nothing else the client sends. If the client sends
    more on that connection, the proxy stops: 502 when no response has been relayed
    yet, otherwise it closes the connection. A request head with a bare CR or LF gets
    400, a request without the credentials gets 407, a plain HTTP request with
    Transfer-Encoding gets 411, a refused host gets 403, a name that does not resolve
    or a failed connection gets 502.
    """

    def __init__(self, connect_timeout: float = 30.0, head_timeout: float = 30.0):
        self.connect_timeout = connect_timeout
        self.head_timeout = head_timeout
        self.url: Optional[str] = None
        self.username = "koi"
        self.password = secrets.token_urlsafe(32)
        self._credentials = base64.b64encode(
            f"{self.username}:{self.password}".encode("ascii"))
        self.refused = 0
        self.unauthorized = 0
        self._server: Optional[asyncio.base_events.Server] = None
        self._tasks: Set[asyncio.Task] = set()

    async def __aenter__(self) -> "PublicOnlyProxy":
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        return self

    @property
    def browser_proxy(self) -> Dict[str, str]:
        """Proxy settings for Playwright's ``proxy`` launch option and for Scrapling."""
        if self.url is None:
            raise RuntimeError("PublicOnlyProxy is not running")
        return {"server": self.url, "username": self.username, "password": self.password}

    def _check_credentials(self, header_block: bytes) -> Optional[bool]:
        """True when a Proxy-Authorization header carries this proxy's credentials,
        False when one carries other credentials, None when there is none."""
        found = False
        for line in header_block.split(b"\r\n"):
            name, sep, value = line.partition(b":")
            if not sep or name.strip().lower() != b"proxy-authorization":
                continue
            found = True
            scheme, _, token = value.strip().partition(b" ")
            if scheme.lower() == b"basic" and hmac.compare_digest(token.strip(), self._credentials):
                return True
        return False if found else None

    async def __aexit__(self, *exc) -> None:
        if self._server is None:
            return
        self._server.close()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(self._server.wait_closed(), 5)
        except asyncio.TimeoutError:
            logger.warning("browser_proxy: server did not close within 5 s")
        self._server = None

    async def _open(self, host: str, port: int) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        loop = asyncio.get_running_loop()
        infos = await loop.run_in_executor(None, resolve_public, host, port)
        last: Optional[Exception] = None
        for info in infos:
            try:
                return await asyncio.wait_for(
                    asyncio.open_connection(info[4][0], port), self.connect_timeout)
            except (OSError, asyncio.TimeoutError) as e:
                last = e
        raise ConnectionError(f"could not connect to {host!r}: {last}")

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        up_writer: Optional[asyncio.StreamWriter] = None
        host = ""
        try:
            try:
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), self.head_timeout)
            except asyncio.LimitOverrunError:
                writer.write(_TOO_LARGE)
                return
            except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                return

            lines = head[:-4].split(b"\r\n")
            if (any(b"\r" in line or b"\n" in line for line in lines)
                    or any(line[:1] in (b" ", b"\t") for line in lines[1:])):
                # A bare CR or LF, or a folded header line (RFC 9112 5.2 obs-fold): an
                # upstream could read it differently from this proxy and see a header
                # the proxy never checked, or join it to a header the proxy dropped.
                writer.write(_BAD_REQUEST)
                return
            request_line, _, header_block = head[:-4].partition(b"\r\n")
            parts = request_line.split(b" ")
            if len(parts) != 3:
                writer.write(_BAD_REQUEST)
                return
            method, target, version = parts
            credentials = self._check_credentials(header_block)
            if credentials is not True:
                self.unauthorized += 1
                if credentials is None:
                    # Browsers send credentials only after a 407, so this is normal.
                    logger.debug("browser_proxy: asked for credentials")
                else:
                    logger.warning("browser_proxy_unauthorized: wrong credentials")
                writer.write(_AUTH_REQUIRED)
                return

            if method == b"CONNECT":
                try:
                    dest = urlsplit("//" + target.decode("latin-1"))
                    host, port = dest.hostname or "", dest.port
                except ValueError:  # a port that is not a number in 0-65535
                    writer.write(_BAD_REQUEST)
                    return
                if not host or port is None:
                    writer.write(_BAD_REQUEST)
                    return
                up_reader, up_writer = await self._open(host, port)
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
            else:
                try:
                    dest = urlsplit(target.decode("latin-1"))
                    host = dest.hostname or ""
                    port = dest.port or 80
                except ValueError:  # a port that is not a number in 0-65535
                    writer.write(_BAD_REQUEST)
                    return
                if dest.scheme != "http" or not host:
                    writer.write(_BAD_REQUEST)
                    return
                try:
                    length = _body_length(header_block)
                except ValueError:
                    writer.write(_BAD_REQUEST)
                    return
                if length is None:
                    writer.write(_LENGTH_REQUIRED)
                    return
                path = dest.path or "/"
                if dest.query:
                    path += "?" + dest.query
                kept = [line for line in header_block.split(b"\r\n")
                        if line and line.split(b":", 1)[0].strip().lower() not in _NOT_FORWARDED]
                up_reader, up_writer = await self._open(host, port)
                up_writer.write(b" ".join([method, path.encode("latin-1"), version]) + b"\r\n"
                                + b"".join(line + b"\r\n" for line in kept)
                                + b"Connection: close\r\n\r\n")
                await _copy_exactly(reader, up_writer, length)
                await up_writer.drain()
                # One request per connection. Whatever the client sends after this
                # request's body is never relayed, so a client that reuses the
                # connection cannot send a second request, which would carry the proxy
                # credentials and might name another host, to this upstream.
                await _relay_response(reader, up_reader, writer)
                return

            await asyncio.gather(_relay(reader, up_writer), _relay(up_reader, writer),
                                 return_exceptions=True)
        except UnsafeAddressError as e:
            self.refused += 1
            logger.warning("browser_proxy_blocked: %r (%s)", host, e)
            writer.write(_REFUSED)
        except (socket.gaierror, ConnectionError, OSError) as e:
            logger.info("browser_proxy: %r not reachable (%s)", host, type(e).__name__)
            writer.write(_BAD_GATEWAY)
        finally:
            for w in (up_writer, writer):
                if w is not None:
                    try:
                        w.close()
                    except Exception:
                        pass
            if task is not None:
                self._tasks.discard(task)


def _body_length(header_block: bytes) -> Optional[int]:
    """The request body length from Content-Length (0 when absent).

    None when the request has Transfer-Encoding, whose body length the proxy does not
    parse. ValueError for a Content-Length that is not one non-negative integer.
    """
    values = set()
    for line in header_block.split(b"\r\n"):
        name, sep, value = line.partition(b":")
        if not sep:
            continue
        name = name.strip().lower()
        if name == b"transfer-encoding":
            return None
        if name == b"content-length":
            values.add(value.strip())
    if not values:
        return 0
    if len(values) != 1:
        raise ValueError("conflicting Content-Length headers")
    value = values.pop()
    if not value.isdigit():
        raise ValueError("Content-Length is not a non-negative integer")
    return int(value)


async def _copy_exactly(src: asyncio.StreamReader, dst: asyncio.StreamWriter, n: int) -> None:
    """Copy exactly ``n`` bytes from src to dst. ConnectionError if src ends first."""
    while n > 0:
        data = await src.read(min(n, 65536))
        if not data:
            raise ConnectionError("client closed before sending the whole body")
        dst.write(data)
        await dst.drain()
        n -= len(data)


async def _relay_response(reader: asyncio.StreamReader, up_reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
    """Relay the upstream's response to the client until the upstream closes.

    The client may send nothing more on this connection. If it does (a second request
    on a reused connection, or bytes past the stated body), stop at once: answer 502
    when none of the response has been relayed yet, otherwise just return so the caller
    closes the connection. Either way the client does not wait on a connection that will
    never read its next request, for as long as an upstream that ignores
    ``Connection: close`` keeps it open.
    """
    relayed = False

    async def response() -> None:
        nonlocal relayed
        while True:
            data = await up_reader.read(65536)
            if not data:
                return
            relayed = True
            writer.write(data)
            await writer.drain()

    relay = asyncio.ensure_future(response())
    watch: Optional[asyncio.Future] = asyncio.ensure_future(reader.read(1))
    try:
        while True:
            done, _ = await asyncio.wait({t for t in (relay, watch) if t is not None},
                                         return_when=asyncio.FIRST_COMPLETED)
            if watch is not None and watch in done:
                try:
                    extra = watch.result()
                except (ConnectionError, OSError):
                    return  # the client is gone
                if extra:
                    logger.info("browser_proxy: client sent more after its request; closing")
                    if not relayed:
                        writer.write(_BAD_GATEWAY)
                    return
                watch = None  # the client finished sending; keep relaying
            if relay in done:
                relay.result()
                return
    finally:
        pending = []
        for t in (relay, watch):
            if t is None:
                continue
            if not t.done():
                t.cancel()
                pending.append(t)
            elif not t.cancelled():
                t.exception()  # retrieved, so asyncio does not log it as unhandled
        await asyncio.gather(*pending, return_exceptions=True)


async def _relay(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
    try:
        while True:
            data = await src.read(65536)
            if not data:
                break
            dst.write(data)
            await dst.drain()
    finally:
        try:
            if dst.can_write_eof():
                dst.write_eof()
        except (OSError, RuntimeError):
            pass
