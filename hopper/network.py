"""Direct HTTPS connections to public DNS names, including registry downloads."""

from contextlib import contextmanager
from contextvars import ContextVar
import http.client
import ipaddress
import os
import re
import socket
import ssl
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit


_deadline = ContextVar("rpc_deadline", default=None)


@contextmanager
def request_budget(seconds):
    token = _deadline.set(time.monotonic() + seconds)
    try:
        yield
    finally:
        _deadline.reset(token)


class DeadlineExceeded(Exception):
    """An inbound request exhausted its shared budget."""


def remaining_budget():
    return (_deadline.get() or float("inf")) - time.monotonic()


class NetworkError(OSError):
    pass


_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_PATH = re.compile(r"(?:/[A-Za-z0-9._~/-]*)?")
_TRANSITION = tuple(map(ipaddress.ip_network, (
    "::ffff:0:0/96", "64:ff9b::/96", "64:ff9b:1::/48", "2002::/16", "2001::/32",
)))


def public_url(url):
    """Canonicalize the credential-free URL format accepted from operators and registries."""
    if not isinstance(url, str) or len(url) > 2048 or not url.isascii():
        raise ValueError("invalid endpoint URL")
    if any(ord(char) <= 32 or ord(char) == 127 for char in url):
        raise ValueError("invalid endpoint URL")
    parts = urlsplit(url)
    host = parts.hostname or ""
    if (parts.scheme != "https" or parts.netloc.lower() not in {host, host + ":443"}
            or "?" in url or "#" in url or not _PATH.fullmatch(parts.path)
            or len(host) > 253 or "." not in host or not host.rsplit(".", 1)[1].isalpha()
            or not all(_LABEL.fullmatch(label) for label in host.split("."))):
        raise ValueError("expected a public HTTPS endpoint")
    return "https://" + host + (parts.path or "/")


def public_addresses(host):
    addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    if not addresses:
        raise NetworkError("no address")
    for family, _, _, _, sockaddr in addresses:
        ip = ipaddress.ip_address(sockaddr[0])
        if (family not in (socket.AF_INET, socket.AF_INET6) or not ip.is_global
                or ip.is_multicast or ip.is_reserved or any(ip in prefix for prefix in _TRANSITION)):
            raise NetworkError("endpoint resolved outside public unicast space")
    return addresses


class _PublicTLS(http.client.HTTPSConnection):
    def connect(self):
        deadline = time.monotonic() + self.timeout
        for family, kind, proto, _, sockaddr in public_addresses(self.host):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            raw = socket.socket(family, kind, proto)
            try:
                raw.settimeout(remaining)
                raw.connect(sockaddr)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("connection deadline exceeded")
                raw.settimeout(remaining)
                self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
                return
            except OSError:
                raw.close()
        raise NetworkError("public HTTPS connection failed")


def _expire(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class PublicNetwork:
    def __init__(self):
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.context.load_default_certs()

    @contextmanager
    def open(self, request, timeout=5):
        parts = urlsplit(public_url(request.full_url))
        deadline = min(time.monotonic() + timeout, _deadline.get() or float("inf"))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DeadlineExceeded("request time budget exhausted")
        conn = _PublicTLS(parts.hostname, timeout=remaining, context=self.context)
        try:
            conn.connect()
            # HTTPConnection may hand its last descriptor to a response. Keep a duplicate
            # so the deadline can interrupt a peer trickling headers or body bytes.
            with socket.socket(fileno=os.dup(conn.sock.fileno())) as watchdog_socket:
                timer = threading.Timer(max(0, deadline - time.monotonic()), _expire, args=(watchdog_socket,))
                timer.daemon = True
                timer.start()
                try:
                    conn.request(request.get_method(), parts.path, request.data, dict(request.header_items()))
                    with conn.getresponse() as response:
                        if not 200 <= response.status < 300:
                            raise HTTPError("upstream", response.status, "upstream HTTP error", response.headers, None)
                        yield response
                        if time.monotonic() >= deadline:
                            raise TimeoutError("upstream deadline exceeded")
                        if response.length:
                            raise NetworkError("upstream response ended before its declared length")
                finally:
                    timer.cancel()
        except (OSError, http.client.HTTPException):
            if remaining_budget() <= 0:
                raise DeadlineExceeded("request time budget exhausted") from None
            raise
        finally:
            conn.close()
