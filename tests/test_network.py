import io
import json
import socket
import ssl
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request

from hopper.discovery import Catalogue
from hopper.network import DeadlineExceeded, NetworkError, PublicNetwork, public_addresses, public_url, request_budget
from hopper.routing import Transport


def address(ip, port=443):
    family = socket.AF_INET6 if ":" in ip else socket.AF_INET
    return (family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, port))


class TestPolicy(unittest.TestCase):
    def test_public_urls(self):
        self.assertEqual(public_url("https://RPC.Example.org:443/v1/rpc"), "https://rpc.example.org/v1/rpc")
        for url in ("http://rpc.example.org/", "https://127.0.0.1", "https://[::1]/",
                    "https://rpc.example.org:8080/", "https://a@rpc.example.org/",
                    "https://rpc.example.org/?key=example", "https://rpc.example.org/#",
                    "https://rpc.example.org/${DEMO}", "https://rpc.example.org/\n",
                    "https://rpc.example.org/%00", "https://localhost", None):
            with self.subTest(url=url), self.assertRaises(ValueError):
                public_url(url)

    def test_every_dns_answer_must_be_public_unicast(self):
        for ip in ("127.0.0.1", "10.0.0.1", "169.254.169.254", "100.64.0.1", "224.0.0.1",
                   "::1", "fe80::1", "fd01::1", "ff05::1", "::ffff:127.0.0.1",
                   "64:ff9b::7f00:1", "2002:7f00:1::"):
            with self.subTest(ip=ip), patch("socket.getaddrinfo", return_value=[address("1.1.1.1"), address(ip)]):
                with self.assertRaises(NetworkError):
                    public_addresses("rpc.example.org")
        with patch("socket.getaddrinfo", return_value=[address("1.1.1.1")]):
            self.assertEqual(public_addresses("rpc.example.org"), [address("1.1.1.1")])

    def test_registry_snapshot_and_failure_retention(self):
        fetch = Mock()
        catalogue = Catalogue(10, [("https://first.example.org", "team")], fetch)
        router = Mock()

        def refresh(record):
            fetch.return_value = io.BytesIO(json.dumps(record).encode())
            return catalogue.refresh(router)

        record = {"chainId": 10, "rpc": ["wss://rpc.example.org", "https://first.example.org/path",
                                          "https://new.example.org", "https://new.example.org/alias",
                                          "https://rpc.example.org/${KEY}", {}]}
        self.assertEqual(refresh(record), 1)
        router.reconcile_discovered.assert_called_once_with(["https://new.example.org/"])
        self.assertTrue(fetch.call_args.args[0].full_url.endswith("eip155-10.json"))
        with self.assertRaises(ValueError):
            refresh(dict(record, chainId=True))
        fetch.return_value = io.BytesIO(b"x" * 262145)
        with self.assertRaises(ValueError):
            catalogue.refresh(router)
        self.assertEqual(router.reconcile_discovered.call_count, 1)
        refresh(dict(record, rpc=[]))
        router.reconcile_discovered.assert_called_with([])
        refresh(dict(record, rpc=[f"https://r{i}.example.org" for i in range(100)]))
        self.assertEqual(len(router.reconcile_discovered.call_args.args[0]), 31)

    def test_duplicate_seed_identity_and_unknown_operator(self):
        for seeds in ([("https://node.example.org", "a"), ("https://node.example.org:443/path", "b")],
                      [("https://node.example.org", "unverified")], [("https://node.example.org", "a=b")]):
            with self.assertRaises(ValueError):
                Catalogue(1, seeds, Mock())


class FixtureHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        body = json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": "0x1"}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "https://other.example.org/")
        elif self.path == "/truncated":
            self.send_response(200)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"{}")
            return
        elif self.path == "/slow":
            self.send_response(200)
            self.send_header("Content-Length", "1000")
            self.end_headers()
            self.server.finish_slow.wait(2)
            return
        else:
            self.send_response(429)
            self.send_header("Retry-After", "137")
        self.end_headers()


class TestTLS(unittest.TestCase):
    """Exercise the production HTTPS client with a fresh, container-local test CA."""

    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cert = Path(directory.name, "cert.pem")
        fixture_key = Path(directory.name, "fixture.pem")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-noenc",
                        "-keyout", fixture_key, "-out", cert, "-days", "1",
                        "-subj", "/CN=node.example.org", "-addext", "subjectAltName=DNS:node.example.org"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_context.load_cert_chain(cert, fixture_key)
        cls.network = PublicNetwork()
        cls.network.context.load_verify_locations(cafile=cert)
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
        cls.server.finish_slow = threading.Event()
        cls.server.socket = server_context.wrap_socket(cls.server.socket, server_side=True)
        cls.thread = threading.Thread(target=cls.server.serve_forever)
        cls.thread.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(cls.thread.join)
        cls.addClassCleanup(cls.server.shutdown)
        cls.addClassCleanup(cls.server.finish_slow.set)

    def setUp(self):
        # Replace only address selection. TLS SNI, hostname checks and I/O use production code.
        pinned = [address("127.0.0.1", self.server.server_port)]
        self.resolver = self.enterContext(patch("hopper.network.public_addresses", return_value=pinned))

    def test_verified_tls_and_request_id(self):
        result = Transport(self.network.open)("https://node.example.org/rpc", "eth_chainId", [])
        self.assertEqual(result, "0x1")
        self.resolver.assert_called_once_with("node.example.org")

    def test_tls_checks_hostname(self):
        with self.assertRaises(NetworkError), self.network.open(Request("https://wrong.example.org")):
            pass

    def test_redirect_blocked_and_retry_headers_preserved(self):
        for path, status in (("redirect", 302), ("limited", 429)):
            with self.assertRaises(HTTPError) as ctx:
                with self.network.open(Request("https://node.example.org/" + path)):
                    pass
            self.assertEqual(ctx.exception.code, status)
            if status == 429:
                self.assertEqual(ctx.exception.headers.get("Retry-After"), "137")
            ctx.exception.close()
        self.assertEqual(self.resolver.call_count, 2)

    def test_rejects_truncated_http_body(self):
        with self.assertRaises(NetworkError):
            with self.network.open(Request("https://node.example.org/truncated")) as response:
                response.read(100)

    def test_inbound_budget_interrupts_long_body(self):
        with self.assertRaises(DeadlineExceeded), request_budget(.2):
            with self.network.open(Request("https://node.example.org/slow")) as response:
                response.read(1000)
