"""Exercise the production gateway over HTTP with two local simulated operators."""

import http.client
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from urllib.request import ProxyHandler, build_opener

from hopper.chain import Chain
from hopper.gateway import Gateway, MAX_BATCH, MAX_BODY, Server
from hopper.routing import Router, Transport
from hopper.storage import Store


HEADER = {"number": "0x7", "hash": "0x" + "7" * 64, "parentHash": "0x" + "6" * 64}
ADDRESS = "0x" + "a" * 40


def call(method, params=None, ident=1):
    return {"jsonrpc": "2.0", "method": method, "params": params or [], "id": ident}


class OperatorHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method, params = request["method"], request["params"]
        with self.server.lock:
            self.server.calls.append((method, params))
            balance = self.server.balance
        if method == "eth_gasPrice":
            if self.server.fail_once is not None and not self.server.fail_once.is_set():
                self.server.fail_once.set()
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if self.server.hold is not None:
                started, release = self.server.hold
                started.set()
                release.wait(3)
        reply = {"jsonrpc": "2.0", "id": request["id"]}
        if method == "eth_chainId":
            reply["result"] = "0x1"
        elif method in ("eth_getBlockByHash", "eth_getBlockByNumber"):
            reply["result"] = HEADER
        elif method == "eth_getBalance":
            reply["result"] = balance
        elif method == "eth_blockNumber":
            reply["result"] = HEADER["number"]
        elif method == "eth_gasPrice":
            reply["result"] = "0x8"
        elif method == "eth_estimateGas":
            reply["error"] = {"code": 3, "message": "reverted with diagnostic context",
                              "data": self.server.revert_data}
        elif method == "eth_call":
            reply["error"] = {"code": -32000, "message": "provider debug details"}
        else:
            reply["error"] = {"code": -32601, "message": "unsupported"}
        body = json.dumps(reply).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class GatewayTests(unittest.TestCase):
    def serve(self, server):
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": .01}, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            self.assertFalse(thread.is_alive())

        self.addCleanup(stop)
        return server

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(Path(directory.name) / "state.db", 1)
        self.addCleanup(self.store.close)
        self.operators = []
        endpoints = []
        for name in ("alpha", "bravo"):
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), OperatorHandler)
            upstream.revert_data = "0x0102"
            upstream.calls = []
            upstream.lock = threading.Lock()
            upstream.balance = "0x1a"
            upstream.fail_once = None
            upstream.hold = None
            self.operators.append(self.serve(upstream))
            endpoints.append((f"http://127.0.0.1:{upstream.server_port}/", name))
        opener = build_opener(ProxyHandler({}))
        self.router = Router(endpoints, 1, transport=Transport(opener.open),
                             rate=1000, burst=128, backoff_base=30)
        self.chain = Chain(self.router, self.store)
        self.app = Gateway(self.router, self.chain, self.store)
        self.server = self.serve(Server(("127.0.0.1", 0), self.app))

    def request(self, method, path="/", body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)
        try:
            conn.request(method, path, body, headers or {})
            response = conn.getresponse()
            self.assertEqual(response.getheader("Cache-Control"), "no-store")
            return response.status, response.read()
        finally:
            conn.close()

    def rpc(self, data):
        status, body = self.request("POST", body=json.dumps(data),
                                    headers={"Content-Type": "application/json"})
        return status, json.loads(body) if body else None

    def count_upstream(self, method):
        return sum(sum(m == method for m, _ in op.calls) for op in self.operators)

    def test_health_and_metrics_track_validated_readiness_and_requests(self):
        status, body = self.request("GET", "/readyz")
        self.assertEqual((status, json.loads(body)), (503, {"ready": False}))
        self.assertEqual(self.request("GET", "/healthz")[0], 200)
        self.assertEqual(self.rpc(call("eth_blockNumber"))[1]["error"]["code"], -32099)
        self.router.probe()
        self.assertEqual(self.request("GET", "/readyz")[0], 200)
        self.assertEqual(self.rpc(call("eth_blockNumber")),
                         (200, {"id": 1, "jsonrpc": "2.0", "result": "0x7"}))
        self.app.worker_result("index", True)
        status, body = self.request("GET", "/metrics")
        self.assertEqual(status, 200)
        self.assertIn(b"rpchopper_ready_endpoints 2\n", body)
        self.assertIn(b'rpchopper_requests_total{outcome="ok"} 1\n', body)
        self.assertIn(b'rpchopper_requests_total{outcome="unavailable"} 1\n', body)
        self.assertIn(b'rpchopper_worker_successes{worker="index"} 1\n', body)
        status, body = self.request("GET", "/status")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["workers"]["index"]["errors"], 0)
        self.assertNotIn(b"127.0.0.1", body)
        self.assertEqual(self.request("GET", "/missing")[0], 404)

    def test_batch_and_notifications_and_upstream_errors(self):
        self.router.probe()
        probe_reads = self.count_upstream("eth_blockNumber")
        notice = call("eth_blockNumber")
        del notice["id"]
        batch = [notice, call("eth_blockNumber", ident="height"), 7,
                 call("eth_sendRawTransaction", ident=2), call("eth_call", ident=3)]
        status, replies = self.rpc(batch)
        self.assertEqual(status, 200)
        self.assertEqual([r["id"] for r in replies], ["height", None, 2, 3])
        self.assertEqual(replies[0]["result"], "0x7")
        self.assertEqual([r["error"]["code"] for r in replies[1:]], [-32600, -32601, -32000])
        self.assertNotIn("provider debug details", replies[-1]["error"]["message"])
        self.assertEqual(self.count_upstream("eth_sendRawTransaction"), 0)
        self.assertEqual(self.rpc([notice, notice]), (204, None))
        self.assertEqual(self.rpc(notice), (204, None))
        self.assertEqual(self.count_upstream("eth_blockNumber") - probe_reads, 5)
        for batch in [[], [notice] * (MAX_BATCH + 1)]:
            self.assertEqual(self.rpc(batch)[1]["error"]["code"], -32600)
        self.assertEqual(self.rpc(call("eth_blockNumber", ident=True))[1]["error"]["code"],
                         -32600)
        for method in ("eth_blockNumber", "hopper_verified"):
            for params in ({"named": 1}, 7):
                bad_params = {**call(method), "params": params}
                self.assertEqual(self.rpc(bad_params)[1]["error"]["code"], -32602)

    def test_gateway_uses_persistent_hash_cache_and_rechecks_independent_votes(self):
        self.router.probe()
        pinned = call("eth_getBalance", [ADDRESS, {"blockHash": HEADER["hash"]}])
        self.assertEqual(self.rpc(pinned)[1]["result"], "0x1a")
        self.assertEqual(self.rpc(pinned)[1]["result"], "0x1a")
        self.assertEqual(self.count_upstream("eth_getBalance"), 1)
        self.assertEqual(self.store.stats()["cache_hits"], 1)

        self.assertEqual(self.rpc(call("hopper_finalized"))[1]["result"], HEADER)
        verified = call("hopper_verified", ["eth_getBalance", [ADDRESS, "finalized"]])
        self.assertEqual(self.rpc(verified)[1]["result"], "0x1a")
        for op in self.operators:
            self.assertIn(("eth_getBalance", [ADDRESS, {"blockHash": HEADER["hash"],
                                                        "requireCanonical": True}]), op.calls)
        self.chain.index_step()
        self.assertEqual(self.rpc(call("hopper_indexedHeader", [7]))[1]["result"], HEADER)
        self.assertIsNone(self.rpc(call("hopper_indexedHeader", [3]))[1]["result"])
        with self.operators[-1].lock:
            self.operators[-1].balance = "0x2"
        self.assertEqual(self.rpc(verified)[1]["error"]["code"], -32099)
        self.assertEqual(self.rpc(pinned)[1]["result"], "0x1a")

    def test_failover_and_overlapping_clients_share_one_successful_retry(self):
        self.router.probe()
        failed, entered, release = threading.Event(), threading.Event(), threading.Event()
        for op in self.operators:
            op.fail_once = failed
            op.hold = entered, release
        with ThreadPoolExecutor(max_workers=2) as pool:
            leader = pool.submit(self.rpc, call("eth_gasPrice", ident="first"))
            try:
                self.assertTrue(entered.wait(2))
                follower = pool.submit(self.rpc, call("eth_gasPrice", ident="second"))
                deadline = time.monotonic() + 2
                while self.store.stats()["dedup_hits"] == 0 and time.monotonic() < deadline:
                    time.sleep(.005)
            finally:
                release.set()
            for future, ident in [(leader, "first"), (follower, "second")]:
                self.assertEqual(future.result(timeout=3),
                                 (200, {"id": ident, "jsonrpc": "2.0", "result": "0x8"}))
        self.assertEqual(self.store.stats()["dedup_hits"], 1)
        self.assertEqual(self.count_upstream("eth_gasPrice"), 2)
        self.assertEqual(self.router.status()["ready_count"], 1)

    def test_safe_evm_revert_data_and_bounded_json(self):
        self.router.probe()
        result = self.rpc(call("eth_estimateGas", [{}]))[1]
        self.assertEqual(result["error"], {"code": 3, "message": "Execution reverted", "data": "0x0102"})
        for operator in self.operators:
            operator.revert_data = {"untrusted": "verbose diagnostics"}
        self.assertNotIn("data", self.rpc(call("eth_estimateGas", [{}]))[1]["error"])
        deep = b"[" * 68 + b"0" + b"]" * 68
        status, reply = self.request("POST", body=deep, headers={"Content-Type": "application/json"})
        self.assertEqual((status, json.loads(reply)["error"]["code"]), (200, -32700))

    def test_input_validation_and_message_boundaries(self):
        for body in [b"?", b'{"id":1,"id":7}', b'{"value":NaN}', b'\xff']:
            with self.subTest(body=body):
                status, reply = self.request("POST", body=body,
                                             headers={"Content-Type": "application/json"})
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(reply)["error"]["code"], -32700)
        self.assertEqual(self.request("POST", body=b"{}")[0], 415)
        json_headers = {"Content-Type": "application/json"}
        self.assertEqual(self.request("POST", body=b"{}", headers={**json_headers,
                                                                    "Origin": "null"})[0], 403)
        self.assertEqual(self.request("POST", path="/missing", body=b"{}", headers=json_headers)[0],
                         404)
        cases = [([], 400), ([("Content-Length", "-1")], 400),
                 ([("Content-Length", "0"), ("Content-Length", "0")], 400),
                 ([("Transfer-Encoding", "chunked")], 400),
                 ([("Content-Length", str(MAX_BODY + 1))], 413)]
        for fields, expected in cases:
            with self.subTest(fields=fields):
                conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)
                try:
                    conn.putrequest("POST", "/")
                    conn.putheader("Content-Type", "application/json")
                    for field, value in fields:
                        conn.putheader(field, value)
                    conn.endheaders()
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, expected)
                finally:
                    conn.close()


if __name__ == "__main__":
    unittest.main()
