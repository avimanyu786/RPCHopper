"""Bounded HTTP JSON-RPC ingress and low-cardinality operational counters."""

from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import re
import socket
import threading
import time

from .network import DeadlineExceeded, request_budget
from .protocol import decode_json
from .routing import READ_METHODS, RpcError, Unavailable


MAX_BODY = 256 * 1024
MAX_BATCH = 16
MAX_REPLY = 12 * 1024 * 1024
BUCKETS = (.01, .05, .25, 1, 5, 30)


def encode(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode("ascii")


def error(code, message, ident=None):
    return {"jsonrpc": "2.0", "id": ident, "error": {"code": code, "message": message}}


class Gateway:
    def __init__(self, router, chain, store):
        self.router = router
        self.chain = chain
        self.store = store
        self.lock = threading.Lock()
        self.counts = Counter()
        self.buckets = Counter()
        self.elapsed = 0.0
        self.workers = {}

    def worker_result(self, name, success, result=None):
        now = int(time.time())
        with self.lock:
            state = self.workers.setdefault(name, {"successes": 0, "errors": 0, "last_ok": None})
            state["successes" if success else "errors"] += 1
            state["last_run"] = now
            if success:
                state["last_ok"] = now
                if name == "index" and result is not None:
                    state["finalized_height"] = result["finalized"]
                    tip = result["tip"]
                    state["lag_blocks"] = max(0, result["finalized"] - tip) if tip is not None else None

    def status(self):
        with self.lock:
            snapshot = {"requests": dict(self.counts), "workers": {k: v.copy() for k, v in self.workers.items()}}
        snapshot["routing"] = self.router.status()
        snapshot["storage"] = self.store.stats()
        snapshot["chain"] = self.chain.status()
        return snapshot

    def metrics(self):
        state = self.status()
        with self.lock:
            count = sum(self.counts.values())
            lines = ["# TYPE rpchopper_request_duration_seconds histogram"]
            for bound in BUCKETS:
                lines.append(f'rpchopper_request_duration_seconds_bucket{{le="{bound}"}} {self.buckets[bound]}')
            lines.extend([f'rpchopper_request_duration_seconds_bucket{{le="+Inf"}} {count}',
                          f"rpchopper_request_duration_seconds_sum {self.elapsed:.6f}",
                          f"rpchopper_request_duration_seconds_count {count}"])
        lines.append(f'rpchopper_ready_endpoints {state["routing"]["ready_count"]}')
        lines.append(f'rpchopper_cooldown_store_errors_total {state["routing"]["cooldown_store_errors"]}')
        states = Counter(endpoint["state"] for endpoint in state["routing"]["endpoints"])
        for key, value in sorted(states.items()):
            lines.append(f'rpchopper_endpoints{{state="{key}"}} {value}')
        for outcome, value in state["requests"].items():
            lines.append(f'rpchopper_requests_total{{outcome="{outcome}"}} {value}')
        for key, value in state["storage"].items():
            if type(value) in (int, float):
                lines.append(f"rpchopper_storage_{key} {value}")
        for key, value in state["chain"].items():
            lines.append(f"rpchopper_chain_{key}_total {value}")
        for worker, data in state["workers"].items():
            for key, value in data.items():
                if value is not None:
                    lines.append(f'rpchopper_worker_{key}{{worker="{worker}"}} {value}')
        return ("\n".join(lines) + "\n").encode("ascii")

    def dispatch(self, method, params):
        if method == "hopper_finalized" and not params:
            return self.store.cached(method, params, self.chain.finalized)
        if method == "hopper_verified" and len(params) == 2:
            if isinstance(params[0], str) and isinstance(params[1], list):
                return self.store.cached(method, params, lambda: self.chain.verified(*params))
        if method == "hopper_indexedHeader" and len(params) == 1:
            height = params[0]
            if type(height) is int and 0 <= height < 2**63:
                return self.store.header(height)
        if method in ("hopper_finalized", "hopper_verified", "hopper_indexedHeader"):
            raise RpcError(-32602, "Invalid params")
        if method not in READ_METHODS:
            raise RpcError(-32601, "Method not found")
        if method == "eth_getLogs":
            if len(params) != 1 or not isinstance(params[0], dict):
                raise RpcError(-32602, "Invalid params")
            return self.store.cached(method, params, lambda: self.chain.logs(params[0]))
        return self.store.cached(method, params, lambda: self.router.call(method, params))

    def rpc(self, item):
        if (not isinstance(item, dict) or item.get("jsonrpc") != "2.0"
                or not isinstance(item.get("method"), str)
                or type(item.get("id")) not in (str, int, type(None))):
            return error(-32600, "Invalid Request")
        ident = item.get("id")
        params = item.get("params", [])
        start = time.monotonic()
        outcome = "ok"
        try:
            if not isinstance(params, list):
                raise RpcError(-32602, "Invalid params")
            result = self.dispatch(item["method"], params)
            reply = {"jsonrpc": "2.0", "id": ident, "result": result}
        except RpcError as exc:
            outcome = "rpc_error"
            msg = {-32601: "Method not found", -32602: "Invalid params", -32005: "Query limit exceeded"}
            reply = error(exc.code, msg.get(exc.code, "Upstream RPC error"), ident)
            evm_call = item["method"] in ("eth_call", "eth_estimateGas") or (
                item["method"] == "hopper_verified" and isinstance(params, list)
                and params and params[0] == "eth_call")
            if evm_call and (exc.code in (3, -32015) or "revert" in exc.message.lower()):
                reply["error"]["message"] = "Execution reverted"
                if (isinstance(exc.data, str) and len(exc.data) <= 32770
                        and re.fullmatch(r"0x(?:[a-fA-F0-9]{2})*", exc.data)):
                    reply["error"]["data"] = exc.data
        except (Unavailable, DeadlineExceeded):
            outcome = "unavailable"
            reply = error(-32099, "RPC temporarily unavailable or verification failed", ident)
        except Exception:
            outcome = "internal_error"
            logging.error("rpc_internal_error")
            reply = error(-32603, "Internal error", ident)
        finally:
            elapsed = time.monotonic() - start
            with self.lock:
                self.counts[outcome] += 1
                self.elapsed += elapsed
                for bound in BUCKETS:
                    self.buckets[bound] += elapsed <= bound
        return reply if "id" in item else None


class Server(ThreadingHTTPServer):
    daemon_threads = False
    allow_reuse_address = True
    request_queue_size = 64

    def __init__(self, address, gateway, max_clients=16):
        self.gateway = gateway
        self.slots = threading.BoundedSemaphore(max_clients)
        super().__init__(address, Handler)
        self.timeout = .5

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            try:
                request.settimeout(.1)
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        logging.warning("client_connection_error")


class Handler(BaseHTTPRequestHandler):
    server_version = "RPCHopper"
    sys_version = ""

    def log_message(self, *args):
        pass

    def handle(self):
        self.request.settimeout(8)
        # Bound total ingress time even when a client sends one byte every few seconds.
        self.ingress_timer = threading.Timer(12, self.expire_ingress)
        self.ingress_timer.daemon = True
        self.ingress_timer.start()
        try:
            super().handle()
        finally:
            self.ingress_timer.cancel()

    def expire_ingress(self):
        try:
            self.request.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def send(self, status, body=b"", kind="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self):
        app = self.server.gateway
        if self.path == "/healthz":
            self.send(200, b'{"alive":true}')
        elif self.path == "/readyz":
            ready = app.router.status()["ready_count"] > 0
            self.send(200 if ready else 503, encode({"ready": ready}))
        elif self.path == "/status":
            self.send(200, encode(app.status()))
        elif self.path == "/metrics":
            self.send(200, app.metrics(), "text/plain; version=0.0.4")
        else:
            self.send(404)

    def do_POST(self):
        if self.path != "/":
            return self.send(404)
        if self.headers.get("Origin") is not None:
            return self.send(403)
        if self.headers.get_content_type() != "application/json":
            return self.send(415)
        sizes = self.headers.get_all("Content-Length") or []
        if self.headers.get_all("Transfer-Encoding") or len(sizes) != 1:
            return self.send(400)
        if not sizes[0].isascii() or not sizes[0].isdecimal() or len(sizes[0]) > 9:
            return self.send(400)
        size = int(sizes[0])
        if size > MAX_BODY:
            return self.send(413)
        raw = self.rfile.read(size)
        self.ingress_timer.cancel()
        if len(raw) != size:
            return self.send(400)
        try:
            item = decode_json(raw)
        except (ValueError, RecursionError):
            return self.send(200, encode(error(-32700, "Parse error")))
        with request_budget(30):
            if isinstance(item, list) and 1 <= len(item) <= MAX_BATCH:
                parts = []
                total = 2
                for member in item:
                    reply = self.server.gateway.rpc(member)
                    if reply is not None:
                        part = encode(reply)
                        total += len(part) + 1
                        if total > MAX_REPLY:
                            return self.send(413, encode(error(-32005, "Batch result too large")))
                        parts.append(part)
                body = b"[" + b",".join(parts) + b"]" if parts else b""
            else:
                reply = self.server.gateway.rpc(item)
                body = encode(reply) if reply is not None else b""
        if len(body) > MAX_REPLY:
            return self.send(413, encode(error(-32005, "Result too large", item.get("id"))))
        self.send(200 if body else 204, body)
