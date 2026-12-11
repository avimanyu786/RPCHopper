import io
import json
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from email.utils import formatdate
from hashlib import sha256
from unittest.mock import patch
from urllib.error import HTTPError

from hopper.network import DeadlineExceeded, request_budget
from hopper.routing import Router, RpcError, Transport, Unavailable, UpstreamFailure


class Reply(io.BytesIO):
    status = 200
    headers = {}


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.url = "https://rpc.example/"
        self.method = "eth_blockNumber"

    def invoke(self, body, *, limit=128, method=None):
        def opener(request, *, timeout):
            self.assertEqual(timeout, 5.0)
            self.assertEqual(request.full_url, self.url)
            data = json.loads(request.data)
            self.assertEqual(data["method"], method or self.method)
            return Reply(body(data["id"]))
        return Transport(opener, max_response_bytes=limit)(self.url, method or self.method, [])

    def test_success_and_application_error(self):
        self.assertIsNone(self.invoke(lambda i: json.dumps(
            {"id": i, "jsonrpc": "2.0", "result": None}).encode()))
        with self.assertRaises(RpcError) as caught:
            self.invoke(lambda i: json.dumps({"id": i, "jsonrpc": "2.0", "error": {
                "code": 3, "message": "execution reverted", "data": "0x"}}).encode(), limit=1024)
        self.assertEqual((caught.exception.code, caught.exception.data), (3, "0x"))

    def test_malformed_protocol_and_byte_limits(self):
        invalid = [
            lambda i: b"{",
            lambda i: b"x" * 129,
            lambda i: b'{"jsonrpc":"2.0","result":4,"id":"different"}',
            lambda i: ('{"jsonrpc":"2.0","result":4,"error":null,"id":"%s"}' % i).encode(),
            lambda i: ('{"jsonrpc":"2.0","error":{"code":true,"message":"x"},"id":"%s"}' % i).encode(),
            lambda i: ('{"jsonrpc":"2.0","result":1e999,"id":"%s"}' % i).encode(),
            lambda i: ('{"jsonrpc":"2.0","result":NaN,"id":"%s"}' % i).encode(),
            lambda i: ('{"jsonrpc":"2.0","result":0,"result":1,"id":"%s"}' % i).encode(),
        ]
        for sample in invalid:
            with self.subTest(sample=sample), self.assertRaises(UpstreamFailure):
                self.invoke(sample)
        with self.assertRaises(RpcError) as caught:
            self.invoke(lambda i: b"x" * 129, method="eth_getLogs")
        self.assertEqual(caught.exception.code, -32005)

    def test_http_retry_after_dates_seconds_and_range_error(self):
        def transport(status, value):
            def opener(request, *, timeout):
                raise HTTPError("upstream", status, "rate", {"Retry-After": value}, None)
            return Transport(opener)

        with patch("hopper.routing.time.time", return_value=1000):
            for value in ("123", formatdate(1123, usegmt=True)):
                with self.subTest(value=value), self.assertRaises(UpstreamFailure) as caught:
                    transport(429, value)(self.url, self.method, [])
                self.assertEqual(caught.exception.retry_after, 123)
                self.assertTrue(caught.exception.rate_limited)
        with self.assertRaises(RpcError) as caught:
            transport(413, "")(self.url, "eth_getLogs", [])
        self.assertEqual(caught.exception.code, -32005)
        for status in (400, 422):
            with self.subTest(status=status), self.assertRaises(RpcError) as caught:
                transport(status, "")(self.url, self.method, [])
            self.assertEqual(caught.exception.code, -32602)


class Clock:
    def __init__(self):
        self.now = 1.0

    def __call__(self):
        return self.now

    def advance(self, n):
        self.now += n


class Holds:
    def __init__(self):
        self.saved = {}
        self.readable = True
        self.writable = True

    def cooldowns(self):
        if not self.readable:
            raise OSError("read failed")
        return dict(self.saved)

    def hold(self, key, expiry):
        if not self.writable:
            raise OSError("write failed")
        self.saved[key] = max(expiry, self.saved.get(key, 0))


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.calls = []
        self.chain_ids = {}
        self.handlers = {}

    def transport(self, url, method, params):
        self.calls.append((url, method, params))
        handler = self.handlers.get((url, method))
        if handler:
            return handler(params)
        if method == "eth_blockNumber":
            return "0x10"
        if method == "eth_chainId":
            return self.chain_ids.get(url, "0x1")
        if method == "eth_getBlockByNumber" and params[0] == "finalized":
            return {"number": "0x10"}
        return url

    def router(self, endpoints=(("a", "operator-a"), ("b", "operator-b")), **options):
        defaults = dict(burst=100, probe_workers=1, jitter=lambda: 0.0,
                        clock=self.clock, sleep=self.clock.advance)
        defaults.update(options)
        return Router(endpoints, 1, transport=self.transport, **defaults)

    @staticmethod
    def fail(error):
        def handler(params):
            raise error
        return handler

    def test_validation_aging_and_all_configured_voters(self):
        self.chain_ids["b"] = "0x2"
        router = self.router((("a", "a"), ("b", "b"), ("new", "unverified")), validation_ttl=5)
        with self.assertRaises(Unavailable):
            router.call("net_version", [])
        router.probe()
        self.assertEqual(router.providers(), ["a"])
        self.assertEqual(router.trusted_providers(), ["a", "b"])
        self.assertEqual(router.status()["ready_count"], 2)
        self.assertEqual(router.call("net_version", [], exclude_providers=["a"]), "new")
        self.clock.advance(5)
        self.assertEqual(router.status()["ready_count"], 0)
        self.chain_ids["b"] = "0x1"
        router.probe()
        self.assertEqual(router.providers(), ["a", "b"])

    def test_discovery_replacement_retains_operator_identity_and_health(self):
        router = self.router((("a", "operator"),))
        router.reconcile_discovered(["a", "a", "new"])
        router.probe()
        router.reconcile_discovered(["newer", "a"])
        self.assertEqual(router.status()["ready_count"], 1)
        self.assertEqual(router.trusted_providers(), ["operator"])
        self.assertEqual(router.providers(), ["operator"])
        self.assertFalse(router.add("a", "second"))
        with self.assertRaises(Unavailable):
            router.call("net_version", [], provider="unverified")
        router.probe()
        self.assertEqual(router.call("net_version", [], provider="unverified"), "newer")

    def test_genesis_check_and_low_burst_validation(self):
        trusted = "0x" + "af" * 32
        router = self.router((("a", "a"),), genesis_hash=trusted, burst=1, rate=0.5)
        for reported, expected in [("0x" + "00" * 32, []), (trusted, ["a"])]:
            with self.subTest(reported=reported):
                self.handlers["a", "eth_getBlockByNumber"] = lambda params: {
                    "hash": reported, "number": params[0]}
                self.calls.clear()
                router.probe()
                self.assertEqual(router.providers(), expected)
                self.assertEqual(self.calls[:2], [
                    ("a", "eth_chainId", []), ("a", "eth_getBlockByNumber", ["0x0", False])])
                self.assertEqual(len(self.calls), 3 if expected else 2)
                self.clock.advance(2)

    def test_only_a_fresh_majority_of_distinct_operators_can_demote_lagging_node(self):
        endpoints = (("a1", "a"), ("a2", "a"), ("b", "b"), ("c", "c"), ("x", "unverified"))
        router = self.router(endpoints, max_head_lag=64)
        heads = {"a1": "0x120", "a2": "0x120", "b": "0x4", "c": "0x4", "x": "0xfff"}
        for url, _ in endpoints:
            self.handlers[url, "eth_blockNumber"] = lambda params, url=url: heads[url]
        router.probe()
        self.assertEqual(router.status()["ready_count"], len(endpoints))
        heads["b"] = "0x121"
        router.probe()
        self.assertEqual(router.providers(), ["a", "b"])
        self.assertEqual(router.status()["endpoints"][3]["state"], "lagging")
        with self.assertRaises(Unavailable):
            router.call("net_version", [], provider="c")
        heads["c"] = "0x100"
        router.probe()
        self.assertEqual(router.call("net_version", [], provider="c"), "c")
        self.assertEqual(router.status()["endpoints"][3]["head"], 0x100)
        self.clock.advance(301)
        self.chain_ids["a1"] = self.chain_ids["a2"] = "0x2"
        self.handlers["b", "eth_chainId"] = self.fail(OSError("offline"))
        heads["c"] = "0x1"
        router.probe()
        self.assertEqual(router.providers(), ["c"])
        self.assertEqual(router.status()["endpoints"][3]["head_age_seconds"], 0)

    def test_invalid_head_quantity_never_admitted(self):
        router = self.router((("a", "a"),))
        for malformed in ("0x01", "10", 16, "0x" + "f" * 65):
            with self.subTest(malformed=malformed):
                self.handlers["a", "eth_blockNumber"] = lambda params: malformed
                router.probe()
                self.assertEqual(router.providers(), [])
                self.clock.advance(100)

    def test_only_unsplittable_explicit_log_limit_fails_over(self):
        def slower_chain_id(params):
            self.clock.advance(0.2)
            return "0x1"
        self.handlers["b", "eth_chainId"] = slower_chain_id
        router = self.router()
        router.probe()
        self.handlers["a", "eth_getLogs"] = self.fail(RpcError(-32005, "range too large"))
        with self.assertRaises(RpcError):
            router.call("eth_getLogs", [{"fromBlock": "0x3", "toBlock": "0x4"}])
        self.assertEqual(self.calls[-1][0], "a")
        self.calls.clear()
        self.assertEqual(router.call("eth_getLogs", [{"fromBlock": "0x3", "toBlock": "0x3"}]), "b")
        self.assertEqual([url for url, _, _ in self.calls], ["a", "b"])

    def test_read_allowlist_and_reverts_are_never_replayed(self):
        router = self.router()
        router.probe()
        self.calls.clear()
        with self.assertRaises(RpcError):
            router.call("eth_sendRawTransaction", ["0x01"])
        self.assertEqual(self.calls, [])
        error = RpcError(3, "execution reverted: too many requests")
        self.handlers["a", "eth_call"] = self.fail(error)
        with self.assertRaises(RpcError) as caught:
            router.call("eth_call", [{}, "latest"])
        self.assertIs(caught.exception, error)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(router.status()["ready_count"], 2)

    def test_latency_routing_archive_learning_and_method_support(self):
        def slow(params):
            self.clock.advance(0.5)
            return "0x1"

        self.handlers["b", "eth_chainId"] = slow
        router = self.router()
        router.probe()
        self.assertEqual(router.call("net_version", []), "a")
        self.handlers["a", "eth_getBalance"] = self.fail(RpcError(-32000, "missing trie node"))
        self.assertEqual(router.call("eth_getBalance", ["account", "0x10"]), "b")
        self.calls.clear()
        self.assertEqual(router.call("eth_getBalance", ["account", "0x20"]), "b")
        self.assertEqual(len(self.calls), 1)
        del self.handlers["a", "eth_getBalance"]
        self.assertEqual(router.call("eth_getBalance", ["account", "latest"]), "a")
        self.handlers["a", "eth_feeHistory"] = self.fail(RpcError(-32601, "unknown method"))
        self.assertEqual(router.call("eth_feeHistory", []), "b")
        self.calls.clear()
        self.assertEqual(router.call("eth_feeHistory", []), "b")
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(router.status()["endpoints"][0]["unsupported"], ["eth_feeHistory"])
        del self.handlers["a", "eth_feeHistory"]
        self.clock.advance(301)
        router.probe()
        self.assertEqual(router.call("eth_feeHistory", [], provider="operator-a"), "a")

    def test_finalized_capability_does_not_disable_numbered_blocks(self):
        def blocks(params):
            if params[0] == "finalized":
                return None
            return "a"
        self.handlers["a", "eth_getBlockByNumber"] = blocks
        router = self.router()
        router.probe()
        with self.assertRaises(RpcError) as caught:
            router.call("eth_getBlockByNumber", ["finalized", False], provider="operator-a")
        self.assertEqual(caught.exception.code, -32004)
        self.assertEqual(router.call("eth_getBlockByNumber", ["0x20", False], provider="operator-a"), "a")
        self.assertEqual(router.call("eth_getBlockByNumber", ["finalized", False]), {"number": "0x10"})

    def test_hash_selector_failure_learns_only_that_parameter_form(self):
        def balance(params):
            if isinstance(params[1], dict):
                raise RpcError(-32602, "cannot unmarshal object into Go value of type string")
            return "0x1"
        router = self.router()
        self.handlers["a", "eth_getBalance"] = balance
        router.probe()
        selector = {"blockHash": "0x" + "ab" * 32}
        self.assertEqual(router.call("eth_getBalance", ["account", selector]), "b")
        self.assertEqual(router.status()["endpoints"][0]["unsupported"], ["eth_getBalance/block-selector"])
        self.assertEqual(router.call("eth_getBalance", ["account", "latest"], provider="operator-a"), "0x1")

    def test_shared_retry_after_and_local_operator_budget(self):
        router = self.router((("a", "operator"), ("b", "operator"), ("c", "other")),
                             burst=5, rate=100.0, provider_rates={"operator": 2.0})
        router.probe()
        self.clock.advance(10)
        for _ in range(5):
            router.call("net_version", [], provider="operator")
        before = self.clock()
        router.call("net_version", [], provider="operator")
        self.assertAlmostEqual(self.clock() - before, 0.5)
        error = UpstreamFailure("rate limited", retry_after=120.0, rate_limited=True)
        for url in ("a", "b"):
            self.handlers[url, "net_version"] = self.fail(error)
        with self.assertRaises(Unavailable):
            router.call("net_version", [], provider="operator")
        self.calls.clear()
        router.probe()
        self.assertFalse(any(url in ("a", "b") for url, _, _ in self.calls))
        self.assertEqual(router.call("net_version", []), "c")
        self.clock.advance(119)
        self.assertEqual(router.providers(), ["other"])
        self.clock.advance(1)
        self.assertEqual(router.providers(), ["operator", "other"])

    def test_maximum_attempts_and_no_repeated_attempt(self):
        router = self.router((("a", "a"), ("b", "b"), ("c", "c")), max_attempts=2)
        router.probe()
        for url in ("a", "b", "c"):
            self.handlers[url, "net_version"] = self.fail(OSError("offline"))
        self.calls.clear()
        with self.assertRaises(Unavailable):
            router.call("net_version", [])
        self.assertEqual(len({url for url, _, _ in self.calls}), 2)
        self.assertEqual(len(self.calls), 2)

    def test_persisted_embargo_survives_registry_churn_and_router_restart(self):
        holds = Holds()
        endpoints = (("a", "operator"), ("b", "operator"), ("c", "other"))
        options = {"cooldown_store": holds, "wall_clock": self.clock}
        router = self.router(endpoints, **options)
        router.reconcile_discovered(["new"])
        router.probe()
        self.handlers["a", "net_version"] = self.fail(
            UpstreamFailure("rate", rate_limited=True, retry_after=120))
        self.handlers["new", "net_version"] = self.fail(UpstreamFailure("busy", retry_after=60))
        for provider in ("operator", "unverified"):
            with self.assertRaises(Unavailable):
                router.call("net_version", [], provider=provider)
        self.assertEqual(holds.saved, {
            "op-operator": 121, "ep-" + sha256(b"a").hexdigest(): 121,
            "ep-" + sha256(b"new").hexdigest(): 61})
        router.reconcile_discovered([])
        router.reconcile_discovered(["new"])
        self.calls.clear()
        router.probe()
        self.assertEqual({url for url, _, _ in self.calls}, {"c"})
        router = self.router(endpoints, **options)
        router.reconcile_discovered(["new"])
        self.calls.clear()
        router.probe()
        self.assertEqual({url for url, _, _ in self.calls}, {"c"})
        self.clock.advance(60)
        router.probe()
        self.assertEqual(router.status()["ready_count"], 2)
        self.clock.advance(60)
        router.probe()
        self.assertEqual(router.status()["ready_count"], 4)

    def test_cooldown_store_failure_defers_admission_and_retries_dirty_writes(self):
        holds = Holds()
        holds.readable = False
        router = self.router((("a", "a"),), cooldown_store=holds, wall_clock=self.clock)
        router.probe()
        self.assertFalse(router.status()["cooldown_store_loaded"])
        self.assertEqual(self.calls, [])
        holds.readable = True
        router.probe()
        holds.writable = False
        self.handlers["a", "net_version"] = self.fail(RpcError(429, "rate limit"))
        with self.assertRaises(Unavailable):
            router.call("net_version", [])
        self.assertEqual(router.providers(), [])
        self.assertEqual(router.status()["cooldown_writes_pending"], 2)
        self.assertGreaterEqual(router.status()["cooldown_store_errors"], 2)
        holds.writable = True
        self.calls.clear()
        router.probe()
        self.assertEqual(self.calls, [])
        self.assertEqual(router.status()["cooldown_writes_pending"], 0)
        self.assertIn("op-a", holds.saved)

    def test_healthy_operator_takes_over_on_transport_and_rpc_throttle(self):
        router = self.router()
        router.probe()
        self.handlers["a", "net_version"] = self.fail(RpcError(-32016, "request rate exceeded"))
        self.assertEqual(router.call("net_version", []), "b")
        self.assertEqual(router.providers(), ["operator-b"])
        self.clock.advance(2)
        self.handlers["a", "net_version"] = self.fail(OSError("disconnected"))
        self.calls.clear()
        self.assertEqual(router.call("net_version", []), "b")
        self.assertEqual([url for url, _, _ in self.calls], ["a", "b"])

    def test_probe_context_honors_expired_budget(self):
        router = self.router()
        with request_budget(-1):
            router.probe()
        self.assertEqual(self.calls, [])
        self.assertEqual(router.status()["ready_count"], 0)

    def test_circuit_recovery_and_single_half_open_trial(self):
        router = self.router((("a", "a"),), failure_threshold=2, circuit_seconds=6)
        router.probe()
        self.handlers["a", "net_version"] = self.fail(UpstreamFailure("offline"))
        for pause in (1, 0):
            with self.assertRaises(Unavailable):
                router.call("net_version", [])
            self.clock.advance(pause)
        self.assertEqual(router.status()["endpoints"][0]["state"], "open")
        size = len(self.calls)
        router.probe()
        self.assertEqual(len(self.calls), size)
        self.clock.advance(6)
        self.assertEqual(router.status()["endpoints"][0]["state"], "half-open")
        arrived, release = threading.Event(), threading.Event()

        def recover(params):
            arrived.set()
            release.wait(3)
            return "0x9"

        self.handlers["a", "net_version"] = recover
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(router.call, "net_version", [])
            try:
                self.assertTrue(arrived.wait(2))
                with self.assertRaises(Unavailable):
                    router.call("net_version", [])
            finally:
                release.set()
            self.assertEqual(first.result(timeout=2), "0x9")
        self.assertEqual(router.status()["endpoints"][0]["state"], "ready")

    def test_deadline_does_not_downgrade_health(self):
        router = self.router()
        router.probe()
        self.calls.clear()
        with request_budget(-1), self.assertRaises(DeadlineExceeded):
            router.call("net_version", [])
        self.assertEqual(self.calls, [])
        self.handlers["a", "net_version"] = self.fail(DeadlineExceeded("expired"))
        with self.assertRaises(DeadlineExceeded):
            router.call("net_version", [])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(router.status()["ready_count"], 2)
        self.assertEqual(router.status()["endpoints"][0]["errors"], 0)

    def test_late_success_cannot_close_new_cooldown(self):
        router = self.router((("a", "a"),))
        router.probe()
        arrived, release = threading.Event(), threading.Event()

        def delayed(params):
            arrived.set()
            release.wait(3)
            return "0x9"

        self.handlers["a", "eth_gasPrice"] = delayed
        self.handlers["a", "net_version"] = self.fail(UpstreamFailure("rate", retry_after=60))
        with ThreadPoolExecutor(max_workers=1) as pool:
            earlier = pool.submit(router.call, "eth_gasPrice", [])
            try:
                self.assertTrue(arrived.wait(2))
                with self.assertRaises(Unavailable):
                    router.call("net_version", [])
            finally:
                release.set()
            self.assertEqual(earlier.result(timeout=2), "0x9")
        self.assertEqual(router.status()["ready_count"], 0)
        self.assertEqual(router.status()["endpoints"][0]["cooldown_seconds"], 60)

    def test_inflight_result_discarded_after_chain_changes(self):
        router = self.router((("a", "a"),))
        router.probe()
        arrived, release = threading.Event(), threading.Event()

        def delayed(params):
            arrived.set()
            release.wait(3)
            return "0x9"

        self.handlers["a", "eth_gasPrice"] = delayed
        with ThreadPoolExecutor(max_workers=1) as pool:
            earlier = pool.submit(router.call, "eth_gasPrice", [])
            try:
                self.assertTrue(arrived.wait(2))
                self.chain_ids["a"] = "0x2"
                router.probe()
            finally:
                release.set()
            with self.assertRaises(Unavailable):
                earlier.result(timeout=2)
        self.assertEqual(router.providers(), [])
