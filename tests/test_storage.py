import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from hopper.network import DeadlineExceeded, request_budget
from hopper.storage import Store


def digest(n):
    return "0x" + f"{n:064x}"


def header(n, *, digest_offset=0):
    return {"number": hex(n), "hash": digest(n + digest_offset),
            "parentHash": digest(n - 1 + digest_offset)}


ACCOUNT = "0x" + "ab" * 20
BLOCK = {"blockHash": digest(42)}


class StorageTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "hopper.db"
        self.store = self.connect()

    def connect(self, chain=1, **kwargs):
        store = Store(self.path, chain, **kwargs)
        self.addCleanup(store.close)
        return store

    def test_persistent_hash_anchored_cache_is_scoped_to_chain_and_trust(self):
        method, params = "eth_getBalance", [ACCOUNT, BLOCK]
        self.assertEqual(self.store.cached(method, params, lambda: "0x123"), "0x123")
        self.store.close()
        reopened = self.connect("0x1")
        self.assertEqual(reopened.cached(method, params, self.fail), "0x123")
        self.assertEqual(reopened.cached(method, params, lambda: "0x2", namespace="quorum"),
                         "0x2")
        self.assertEqual(self.connect(2).cached(method, params, lambda: "0x3"), "0x3")

    def test_moving_and_canonical_reads_and_null_or_invalid_results_always_refresh(self):
        for spec in ["latest", "finalized", "0x10", {"blockNumber": "0x10"},
                     {**BLOCK, "requireCanonical": True}, {**BLOCK, "extension": True}]:
            params = [ACCOUNT, spec]
            self.assertEqual(self.store.cached("eth_getBalance", params, lambda: "0x1"), "0x1")
            self.assertEqual(self.store.cached("eth_getBalance", params, lambda: "0x2"), "0x2")
        for value in [None, [], "0x00", "0x", 1, False]:
            self.assertEqual(self.store.cached("eth_getBalance", [ACCOUNT, BLOCK], lambda: value),
                             value)
        self.assertEqual(self.store.stats()["cache_entries"], 0)
        self.assertEqual(self.store.cached("eth_getCode", [ACCOUNT, BLOCK], lambda: "0x"), "0x")
        self.assertEqual(self.store.cached("eth_getCode", [ACCOUNT, BLOCK], self.fail), "0x")
        params = [ACCOUNT, "0x0", {**BLOCK, "requireCanonical": False}]
        self.assertEqual(self.store.cached("eth_getStorageAt", params, lambda: digest(0)),
                         digest(0))
        self.assertEqual(self.store.cached("eth_getStorageAt", params, self.fail), digest(0))

    def test_genesis_anchor_partitions_cache_headers_and_origin_with_shared_chain_id(self):
        first = self.connect(genesis_hash="0x" + "A1" * 32)
        same = self.connect(genesis_hash="0x" + "a1" * 32)
        second = self.connect(genesis_hash=digest(2))
        first.append(None, [header(10)])
        method, params = "eth_getBalance", [ACCOUNT, BLOCK]
        first.cached(method, params, lambda: "0xaa")
        self.assertEqual(same.cached(method, params, self.fail), "0xaa")
        self.assertEqual(same.header(10), header(10))
        for other in [second, self.store]:
            self.assertIsNone(other.tip())
            self.assertIsNone(other.index_origin())
            self.assertEqual(other.cached(method, params, lambda: "0xbb"), "0xbb")

    def test_rate_holds_persist_across_chains_and_keep_longest_unexpired_deadline(self):
        endpoint = "ep-" + "ab" * 32
        with patch("hopper.storage.time.time", return_value=100):
            self.store.hold(endpoint, 110)
            self.store.hold("op-example", 125)
            self.store.hold("op-example", 115)
            self.store.hold(endpoint, 130)
            self.store.hold("op-expired", 95)
            with self.assertRaises(ValueError):
                self.store.hold("https://example.invalid/", 130)
            self.assertEqual(self.store.cooldowns(), {endpoint: 130.0, "op-example": 125.0})
        self.store.close()
        other = self.connect(chain=2, genesis_hash=digest(3))
        with patch("hopper.storage.time.time", return_value=125):
            self.assertEqual(other.cooldowns(), {endpoint: 130.0})
        with patch("hopper.storage.time.time", return_value=140):
            self.assertEqual(other.cooldowns(), {})
        with patch("hopper.storage.time.time", return_value=100):
            self.assertEqual(other.cooldowns(), {})

    def test_cache_evicts_oldest_and_enforces_value_and_entry_budgets(self):
        store = self.connect(max_cache_entries=2, max_cache_bytes=10)
        method = "eth_getBlockTransactionCountByHash"
        for i in range(4):
            store.cached(method, [digest(i)], lambda: "0x1")
        self.assertEqual(store.stats()["cache_entries"], 2)
        self.assertEqual(store.cached(method, [digest(3)], self.fail), "0x1")
        self.assertEqual(store.cached(method, [digest(0)], lambda: "0x234"), "0x234")
        self.assertEqual(store.stats()["cache_entries"], 1)
        self.assertEqual(store.stats()["cache_bytes"], 7)
        store.cached(method, [digest(6)], lambda: "0xffffffff")
        self.assertEqual(store.stats()["cache_entries"], 1)

    def test_overlapping_reads_share_result_or_error_and_release_waiters(self):
        for fail in [False, True]:
            with self.subTest(fail=fail), ThreadPoolExecutor(max_workers=2) as pool:
                entered, release = threading.Event(), threading.Event()
                baseline = self.store.stats()["dedup_hits"]

                def load():
                    entered.set()
                    if not release.wait(2):
                        raise RuntimeError("waiter did not release")
                    if fail:
                        raise TimeoutError("upstream timeout")
                    return "0x3"

                def follow():
                    with request_budget(2):
                        return self.store.cached("eth_blockNumber", [], self.fail)

                leader = pool.submit(self.store.cached, "eth_blockNumber", [], load)
                self.assertTrue(entered.wait(2))
                follower = pool.submit(follow)
                deadline = time.monotonic() + 2
                while self.store.stats()["dedup_hits"] == baseline and time.monotonic() < deadline:
                    time.sleep(0.005)
                release.set()
                for future in [leader, follower]:
                    if fail:
                        with self.assertRaisesRegex(TimeoutError, "upstream timeout"):
                            future.result(timeout=2)
                    else:
                        self.assertEqual(future.result(timeout=2), "0x3")
                self.assertEqual(self.store.stats()["inflight"], 0)
                self.assertEqual(self.store.cached("eth_blockNumber", [], lambda: "0x4"), "0x4")

    def test_flight_table_is_bounded_and_unknown_or_mutating_calls_bypass(self):
        store = self.connect(max_flights=1)
        entered, release = threading.Event(), threading.Event()

        def hold():
            entered.set()
            release.wait(2)
            return "0x2"

        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(store.cached, "eth_blockNumber", [], hold)
            try:
                self.assertTrue(entered.wait(2))
                self.assertEqual(store.cached("eth_gasPrice", [], lambda: "0x3"), "0x3")
                self.assertEqual(store.cached("eth_getFilterChanges", [], lambda: []), [])
                self.assertEqual(store.stats()["flight_overflows"], 1)
                self.assertEqual(store.stats()["inflight"], 1)
            finally:
                release.set()
            self.assertEqual(first.result(), "0x2")

    def test_waiter_deadline_keeps_leader_running_and_preserves_its_cached_result(self):
        entered, release = threading.Event(), threading.Event()
        method, params = "eth_getBalance", [ACCOUNT, BLOCK]

        def load():
            entered.set()
            if not release.wait(2):
                raise RuntimeError("leader was never released")
            return "0xab"

        with ThreadPoolExecutor(max_workers=1) as pool:
            leader = pool.submit(self.store.cached, method, params, load)
            try:
                self.assertTrue(entered.wait(2))
                with self.assertRaises(DeadlineExceeded), request_budget(.03):
                    self.store.cached(method, params, self.fail)
                self.assertFalse(leader.done())
                self.assertEqual(self.store.stats()["inflight"], 1)
            finally:
                release.set()
            self.assertEqual(leader.result(timeout=2), "0xab")
        self.assertEqual(self.store.cached(method, params, self.fail), "0xab")

    def test_index_transactions_preserve_continuity_and_reject_stale_cursors(self):
        other = self.connect()
        self.assertTrue(self.store.append(None, [header(10), header(11)]))
        self.assertFalse(other.append(None, [header(20)]))
        tip = other.tip()
        self.assertEqual(tip, (11, digest(11)))
        with self.assertRaisesRegex(ValueError, "discontinuous"):
            self.store.append(tip, [header(12), header(13, digest_offset=5)])
        self.assertEqual(other.tip(), tip)
        self.assertIsNone(other.header(12))
        self.assertTrue(other.append(tip, [header(12), header(13)]))
        self.assertFalse(self.store.rewind(tip, None))
        self.assertFalse(self.store.rewind(other.tip(), (11, digest(50))))
        self.assertTrue(self.store.rewind(other.tip(), (11, digest(11))))
        self.assertEqual(self.store.stats()["rewinds"], 1)
        self.assertEqual(other.first_height(), 10)
        self.assertEqual(other.tip(), tip)
        self.assertIsNone(other.header(13))
        self.assertEqual(other.header(10), header(10))
        self.assertIsNone(self.connect(2).tip())
        self.assertTrue(other.rewind(tip, None))
        self.assertIsNone(self.store.tip())
        self.store.close()
        reopened = self.connect()
        self.assertEqual(reopened.index_origin(), 10)
        with self.assertRaisesRegex(ValueError, "original height"):
            reopened.append(None, [header(12)])
        self.assertTrue(reopened.append(None, [header(10, digest_offset=20)]))

    def test_racing_connections_cannot_overwrite_committed_suffix(self):
        other = self.connect()
        self.store.append(None, [header(10)])
        tip = self.store.tip()
        barrier = threading.Barrier(2)

        def append(store, candidate):
            barrier.wait(timeout=2)
            return store.append(tip, [candidate])

        forks = [header(11), {**header(11), "hash": digest(123)}]
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(append, store, candidate)
                    for store, candidate in zip([self.store, other], forks)]
            results = [job.result(timeout=5) for job in jobs]
        self.assertCountEqual(results, [True, False])
        self.assertEqual(self.store.header(11), forks[results.index(True)])

    def test_smaller_budgets_apply_on_restart(self):
        self.store.cached("eth_getBalance", [ACCOUNT, BLOCK], lambda: "0x123")
        self.store.close()
        reopened = self.connect(max_cache_bytes=0)
        self.assertEqual(reopened.stats()["cache_entries"], 0)
        self.assertEqual(reopened.cached("eth_getBalance", [ACCOUNT, BLOCK], lambda: "0x4"),
                         "0x4")

    def test_failed_writes_leave_live_reads_available_and_index_atomic(self):
        db = sqlite3.connect(self.path)
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TRIGGER cache_failure BEFORE INSERT ON rpc_cache BEGIN
                SELECT RAISE(ABORT, 'injected cache write failure');
            END;
            CREATE TRIGGER batch_failure BEFORE INSERT ON headers WHEN NEW.height=11 BEGIN
                SELECT RAISE(ABORT, 'injected index write failure');
            END;
        """)
        self.assertEqual(self.store.cached("eth_getBalance", [ACCOUNT, BLOCK], lambda: "0x1"),
                         "0x1")
        self.assertEqual(self.store.stats()["cache_errors"], 1)
        self.assertEqual(self.store.stats()["cache_entries"], 0)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "index write failure"):
            self.store.append(None, [header(10), header(11)])
        self.assertIsNone(self.store.tip())
        self.assertIsNone(self.store.index_origin())
        db.execute("DROP TRIGGER batch_failure")
        self.assertTrue(self.store.append(None, [header(10), header(11)]))


if __name__ == "__main__":
    unittest.main()
