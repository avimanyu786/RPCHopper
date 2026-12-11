"""Exercise consensus, index recovery, and pagination against independent RPC fixtures."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from hopper.chain import Chain
from hopper.routing import RpcError, Unavailable
from hopper.storage import Store


ADDRESS = "0x" + "11" * 20


def digest(value):
    return "0x" + format(value, "064x")


def branch(tip, *, fork_at=None, offset=1000):
    blocks = {}
    parent = digest(0)
    for n in range(tip + 1):
        value = n + 1 + (offset if fork_at is not None and n >= fork_at else 0)
        blocks[n] = {"number": hex(n), "hash": digest(value), "parentHash": parent}
        parent = blocks[n]["hash"]
    return blocks


class Nodes:
    def __init__(self, count=3, height=6):
        self.blocks = {str(p): branch(height) for p in range(count)}
        self.healthy = list(self.blocks)
        self.reads = []
        self.custom = {}

    def providers(self):
        return self.healthy

    def trusted_providers(self):
        return list(self.blocks)

    def call(self, method, params, *, provider=None):
        self.reads.append((provider, method, params))
        if method in self.custom:
            return self.custom[method](provider, params)
        blocks = self.blocks[self.healthy[0] if provider is None else provider]
        if method == "eth_getBlockByNumber":
            tag = params[0]
            return blocks[max(blocks)] if tag in ("finalized", "safe") else blocks.get(int(tag, 16))
        if method == "eth_getBlockByHash":
            return next((dict(b, transactions=[]) for b in blocks.values() if b["hash"] == params[0]), None)
        if method == "eth_blockNumber":
            return hex(max(blocks))
        raise AssertionError(method)


class QuorumTests(unittest.TestCase):
    def setUp(self):
        self.nodes = Nodes()
        self.chain = Chain(self.nodes, None)

    def test_common_finalized_height_and_header_agreement(self):
        self.nodes.blocks["0"] = branch(2)
        self.nodes.blocks["2"] = branch(7)
        self.assertEqual(self.chain.finalized(), self.nodes.blocks["2"][6])
        self.assertIn(("2", "eth_getBlockByNumber", ["0x6", False]), self.nodes.reads)
        self.assertNotIn(("0", "eth_getBlockByNumber", ["0x6", False]), self.nodes.reads)

    def test_dissenting_group_cannot_change_finalized_or_state_votes(self):
        self.nodes.blocks["0"] = branch(6, fork_at=4)
        self.nodes.custom["eth_getBalance"] = lambda p, _: "0xf" if p == "0" else "0xA"
        self.assertEqual(self.chain.verified("eth_getBalance", [ADDRESS, "finalized"]), "0xa")
        expected = {"blockHash": self.nodes.blocks["1"][6]["hash"], "requireCanonical": True}
        reads = [(p, params[-1]) for p, method, params in self.nodes.reads if method == "eth_getBalance"]
        self.assertEqual(reads, [("1", expected), ("2", expected)])

    def test_pinned_historical_height_and_future_height(self):
        self.nodes.custom["eth_getCode"] = lambda p, params: "0xAb"
        self.assertEqual(self.chain.verified("eth_getCode", [ADDRESS, "0x2"]), "0xab")
        pinned = {"blockHash": self.nodes.blocks["1"][2]["hash"], "requireCanonical": True}
        self.assertIn(("1", "eth_getCode", [ADDRESS, pinned]), self.nodes.reads)
        with self.assertRaises(RpcError):
            self.chain.verified("eth_getCode", [ADDRESS, "0x7"])

    def test_block_by_number_hydrates_exact_verified_hash(self):
        fetched = self.chain.verified("eth_getBlockByNumber", ["finalized", True])
        self.assertEqual(fetched, dict(self.nodes.blocks["0"][6], transactions=[]))
        self.assertIn(("0", "eth_getBlockByHash", [fetched["hash"], True]), self.nodes.reads)
        self.nodes.custom["eth_getBlockByHash"] = lambda p, _: self.nodes.blocks[p][5]
        with self.assertRaises(Unavailable):
            self.chain.verified("eth_getBlockByNumber", ["finalized", False])

    def test_full_block_transactions_bound_to_their_position_and_block(self):
        block = self.nodes.blocks["0"][6]
        tx = {"hash": digest(123), "blockHash": block["hash"],
              "blockNumber": block["number"], "transactionIndex": "0x0"}
        self.nodes.custom["eth_getBlockByHash"] = lambda *args: dict(block, transactions=[tx])
        self.assertEqual(self.chain.verified("eth_getBlockByNumber", ["0x6", True])["transactions"], [tx])
        tx["blockHash"] = digest(999)
        with self.assertRaises(Unavailable):
            self.chain.verified("eth_getBlockByNumber", ["0x6", True])
        with self.assertRaises(Unavailable):
            self.chain.verified("eth_getBlockByNumber", ["0x6", False])

    def test_matching_execution_revert_preserves_error_data(self):
        def revert(provider, params):
            raise RpcError(3, "execution reverted", "0xab")
        self.nodes.custom["eth_call"] = revert
        with self.assertRaises(RpcError) as caught:
            self.chain.verified("eth_call", [{}, "finalized"])
        self.assertEqual((caught.exception.code, caught.exception.data), (3, "0xab"))

    def test_malformed_or_contradictory_results_do_not_vote(self):
        self.nodes.custom["eth_getCode"] = lambda p, _: ["0x1", "0xaa", "0xbb"][int(p)]
        with self.assertRaises(Unavailable):
            self.chain.verified("eth_getCode", [ADDRESS, "finalized"])
        self.nodes.custom["eth_getBlockByNumber"] = lambda p, args: (
            self.nodes.blocks[p][6] if args[0] == "finalized" else self.nodes.blocks[p][5]
        )
        with self.assertRaises(Unavailable):
            self.chain.finalized()
        self.nodes.custom["eth_getBlockByNumber"] = lambda p, args: (
            self.nodes.blocks[p][6] if args[0] == "finalized" else branch(6, fork_at=6)[6]
        )
        with self.assertRaises(Unavailable):
            self.chain.finalized()

    def test_duplicate_aliases_discovered_groups_and_outages_cannot_form_majority(self):
        nodes = Nodes(4)
        nodes.healthy = ["0", "0", "1", "unverified"]
        with self.assertRaises(Unavailable):
            Chain(nodes, None).finalized()
        self.assertEqual(nodes.reads, [])

    def test_split_quorum_fails_closed(self):
        nodes = Nodes(4)
        for p in ("0", "3"):
            nodes.blocks[p] = branch(6, fork_at=5)
        chain = Chain(nodes, None)
        with self.assertRaises(Unavailable):
            chain.finalized()
        self.assertEqual(chain.status()["quorum_failures"], 1)

    def test_invalid_args_fail_before_consuming_upstream_quota(self):
        for method, params in [("eth_blockNumber", []), ("eth_getBalance", ["a", "pending"]),
                               ("eth_getBlockByNumber", ["finalized", 1]), ([], []),
                               ("eth_call", [None, "finalized"]), ("eth_getCode", [None, "finalized"]),
                               ("eth_getStorageAt", [ADDRESS, "0x01", "finalized"])]:
            with self.subTest(method=method), self.assertRaises(RpcError):
                self.chain.verified(method, params)
        self.assertEqual(self.nodes.reads, [])


class IndexTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "headers.sqlite"
        self.store = Store(self.path, 1)
        self.addCleanup(lambda: self.store.close())
        self.nodes = Nodes(3, 4)

    def test_bootstrap_then_extend_after_restart(self):
        chain = Chain(self.nodes, self.store)
        progress = chain.index_step()
        self.assertEqual(progress, {"finalized": 4, "indexed": 1, "rewound": 0, "tip": 4})
        self.store.close()
        self.store = Store(self.path, 1)
        self.nodes.blocks = {p: branch(6) for p in self.nodes.blocks}
        reopened = Chain(self.nodes, self.store)
        self.assertEqual(reopened.index_step()["indexed"], 2)
        self.assertEqual(self.store.first_height(), 4)
        self.assertEqual(self.store.tip(), (6, self.nodes.blocks["1"][6]["hash"]))
        self.assertEqual(reopened.index_step()["indexed"], 0)

    def test_incremental_backfill_and_reorg_replacement(self):
        chain = Chain(self.nodes, self.store, index_start=0, index_batch=3)
        self.assertEqual(chain.index_step()["tip"], 2)
        self.assertEqual(chain.index_step()["tip"], 4)
        self.nodes.blocks = {p: branch(5, fork_at=2) for p in self.nodes.blocks}
        progress = chain.index_step()
        self.assertEqual((progress["tip"], progress["rewound"]), (1, 3))
        self.assertIsNone(self.store.header(2))
        self.assertEqual(chain.index_step()["tip"], 4)
        self.assertEqual(chain.index_step()["tip"], 5)
        self.assertEqual(self.store.header(3), self.nodes.blocks["0"][3])
        self.assertEqual(chain.status()["reorgs"], 1)

    def test_fork_below_bootstrap_rebuilds_original_coverage_after_restart(self):
        chain = Chain(self.nodes, self.store)
        chain.index_step()
        self.nodes.blocks = {p: branch(8, fork_at=2) for p in self.nodes.blocks}
        self.assertEqual(chain.index_step()["rewound"], 1)
        self.assertIsNone(self.store.tip())
        self.store.close()
        self.store = Store(self.path, 1)
        chain = Chain(self.nodes, self.store)
        self.assertEqual(chain.index_step()["tip"], 8)
        self.assertEqual(self.store.first_height(), 4)
        self.assertEqual(self.store.header(4), self.nodes.blocks["0"][4])

    def test_genesis_conflict_stale_quorum_and_broken_parent_preserve_state(self):
        chain = Chain(self.nodes, self.store, index_start=0)
        chain.index_step()
        old_tip = self.store.tip()
        self.nodes.blocks = {p: branch(3) for p in self.nodes.blocks}
        self.assertEqual(chain.index_step()["tip"], 4)
        self.nodes.blocks = {p: branch(5, fork_at=0) for p in self.nodes.blocks}
        with self.assertRaises(Unavailable):
            chain.index_step()
        self.nodes.blocks = {p: branch(6) for p in self.nodes.blocks}
        for blocks in self.nodes.blocks.values():
            blocks[6]["parentHash"] = digest(9876)
        with self.assertRaises(Unavailable):
            chain.index_step()
        self.assertEqual(self.store.tip(), old_tip)
        self.assertIsNone(self.store.header(5))

    def test_cas_race_does_not_report_success(self):
        chain = Chain(self.nodes, self.store)
        self.store.append = lambda *args: False
        with self.assertRaises(Unavailable):
            chain.index_step()
        self.assertEqual(chain.status()["indexed_headers"], 0)


def log_row(height, index=0):
    return {"blockHash": digest(height + 1), "blockNumber": hex(height),
            "logIndex": hex(index), "transactionIndex": "0x0", "transactionHash": digest(42),
            "address": ADDRESS, "topics": [digest(10)], "data": "0x", "removed": False}


class PaginationTests(unittest.TestCase):
    def setUp(self):
        self.nodes = Nodes()
        self.chain = Chain(self.nodes, None, log_page=5)

    def test_adapts_without_gaps_preserves_filter_sorts_dedups(self):
        successful = []

        def logs(_, args):
            query = args[0]
            low, high = int(query["fromBlock"], 16), int(query["toBlock"], 16)
            self.assertEqual((query["address"], query["topics"]), ([ADDRESS], [[digest(10)]]))
            if high - low + 1 > 2:
                raise RpcError(-32602, "requested block range is too wide")
            successful.extend(range(low, high + 1))
            return [log_row(n) for n in reversed(range(low, high + 1))] + [log_row(high)]
        self.nodes.custom["eth_getLogs"] = logs
        query = {"fromBlock": "earliest", "toBlock": "latest", "address": [ADDRESS],
                 "topics": [[digest(10)]]}
        rows = self.chain.logs(query)
        self.assertEqual(successful, list(range(7)))
        self.assertEqual(rows, [log_row(n) for n in range(7)])
        self.assertEqual(query["toBlock"], "latest")
        self.assertGreater(self.chain.status()["log_page_reductions"], 0)

    def test_moving_tag_resolved_once_and_hash_filter_passthrough(self):
        self.nodes.custom["eth_getLogs"] = lambda *args: [log_row(6)]
        self.assertEqual(self.chain.logs({}), [log_row(6)])
        self.assertEqual(sum(m == "eth_blockNumber" for _, m, _ in self.nodes.reads), 1)
        self.nodes.reads.clear()
        query = {"blockHash": digest(7)}
        self.assertEqual(self.chain.logs(query), [log_row(6)])
        self.assertEqual(self.nodes.reads, [(None, "eth_getLogs", [query])])

    def test_single_block_limit_and_unrelated_errors_are_propagated(self):
        def limited(_, args):
            raise RpcError(-32602, "too many results")
        self.nodes.custom["eth_getLogs"] = limited
        with self.assertRaises(RpcError) as caught:
            self.chain.logs({"fromBlock": "0x0", "toBlock": "0x0"})
        self.assertEqual(caught.exception.code, -32005)

        def denied(_, args):
            raise RpcError(-32602, "invalid params")
        self.nodes.custom["eth_getLogs"] = denied
        self.nodes.reads.clear()
        with self.assertRaises(RpcError):
            self.chain.logs({"fromBlock": "0x0", "toBlock": "0xf"})
        self.assertEqual(len(self.nodes.reads), 1)

    def test_known_provider_cap_splits_and_refuses_single_block_at_cap(self):
        chain = Chain(self.nodes, None, log_page_cap=2)
        self.nodes.custom["eth_getLogs"] = lambda _, args: [
            log_row(i) for i in range(int(args[0]["fromBlock"], 16),
                                      int(args[0]["toBlock"], 16) + 1)
        ][:2]
        query = {"fromBlock": "0x1", "toBlock": "0x4"}
        self.assertEqual(chain.logs(query), [log_row(i) for i in range(1, 5)])
        self.nodes.custom["eth_getLogs"] = lambda *_: [log_row(1, 1), log_row(1, 2)]
        with self.assertRaises(RpcError):
            chain.logs({"blockHash": digest(2)})

    def test_maximum_results_bytes_span_and_attempt_budget_fail_atomically(self):
        self.nodes.custom["eth_getLogs"] = lambda _, args: [log_row(int(args[0]["fromBlock"], 16))]
        for limits in [{"max_logs": 2}, {"max_log_bytes": 20}, {"max_log_pages": 2},
                       {"max_log_span": 2}]:
            chain = Chain(self.nodes, None, log_page=1, **limits)
            with self.subTest(limits=limits), self.assertRaises(RpcError) as caught:
                chain.logs({"fromBlock": "0x1", "toBlock": "0x3"})
            self.assertEqual(caught.exception.code, -32005)

    def test_malformed_logs_and_filter_mismatches_fail(self):
        query = {"fromBlock": "0x1", "toBlock": "0x1", "topics": [digest(10)], "address": ADDRESS}
        for rows in [None, [{}], [log_row(0)], [dict(log_row(1), removed=True)],
                     [dict(log_row(1), address="0x" + "00" * 20)],
                     [dict(log_row(1), topics=[])], [dict(log_row(1), data="0xf")],
                     [log_row(1), dict(log_row(1), data="0x11")],
                     [log_row(1), dict(log_row(1, 1), blockHash=digest(123))]]:
            self.nodes.custom["eth_getLogs"] = lambda *_, rows=rows: rows
            with self.subTest(rows=rows), self.assertRaises(Unavailable):
                self.chain.logs(query)
        self.nodes.custom["eth_getLogs"] = lambda *_: [log_row(1)]
        with self.assertRaises(Unavailable):
            self.chain.logs({"blockHash": digest(999)})
        self.nodes.custom["eth_getLogs"] = lambda *_: [log_row(1), dict(log_row(2), blockHash=digest(2))]
        with self.assertRaises(Unavailable):
            self.chain.logs({"blockHash": digest(2)})

    def test_invalid_filter_rejected(self):
        for query in [{"blockHash": None}, {"blockHash": digest(1), "fromBlock": "0x0"},
                      {"address": None}, {"address": ["invalid-address"]},
                      {"topics": {}}, {"topics": [1]}, {"topics": [None] * 5},
                      {"fromBlock": "pending"}, {"fromBlock": "0x4", "toBlock": "0x3"}]:
            with self.subTest(query=query), self.assertRaises(RpcError):
                self.chain.logs(query)


if __name__ == "__main__":
    unittest.main()
