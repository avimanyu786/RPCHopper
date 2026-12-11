"""Finalized EVM reads, a resumable canonical header index, and bounded log queries."""

import hashlib
import json
import re
import threading
from collections import Counter, defaultdict
from dataclasses import dataclass

from .routing import RpcError, Unavailable, log_limit


_QUANTITY = re.compile(r"0x(?:0|[1-9a-fA-F][0-9a-fA-F]{0,63})")
_DATA = re.compile(r"0x[0-9a-fA-F]*")
_HASH = re.compile(r"0x[0-9a-fA-F]{64}")
_ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")
_STATE_ARGS = {
    "eth_getBalance": 2, "eth_getCode": 2, "eth_getTransactionCount": 2,
    "eth_getStorageAt": 3, "eth_call": 2,
}


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _quantity(value):
    if not _matches(_QUANTITY, value):
        raise ValueError("invalid RPC quantity")
    return int(value, 16)


def _data(value):
    return _matches(_DATA, value) and len(value) % 2 == 0


def _header(block, expected=None):
    if not isinstance(block, dict):
        raise ValueError("missing block")
    height = _quantity(block.get("number"))
    if height >= 1 << 63 or (expected is not None and height != expected):
        raise ValueError("wrong block height")
    if not all(_matches(_HASH, block.get(k)) for k in ("hash", "parentHash")):
        raise ValueError("invalid block hash")
    return {"number": hex(height), "hash": block["hash"].lower(),
            "parentHash": block["parentHash"].lower()}


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _check_block(block, header, full):
    if _header(block) != header:
        raise ValueError("block changed during verified read")
    transactions = block.get("transactions")
    if not isinstance(transactions, list):
        raise ValueError("missing transaction list")
    for index, tx in enumerate(transactions):
        if full:
            if (not isinstance(tx, dict) or not _matches(_HASH, tx.get("blockHash"))
                    or tx["blockHash"].lower() != header["hash"]
                    or _quantity(tx.get("blockNumber")) != _quantity(header["number"])
                    or _quantity(tx.get("transactionIndex")) != index):
                raise ValueError("wrong transaction position")
            tx = tx.get("hash")
        if not _matches(_HASH, tx):
            raise ValueError("invalid transaction hash")


@dataclass
class _Agreement:
    header: dict
    voters: tuple
    needed: int


class Chain:
    def __init__(self, router, store, quorum=2, *, index_start=None, index_batch=8,
                 log_page=1024, max_log_span=100000, max_log_pages=256, max_logs=10000,
                 max_log_bytes=8 * 1024 * 1024, log_page_cap=None):
        if type(quorum) is not int or quorum < 2:
            raise ValueError("quorum must require at least two independent providers")
        if index_start is not None and (type(index_start) is not int or index_start < 0):
            raise ValueError("invalid index start")
        limits = [index_batch, log_page, max_log_span, max_log_pages, max_logs, max_log_bytes]
        if log_page_cap is not None:
            limits.append(log_page_cap)
        if any(type(n) is not int or n < 1 for n in limits):
            raise ValueError("chain limits must be positive integers")
        self.router = router
        self.store = store
        self.quorum = quorum
        self.index_start = index_start
        self.index_batch = index_batch
        self.log_page = log_page
        self.max_log_span = max_log_span
        self.max_log_pages = max_log_pages
        self.max_logs = max_logs
        self.max_log_bytes = max_log_bytes
        self.log_page_cap = log_page_cap
        self._lock = threading.Lock()
        self._stats = Counter(quorum_failures=0, reorgs=0, indexed_headers=0,
                              log_page_attempts=0, log_page_reductions=0)

    def _count(self, metric, amount=1):
        with self._lock:
            self._stats[metric] += amount

    def status(self):
        with self._lock:
            return dict(self._stats)

    def _disagree(self):
        self._count("quorum_failures")
        raise Unavailable("independent providers did not reach the required finalized quorum")

    def _vote(self, providers, needed, fetch, *, collect_voters=True):
        groups = defaultdict(list)
        agreed = None
        for provider in providers:
            try:
                result = fetch(provider)
                key = hashlib.sha256(_json(result).encode()).digest()
            except (RpcError, Unavailable, ValueError, RecursionError):
                continue
            voters = groups[key]
            voters.append(provider)
            if len(voters) == needed:
                if not collect_voters:
                    return result, tuple(voters)
                agreed = result, voters
        if agreed is not None:
            return agreed[0], tuple(agreed[1])
        self._disagree()

    def _read_header(self, provider, tag, expected=None):
        block = self.router.call("eth_getBlockByNumber", [tag, False], provider=provider)
        return _header(block, expected)

    def _finality(self):
        # Freeze membership and the threshold for the entire operation.
        providers = tuple(dict.fromkeys(self.router.trusted_providers()))
        needed = max(self.quorum, len(providers) // 2 + 1)
        healthy = set(self.router.providers())
        providers = tuple(p for p in providers if p in healthy)
        if len(providers) < needed:
            self._disagree()
        reported = {}
        for provider in providers:
            try:
                reported[provider] = self._read_header(provider, "finalized")
            except (RpcError, Unavailable, ValueError):
                continue
        heights = sorted((_quantity(h["number"]) for h in reported.values()), reverse=True)
        if len(heights) < needed:
            self._disagree()
        # No lower than necessary for a quorum, no higher than its finalized heads.
        height = heights[needed - 1]
        eligible = [p for p, head in reported.items() if _quantity(head["number"]) >= height]

        def read(provider):
            header = self._read_header(provider, hex(height), height)
            tagged = reported[provider]
            if tagged["number"] == header["number"] and tagged != header:
                raise ValueError("finalized tag conflicts with numeric header")
            return header

        header, voters = self._vote(eligible, needed, read)
        return _Agreement(header, voters, needed)

    def finalized(self):
        return self._finality().header

    def _at(self, snapshot, height):
        if height == _quantity(snapshot.header["number"]):
            return snapshot
        header, voters = self._vote(snapshot.voters, snapshot.needed,
                                    lambda p: self._read_header(p, hex(height), height))
        return _Agreement(header, voters, snapshot.needed)

    def verified(self, method, params):
        if not isinstance(method, str):
            raise RpcError(-32602, "expected a verified method name")
        is_block = method == "eth_getBlockByNumber"
        arity = 2 if is_block else _STATE_ARGS.get(method)
        if not arity or not isinstance(params, list) or len(params) != arity:
            raise RpcError(-32602, "unsupported verified method or parameters")
        if is_block and type(params[1]) is not bool:
            raise RpcError(-32602, "expected a boolean transaction detail flag")
        if method == "eth_call" and not isinstance(params[0], dict):
            raise RpcError(-32602, "expected a transaction call object")
        if method in _STATE_ARGS and method != "eth_call" and not _matches(_ADDRESS, params[0]):
            raise RpcError(-32602, "expected a 20-byte account address")
        if method == "eth_getStorageAt" and not _matches(_QUANTITY, params[1]):
            raise RpcError(-32602, "expected a storage slot quantity")
        ref = params[0] if is_block else params[-1]
        if ref != "finalized" and not _matches(_QUANTITY, ref):
            raise RpcError(-32602, "verified reads require finalized or a finalized block number")
        snapshot = self._finality()
        if ref != "finalized":
            height = _quantity(ref)
            if height > _quantity(snapshot.header["number"]):
                raise RpcError(-32602, "requested block is above the verified finalized height")
            snapshot = self._at(snapshot, height)

        def read(provider):
            header = snapshot.header
            if is_block:
                block = self.router.call("eth_getBlockByHash", [header["hash"], params[1]],
                                         provider=provider)
                _check_block(block, header, params[1])
                return block
            pinned = {"blockHash": header["hash"], "requireCanonical": True}
            result = self.router.call(method, [*params[:-1], pinned], provider=provider)
            if method in ("eth_getBalance", "eth_getTransactionCount"):
                return hex(_quantity(result))
            valid = _matches(_HASH, result) if method == "eth_getStorageAt" else _data(result)
            if not valid:
                raise ValueError("malformed state result")
            return result.lower()

        def outcome(provider):
            try:
                return True, read(provider)
            except RpcError as error:
                return False, (error.code, error.message, error.data)

        (ok, result), _ = self._vote(snapshot.voters, snapshot.needed, outcome,
                                     collect_voters=False)
        if ok:
            return result
        raise RpcError(*result)

    def _ancestor(self, snapshot, tip):
        # Stored and remote chains each have a common prefix. A mismatch at the tip
        # was already quorum-verified, so binary search avoids an unbounded rewind scan.
        first = self.store.first_height()
        if first is None:
            raise Unavailable("index changed during reconciliation")
        low, high = first, tip[0] - 1
        ancestor = None
        while low <= high:
            height = (low + high) // 2
            local = self.store.header(height)
            if local is None:
                raise Unavailable("index changed during reconciliation")
            remote = self._at(snapshot, height).header
            if local["hash"].lower() == remote["hash"]:
                ancestor = (height, remote["hash"])
                low = height + 1
            else:
                high = height - 1
        if first == 0 and ancestor is None:
            raise Unavailable("verified genesis conflicts with the indexed genesis")
        return first, ancestor

    def index_step(self):
        snapshot = self._finality()
        finalized = _quantity(snapshot.header["number"])
        tip = self.store.tip()
        progress = {"finalized": finalized, "tip": tip[0] if tip else None,
                    "indexed": 0, "rewound": 0}
        if tip and tip[0] > finalized:
            # A stale quorum must not truncate a newer index.
            return progress
        if tip and self._at(snapshot, tip[0]).header["hash"] != tip[1]:
            first, ancestor = self._ancestor(snapshot, tip)
            if not self.store.rewind(tip, ancestor):
                raise Unavailable("index changed during reconciliation")
            progress["rewound"] = tip[0] - (ancestor[0] if ancestor else first - 1)
            progress["tip"] = ancestor[0] if ancestor else None
            self._count("reorgs")
            # Reacquire finality before extending the new branch.
            return progress
        start = tip[0] + 1 if tip else self.store.index_origin()
        if start is None:
            start = self.index_start
        if start is None:
            start = finalized
        previous = tip[1] if tip else None
        headers = []
        for height in range(start, min(finalized + 1, start + self.index_batch)):
            header = self._at(snapshot, height).header
            if previous is not None and header["parentHash"] != previous:
                raise Unavailable("verified headers do not form a contiguous chain")
            headers.append(header)
            previous = header["hash"]
        if headers:
            if not self.store.append(tip, headers):
                raise Unavailable("index changed during append")
            progress["indexed"] = len(headers)
            progress["tip"] = _quantity(headers[-1]["number"])
            self._count("indexed_headers", len(headers))
        return progress

    def _log_bound(self, tag, resolved):
        if _matches(_QUANTITY, tag):
            return _quantity(tag)
        if tag == "earliest":
            return 0
        if tag not in ("latest", "safe", "finalized"):
            raise RpcError(-32602, "log bounds require a block number, earliest, latest, safe or finalized")
        if tag not in resolved:
            try:
                if tag == "latest":
                    height = _quantity(self.router.call("eth_blockNumber", []))
                else:
                    block = self.router.call("eth_getBlockByNumber", [tag, False])
                    height = _quantity(_header(block)["number"])
            except ValueError:
                raise Unavailable("upstream returned an invalid block boundary") from None
            resolved[tag] = height
        return resolved[tag]

    def logs(self, query):
        addresses, topics = _log_filter(query)
        block_hash = query.get("blockHash")
        if block_hash is not None:
            start = stop = 0  # A hash filter is a single RPC with no numeric bounds.
        else:
            resolved = {}
            start = self._log_bound(query.get("fromBlock", "latest"), resolved)
            stop = self._log_bound(query.get("toBlock", "latest"), resolved)
            if stop < start:
                raise RpcError(-32602, "fromBlock exceeds toBlock")
            if stop - start + 1 > self.max_log_span:
                raise RpcError(-32005, "requested block span exceeds configured limit")
        output = {}
        block_hashes = {}
        attempts, total_bytes = 0, 2
        ceiling = window = self.log_page
        while start <= stop:
            if attempts >= self.max_log_pages:
                raise RpcError(-32005, "log page budget exhausted")
            attempts += 1
            self._count("log_page_attempts")
            end = min(stop, start + window - 1)
            page = query if block_hash else dict(query, fromBlock=hex(start), toBlock=hex(end))
            try:
                rows = self.router.call("eth_getLogs", [page])
                if not isinstance(rows, list):
                    raise Unavailable("upstream returned an invalid log page")
                if self.log_page_cap is not None and len(rows) >= self.log_page_cap:
                    raise RpcError(-32005, "log page reached configured provider cap")
            except RpcError as error:
                if not log_limit(error):
                    raise
                if start == end:
                    raise RpcError(-32005, "single block exceeds log query limits") from None
                ceiling = min(ceiling, end - start)
                window = max(1, (end - start + 1) // 2)
                self._count("log_page_reductions")
                continue
            for row in rows:
                height, index, digest = _log_identity(row, addresses, topics)
                if block_hash:
                    if digest != block_hash.lower():
                        raise Unavailable("upstream returned a log from another block")
                    if block_hashes and height not in block_hashes:
                        raise Unavailable("upstream returned multiple heights for one block hash")
                elif not start <= height <= end:
                    raise Unavailable("upstream returned a log outside the requested page")
                if block_hashes.setdefault(height, digest) != digest:
                    raise Unavailable("upstream returned contradictory block hashes")
                key = (height, index)
                if key in output:
                    if output[key] != row:
                        raise Unavailable("upstream returned conflicting logs at one position")
                    continue
                total_bytes += len(_json(row).encode()) + 1
                if len(output) >= self.max_logs or total_bytes > self.max_log_bytes:
                    raise RpcError(-32005, "log result exceeds configured response limit")
                output[key] = row
            start = end + 1
            window = min(ceiling, window * 2)
        return [output[key] for key in sorted(output)]


def _log_filter(query):
    keys = {"fromBlock", "toBlock", "address", "topics", "blockHash"}
    if not isinstance(query, dict) or query.keys() - keys:
        raise RpcError(-32602, "invalid log filter")
    if "blockHash" in query and (not _matches(_HASH, query["blockHash"])
                                 or "fromBlock" in query or "toBlock" in query):
        raise RpcError(-32602, "invalid blockHash filter or conflicting block range")
    addresses = query.get("address", [])
    if isinstance(addresses, str):
        addresses = [addresses]
    if not isinstance(addresses, list) or not all(_matches(_ADDRESS, a) for a in addresses):
        raise RpcError(-32602, "invalid address filter")
    topics = query.get("topics", [])
    if not isinstance(topics, list) or len(topics) > 4:
        raise RpcError(-32602, "invalid topic filter")
    selectors = []
    for topic in topics:
        alternatives = topic if isinstance(topic, list) else [topic]
        if not all(t is None or _matches(_HASH, t) for t in alternatives):
            raise RpcError(-32602, "invalid topic selector")
        selectors.append(set() if None in alternatives else {t.lower() for t in alternatives})
    return {a.lower() for a in addresses}, selectors


def _log_identity(row, addresses, selectors):
    if not isinstance(row, dict):
        raise Unavailable("invalid log result")
    try:
        height = _quantity(row.get("blockNumber"))
        index = _quantity(row.get("logIndex"))
        _quantity(row.get("transactionIndex"))
    except ValueError:
        raise Unavailable("invalid log position") from None
    topics = row.get("topics")
    if (row.get("removed", False) is not False or not _matches(_HASH, row.get("blockHash"))
            or not _matches(_HASH, row.get("transactionHash")) or not _data(row.get("data"))
            or not _matches(_ADDRESS, row.get("address")) or not isinstance(topics, list)
            or len(topics) > 4 or not all(_matches(_HASH, t) for t in topics)):
        raise Unavailable("upstream returned malformed log data")
    if addresses and row["address"].lower() not in addresses:
        raise Unavailable("upstream returned a log from another address")
    if len(selectors) > len(topics) or any(allowed and t.lower() not in allowed
                                           for allowed, t in zip(selectors, topics)):
        raise Unavailable("upstream returned a log outside the topic filter")
    return height, index, row["blockHash"].lower()
