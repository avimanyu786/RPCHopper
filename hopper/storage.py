"""Chain-scoped SQLite state and in-process coalescing of identical reads."""

from collections.abc import Mapping
from concurrent.futures import Future, wait
from contextlib import contextmanager
import hashlib
import json
import math
import re
import sqlite3
from threading import Lock
import time

from .network import DeadlineExceeded, remaining_budget
from .routing import READ_METHODS


_HASH = re.compile(r"0x[0-9a-fA-F]{64}")
_ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")
_QUANTITY = re.compile(r"0x(?:0|[1-9a-fA-F][0-9a-fA-F]{0,63})")
_DATA = re.compile(r"0x[0-9a-fA-F]*")
_HOLD_KEY = re.compile(r"[A-Za-z0-9_.-]{1,128}")

_HASH_COUNTS = {"eth_getBlockTransactionCountByHash", "eth_getUncleCountByBlockHash"}
_STATE = {"eth_getBalance", "eth_getTransactionCount", "eth_getCode", "eth_getStorageAt"}

# Stateful filters, administrative extensions, broadcasts, and unknown methods
# must each reach their loader. Callers can independently restrict public APIs.
_READS = READ_METHODS | {"hopper_verified", "hopper_finalized"}


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _immutable_request(method, params):
    if not isinstance(params, (list, tuple)) or not params:
        return False
    if method in _HASH_COUNTS:
        return len(params) == 1 and _matches(_HASH, params[0])
    if method not in _STATE:
        return False
    required = 3 if method == "eth_getStorageAt" else 2
    if len(params) != required or not _matches(_ADDRESS, params[0]):
        return False
    if required == 3 and not _matches(_QUANTITY, params[1]):
        return False
    block = params[-1]
    return (
        isinstance(block, Mapping)
        and set(block) <= {"blockHash", "requireCanonical"}
        and _matches(_HASH, block.get("blockHash"))
        and block.get("requireCanonical", False) is False
    )


def _immutable_result(method, result):
    if method == "eth_getCode":
        return _matches(_DATA, result) and len(result) % 2 == 0
    if method == "eth_getStorageAt":
        return _matches(_HASH, result)
    return _matches(_QUANTITY, result)


def _json(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)


class Store:
    """Keep a bounded per-chain FIFO cache and an incremental header index.

    Connections may share a database. Index operations use BEGIN IMMEDIATE and
    compare the durable tip inside the transaction. Flights are process-local.
    """

    def __init__(self, path, chain_id, *, genesis_hash=None, max_cache_entries=4096,
                 max_cache_bytes=64 << 20, max_flights=128):
        if isinstance(chain_id, str):
            chain_id = int(chain_id, 16 if chain_id.startswith("0x") else 10)
        if type(chain_id) is not int or chain_id < 0:
            raise ValueError("chain_id must be a non-negative integer")
        for limit in (max_cache_entries, max_cache_bytes, max_flights):
            if type(limit) is not int or limit < 0:
                raise ValueError("storage limits must be non-negative integers")
        self._chain = str(chain_id)
        if genesis_hash is not None:
            if not _matches(_HASH, genesis_hash):
                raise ValueError("genesis_hash must be a 32-byte hash")
            self._chain += "/" + genesis_hash.lower()
        self._max_entries = max_cache_entries
        self._max_bytes = max_cache_bytes
        self._max_flights = max_flights
        self._flights = {}
        self._lock = Lock()
        self._closed = False
        self._counters = dict(cache_hits=0, cache_misses=0, cache_errors=0,
                              dedup_hits=0, flight_overflows=0, rewinds=0)
        self._db = sqlite3.connect(path, isolation_level=None, check_same_thread=False,
                                   timeout=5)
        try:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS rpc_cache (
                    seq INTEGER PRIMARY KEY, chain TEXT NOT NULL,
                    key BLOB NOT NULL, value BLOB NOT NULL,
                    UNIQUE (chain, key)
                );
                CREATE INDEX IF NOT EXISTS rpc_cache_fifo ON rpc_cache(chain, seq);
                CREATE TABLE IF NOT EXISTS headers (
                    chain TEXT NOT NULL, height INTEGER NOT NULL, hash TEXT NOT NULL,
                    body TEXT NOT NULL, PRIMARY KEY (chain, height)
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS index_origins (
                    chain TEXT PRIMARY KEY, height INTEGER NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS rpc_holds (
                    key TEXT PRIMARY KEY, until REAL NOT NULL
                ) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS rpc_hold_expiry ON rpc_holds(until);
            """)
            with self._write():
                self._trim_cache()
                self._db.execute("""
                    INSERT OR IGNORE INTO index_origins(chain, height)
                    SELECT chain, height FROM headers WHERE chain=? ORDER BY height LIMIT 1
                """, (self._chain,))
        except BaseException:
            self._db.close()
            raise

    @contextmanager
    def _write(self):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._db.execute("COMMIT")
        except BaseException:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def _put(self, key, value):
        with self._write():
            self._db.execute("""
                INSERT INTO rpc_cache(chain, key, value) VALUES(?,?,?)
                ON CONFLICT(chain, key) DO UPDATE SET value=excluded.value
            """, (self._chain, key, value))
            self._trim_cache()

    def _trim_cache(self):
        count, size = self._cache_size()
        if count > self._max_entries or size > self._max_bytes:
            self._db.execute("""
                DELETE FROM rpc_cache WHERE seq IN (
                    SELECT seq FROM (
                        SELECT seq, row_number() OVER newest AS rank,
                               sum(length(value)) OVER newest AS bytes
                        FROM rpc_cache WHERE chain = ?
                        WINDOW newest AS (ORDER BY seq DESC)
                    ) WHERE rank > ? OR bytes > ?
                )
            """, (self._chain, self._max_entries, self._max_bytes))

    def _cache_size(self):
        return self._db.execute("""
            SELECT count(*), coalesce(sum(length(value)), 0)
            FROM rpc_cache WHERE chain = ?
        """, (self._chain,)).fetchone()

    @contextmanager
    def _request_lock(self):
        remaining = remaining_budget()
        timeout = max(0, remaining) if math.isfinite(remaining) else -1
        if not self._lock.acquire(timeout=timeout):
            raise DeadlineExceeded("RPC request deadline exceeded")
        try:
            yield
        finally:
            self._lock.release()

    def cached(self, method, params, loader, *, namespace="rpc"):
        """Call loader() once for overlapping reads, partitioned by trust policy.

        Persist only well-formed hash-anchored state or count results. Missing
        blocks and errors remain retryable. A cache I/O error falls back to RPC.
        """
        if method not in _READS:
            return loader()
        immutable = bool(self._max_entries and self._max_bytes
                         and _immutable_request(method, params))
        key = hashlib.sha256(_json([namespace, method, params]).encode()).digest()
        with self._request_lock():
            if self._closed:
                raise RuntimeError("store closed")
            flight = self._flights.get(key)
            leader = flight is None
            if immutable and leader:
                try:
                    row = self._db.execute(
                        "SELECT value FROM rpc_cache WHERE chain=? AND key=?",
                        (self._chain, key),
                    ).fetchone()
                    if row:
                        value = json.loads(row[0])
                        if _immutable_result(method, value):
                            self._counters["cache_hits"] += 1
                            return value
                        raise ValueError("invalid cached value")
                except (sqlite3.Error, ValueError, TypeError):
                    self._counters["cache_errors"] += 1
                self._counters["cache_misses"] += 1
            if not leader:
                self._counters["dedup_hits"] += 1
            elif len(self._flights) < self._max_flights:
                flight = self._flights[key] = Future()
            else:
                self._counters["flight_overflows"] += 1

        if not leader:
            remaining = remaining_budget()
            if math.isfinite(remaining):
                done, _ = wait((flight,), timeout=max(0, remaining))
                if not done:
                    raise DeadlineExceeded("RPC request deadline exceeded")
            return flight.result()
        try:
            value = loader()
            if (immutable and isinstance(value, str)
                    and len(value) + 2 <= self._max_bytes
                    and _immutable_result(method, value)):
                encoded = _json(value).encode("ascii")
                with self._lock:
                    if not self._closed:
                        try:
                            self._put(key, encoded)
                        except sqlite3.Error:
                            self._counters["cache_errors"] += 1
            if flight is not None:
                flight.set_result(value)
            return value
        except BaseException as exc:
            if flight is not None:
                flight.set_exception(exc)
            raise
        finally:
            if flight is not None:
                with self._lock:
                    del self._flights[key]

    def _tip(self):
        return self._db.execute("""
            SELECT height, hash FROM headers WHERE chain=?
            ORDER BY height DESC LIMIT 1
        """, (self._chain,)).fetchone()

    def tip(self):
        with self._lock:
            return self._tip()

    def first_height(self):
        with self._lock:
            return self._db.execute(
                "SELECT min(height) FROM headers WHERE chain=?", (self._chain,)
            ).fetchone()[0]

    def _index_origin(self):
        row = self._db.execute(
            "SELECT height FROM index_origins WHERE chain=?", (self._chain,)
        ).fetchone()
        return row[0] if row else None

    def index_origin(self):
        """First height of this index, including after an entire suffix is rewound."""
        with self._lock:
            return self._index_origin()

    def cooldowns(self):
        """Return unexpired upstream embargoes, shared across chain namespaces."""
        with self._lock, self._write():
            self._db.execute("DELETE FROM rpc_holds WHERE until<=?", (time.time(),))
            return dict(self._db.execute("SELECT key,until FROM rpc_holds"))

    def hold(self, key, until):
        """Retain the longest provider-specified absolute expiry for an opaque key."""
        if not _matches(_HOLD_KEY, key):
            raise ValueError("invalid cooldown key")
        if type(until) not in (int, float) or not math.isfinite(until):
            raise ValueError("invalid cooldown expiry")
        now = time.time()
        with self._lock, self._write():
            self._db.execute("DELETE FROM rpc_holds WHERE until<=?", (now,))
            if until > now:
                self._db.execute("""
                    INSERT INTO rpc_holds(key, until) VALUES(?,?)
                    ON CONFLICT(key) DO UPDATE SET until=excluded.until
                    WHERE rpc_holds.until < excluded.until
                """, (key, until))

    def header(self, height):
        with self._lock:
            row = self._db.execute(
                "SELECT body FROM headers WHERE chain=? AND height=?", (self._chain, height)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def append(self, expected_tip, headers):
        """Append a linked batch atomically; return False on a stale cursor."""
        previous = expected_tip
        rows = []
        for header in headers:
            number, digest, parent = (header.get(k) for k in ("number", "hash", "parentHash"))
            if not (_matches(_QUANTITY, number) and _matches(_HASH, digest)
                    and _matches(_HASH, parent)):
                raise ValueError("invalid indexed header")
            height = int(number, 16)
            if height > (1 << 63) - 1:
                raise ValueError("header height exceeds SQLite integer range")
            if previous is not None and (height - 1, parent.lower()) != previous:
                raise ValueError("discontinuous header batch")
            previous = height, digest.lower()
            rows.append((self._chain, height, digest.lower(), _json(header)))
        with self._lock, self._write():
            if self._tip() != expected_tip:
                return False
            if rows and expected_tip is None:
                self._db.execute(
                    "INSERT OR IGNORE INTO index_origins(chain,height) VALUES(?,?)",
                    (self._chain, rows[0][1]),
                )
                if self._index_origin() != rows[0][1]:
                    raise ValueError("empty index must resume at its original height")
            self._db.executemany(
                "INSERT INTO headers(chain,height,hash,body) VALUES(?,?,?,?)", rows
            )
            return True

    def rewind(self, expected_tip, ancestor):
        """Remove the suffix after a stored ancestor if the tip still matches."""
        with self._lock:
            with self._write():
                if self._tip() != expected_tip:
                    return False
                cutoff = -1
                if ancestor is not None:
                    cutoff, digest = ancestor
                    row = self._db.execute(
                        "SELECT hash FROM headers WHERE chain=? AND height=?",
                        (self._chain, cutoff),
                    ).fetchone()
                    if row != (digest,):
                        return False
                deleted = self._db.execute(
                    "DELETE FROM headers WHERE chain=? AND height>?", (self._chain, cutoff)
                ).rowcount
            if deleted:
                self._counters["rewinds"] += 1
            return True

    def stats(self):
        with self._lock:
            entries, size = self._cache_size()
            tip = self._tip()
            return {**self._counters, "inflight": len(self._flights),
                    "cache_entries": entries, "cache_bytes": size,
                    "index_origin": self._index_origin(),
                    "indexed_height": tip[0] if tip else None}

    def close(self):
        with self._lock:
            self._closed = True
            self._db.close()
