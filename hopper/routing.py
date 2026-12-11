"""Bounded read-only EVM JSON-RPC transport and adaptive endpoint selection."""

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from hashlib import sha256
from http.client import HTTPException
import json
import math
import random
import re
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request
from uuid import uuid4

from .network import DeadlineExceeded, remaining_budget
from .protocol import decode_json


READ_METHODS = frozenset({
    "eth_blockNumber", "eth_call", "eth_chainId", "eth_createAccessList",
    "eth_estimateGas", "eth_feeHistory", "eth_gasPrice", "eth_getBalance",
    "eth_getBlockByHash", "eth_getBlockByNumber", "eth_getBlockReceipts",
    "eth_getBlockTransactionCountByHash", "eth_getBlockTransactionCountByNumber",
    "eth_getCode", "eth_getLogs", "eth_getProof", "eth_getStorageAt",
    "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex",
    "eth_getTransactionByHash", "eth_getTransactionCount", "eth_getTransactionReceipt",
    "eth_getUncleByBlockHashAndIndex", "eth_getUncleByBlockNumberAndIndex",
    "eth_getUncleCountByBlockHash", "eth_getUncleCountByBlockNumber",
    "eth_maxPriorityFeePerGas", "eth_syncing", "net_version", "web3_clientVersion",
})


class RpcError(Exception):
    """An upstream JSON-RPC application error. The message is untrusted."""

    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


class Unavailable(Exception):
    """No eligible upstream could serve the request."""


class UpstreamFailure(Unavailable):
    """Endpoint failure with optional server-specified minimum cooldown."""

    def __init__(self, message, *, retry_after=0.0, rate_limited=False):
        super().__init__(message)
        self.retry_after = retry_after
        self.rate_limited = rate_limited


def _retry_after(value):
    if not value:
        return 0.0
    value = value.strip()
    if re.fullmatch(r"[0-9]+", value):
        return float(value)
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
    except (TypeError, ValueError, OverflowError, OSError):
        return 0.0


def _http_error(status, headers, method):
    delay = _retry_after(headers.get("Retry-After") if headers else None)
    if status == 413 and method == "eth_getLogs":
        return RpcError(-32005, "RPC response range exceeds provider limit")
    if status in (400, 413, 422):
        return RpcError(-32602, "Upstream rejected request parameters")
    return UpstreamFailure("Upstream HTTP failure", retry_after=delay,
                           rate_limited=status == 429)


class Transport:
    """The opener supplies URL policy, verified TLS and redirect handling."""

    def __init__(self, open_url, *, timeout=5.0, max_response_bytes=8 * 1024 * 1024):
        if not math.isfinite(timeout) or timeout <= 0 or max_response_bytes < 1:
            raise ValueError("Invalid transport limits")
        self.open_url = open_url
        self.timeout = timeout
        self.max_response_bytes = max_response_bytes

    def __call__(self, url, method, params):
        request_id = uuid4().hex
        data = json.dumps({"jsonrpc": "2.0", "method": method, "params": params,
                           "id": request_id}, allow_nan=False, separators=(",", ":")).encode()
        request = Request(url, data=data, headers={
            "Content-Type": "application/json", "Accept": "application/json",
            "Accept-Encoding": "identity",
        })
        deadline = time.monotonic() + self.timeout
        try:
            with self.open_url(request, timeout=self.timeout) as response:
                status = getattr(response, "status", 200)
                if not 200 <= status < 300:
                    raise _http_error(status, response.headers, method)
                if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise UpstreamFailure("Unsupported upstream encoding")
                raw = bytearray()
                read = getattr(response, "read1", response.read)
                while len(raw) <= self.max_response_bytes:
                    if time.monotonic() >= deadline:
                        raise UpstreamFailure("Upstream deadline exceeded")
                    chunk = read(min(65536, self.max_response_bytes + 1 - len(raw)))
                    if not chunk:
                        break
                    raw.extend(chunk)
                if len(raw) > self.max_response_bytes:
                    if method == "eth_getLogs":
                        raise RpcError(-32005, "RPC response range exceeds byte limit")
                    raise UpstreamFailure("Upstream response too large")
            body = decode_json(raw)
        except HTTPError as error:
            failure = _http_error(error.code, error.headers, method)
            error.close()
            raise failure from None
        except (OSError, HTTPException, ValueError, RecursionError):
            raise UpstreamFailure("Invalid or unavailable upstream response") from None

        if (not isinstance(body, dict) or body.get("jsonrpc") != "2.0"
                or body.get("id") != request_id or ("result" in body) == ("error" in body)):
            raise UpstreamFailure("Invalid upstream JSON-RPC envelope")
        if "result" in body:
            return body["result"]
        error = body["error"]
        if (not isinstance(error, dict) or type(error.get("code")) is not int
                or not isinstance(error.get("message"), str)):
            raise UpstreamFailure("Invalid upstream JSON-RPC error")
        raise RpcError(error["code"], error["message"][:2048], error.get("data"))


@dataclass
class _Budget:
    tokens: float
    updated: float
    cooldown: float = 0.0

    def delay(self, now, rate, burst):
        self.tokens = min(burst, self.tokens + (now - self.updated) * rate)
        self.updated = now
        return max(0.0, (1.0 - self.tokens) / rate)


@dataclass
class _Endpoint:
    url: str
    provider: str
    cooldown_key: str
    budget: _Budget
    validated_at: float = -math.inf
    head: int | None = None
    latency: float = 0.25
    inflight: int = 0
    calls: int = 0
    errors: int = 0
    consecutive: int = 0
    generation: int = 0
    chain_generation: int = 0
    retry_at: float = 0.0
    archive_penalty_until: float = 0.0
    unsupported: dict = field(default_factory=dict)


def _capability(method, params):
    if method == "eth_getBlockByNumber" and isinstance(params, list) and params:
        if params[0] in ("safe", "finalized"):
            return method + "/" + params[0]
    tag = _state_selector(method, params)
    if isinstance(tag, dict) and ("blockHash" in tag or "blockNumber" in tag):
        return method + "/block-selector"
    return method


_STATE_TAG_POSITION = {
    "eth_call": 1, "eth_createAccessList": 1, "eth_estimateGas": 1, "eth_getBalance": 1,
    "eth_getCode": 1, "eth_getProof": 2, "eth_getStorageAt": 2, "eth_getTransactionCount": 1,
}


def _state_selector(method, params):
    index = _STATE_TAG_POSITION.get(method)
    if index is None or not isinstance(params, list) or len(params) <= index:
        return None
    return params[index]


def _historical(method, params):
    tag = _state_selector(method, params)
    return isinstance(tag, dict) or (isinstance(tag, str) and (tag == "earliest" or tag.startswith("0x")))


def log_limit(error):
    message = error.message.lower()
    return error.code == -32005 or any(s in message for s in (
        "block range", "too many results", "too many logs", "response size",
        "query returned more than", "result limit", "range is too",
    ))


def _single_log_block(params):
    if not isinstance(params, list) or len(params) != 1:
        return False
    query = params[0]
    return isinstance(query, dict) and ("blockHash" in query or
           ("fromBlock" in query and query["fromBlock"] == query.get("toBlock")))


def _classify_error(error, method, capability, params):
    message = error.message.lower()
    if error.code in (3, -32015) or "revert" in message:
        return None
    if error.code == 429 or any(s in message for s in (
        "rate limit", "rate-limit", "too many requests", "requests per second",
        "request rate", "compute units per second",
    )):
        return UpstreamFailure("Upstream rate limited", rate_limited=True)
    if method == "eth_getLogs" and log_limit(error):
        return "log limit" if _single_log_block(params) else None
    if _historical(method, params) and any(s in message for s in (
        "missing trie node", "historical state", "state is not available",
        "state not available", "state is pruned", "state has been pruned",
        "no state available", "pruned historical",
    )):
        return "archive"
    if error.code in (-32603, -32002):
        return UpstreamFailure("Upstream reported an internal or availability failure")
    if error.code == -32601:
        return method
    if capability.endswith("/block-selector") and any(s in message for s in (
        "cannot unmarshal object", "expected block number", "invalid block parameter",
        "unknown field \"blockhash\"", "eip-1898", "block selector",
    )):
        return capability
    if method == "eth_getBlockByNumber" and capability != method and any(s in message for s in (
        "unsupported", "not supported", "unknown block", "invalid block",
        "invalid argument", "invalid params", "not available",
    )):
        return capability
    if error.code == -32004:
        return method
    return None


class Router:
    """Each admission reserves endpoint and provider tokens while holding one lock."""

    def __init__(self, endpoints, chain_id, *, transport, rate=10.0, burst=8,
                 max_inflight=4, max_attempts=4, failure_threshold=3,
                 backoff_base=1.0, backoff_max=60.0, circuit_seconds=15.0,
                 capability_ttl=300.0, validation_ttl=300.0, local_wait=1.0,
                 max_endpoints=128, probe_workers=4, provider_rates=None, clock=time.monotonic,
                 sleep=time.sleep, jitter=random.random, genesis_hash=None, max_head_lag=64,
                 cooldown_store=None, wall_clock=time.time):
        if (type(chain_id) is not int or chain_id < 1
                or any(type(n) is not int or n < 1 for n in (
                    burst, max_inflight, max_attempts, failure_threshold,
                    max_endpoints, probe_workers))
                or any(not math.isfinite(n) or n <= 0 for n in (
                    rate, backoff_base, backoff_max, circuit_seconds,
                    capability_ttl, validation_ttl))
                or not math.isfinite(local_wait) or local_wait < 0
                or type(max_head_lag) is not int or max_head_lag < 0):
            raise ValueError("Invalid router configuration")
        self.chain_id = chain_id
        if genesis_hash is not None and (
                not isinstance(genesis_hash, str) or not re.fullmatch(r"0x[0-9a-fA-F]{64}", genesis_hash)):
            raise ValueError("Invalid genesis block hash")
        self.genesis_hash = genesis_hash and genesis_hash.lower()
        self.max_head_lag = max_head_lag
        self.transport = transport
        self.rate = rate
        self.burst = burst
        self.max_inflight = max_inflight
        self.max_attempts = max_attempts
        self.provider_rates = dict(provider_rates or {})
        if any(not math.isfinite(n) or n <= 0 for n in self.provider_rates.values()):
            raise ValueError("Invalid provider rate")
        self.failure_threshold = failure_threshold
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.circuit_seconds = circuit_seconds
        self.capability_ttl = capability_ttl
        self.validation_ttl = validation_ttl
        self.local_wait = local_wait
        self.max_endpoints = max_endpoints
        self.probe_workers = probe_workers
        self.clock = clock
        self.wall_clock = wall_clock
        self.sleep = sleep
        self.jitter = jitter
        self._lock = threading.Lock()
        self._probe_lock = threading.Lock()
        self._probe_offset = 0
        self._endpoints = {}
        self._budgets = {}
        self._store = cooldown_store
        self._holds = {}
        self._pending_holds = {}
        self._store_loaded = cooldown_store is None
        self._store_errors = 0
        self._sync_holds()
        for url, provider in endpoints:
            self.add(url, provider)

    def add(self, url, provider):
        """Register an endpoint. A later alias cannot change its voting identity."""
        if not isinstance(provider, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", provider):
            raise ValueError("Invalid provider label")
        with self._lock:
            return self._add_locked(url, provider)

    def _add_locked(self, url, provider):
        if url in self._endpoints or len(self._endpoints) >= self.max_endpoints:
            return False
        now = self.clock()
        self._budgets.setdefault(provider, _Budget(self.burst, now))
        key = "ep-" + sha256(url.encode()).hexdigest()
        ep = _Endpoint(url, provider, key, _Budget(self.burst, now))
        self._endpoints[url] = ep
        self._restore(ep, now, self.wall_clock())
        return True

    def _restore(self, ep, now, wall):
        # Persist wall-clock expiries. All scheduling uses the monotonic clock.
        ep.retry_at = max(ep.retry_at, now + self._holds.get(ep.cooldown_key, 0) - wall)
        budget = self._budgets[ep.provider]
        budget.cooldown = max(budget.cooldown, now + self._holds.get("op-" + ep.provider, 0) - wall)

    def _persist(self, holds):
        # SQLite may block. Call it only outside the routing lock.
        for key, until in holds:
            try:
                self._store.hold(key, until)
            except Exception:
                with self._lock:
                    self._store_errors += 1
            else:
                with self._lock:
                    if self._pending_holds.get(key, 0) <= until:
                        self._pending_holds.pop(key, None)

    def _sync_holds(self):
        with self._lock:
            wall = self.wall_clock()
            self._holds = {k: v for k, v in self._holds.items() if v > wall}
            pending = list(self._pending_holds.items())
        if self._store is None:
            return
        self._persist(pending)
        try:
            loaded = self._store.cooldowns()
        except Exception:
            with self._lock:
                self._store_errors += 1
            return
        with self._lock:
            for key, until in loaded.items():
                self._holds[key] = max(until, self._holds.get(key, 0))
            self._store_loaded = True
            now, wall = self.clock(), self.wall_clock()
            for ep in self._endpoints.values():
                self._restore(ep, now, wall)

    def reconcile_discovered(self, urls):
        """Install a registry snapshot atomically, retaining state of surviving URLs."""
        snapshot = dict.fromkeys(urls)
        with self._lock:
            retired = [url for url, ep in self._endpoints.items()
                       if ep.provider == "unverified" and url not in snapshot]
            for url in retired:
                del self._endpoints[url]
            for url in snapshot:
                self._add_locked(url, "unverified")

    def _head_floor(self, now):
        # One vote per configured operator. An unverified group or a lone
        # outlier cannot push healthy nodes below the height threshold.
        heads = {}
        for ep in self._endpoints.values():
            if ep.provider == "unverified":
                continue
            previous = heads.setdefault(ep.provider, -1)
            if ep.head is not None and now - ep.validated_at < self.validation_ttl:
                heads[ep.provider] = max(previous, ep.head)
        required = max(2, len(heads) // 2 + 1)
        reported = sorted(heads.values(), reverse=True)
        if len(reported) < required:
            return 0
        return max(0, reported[required - 1] - self.max_head_lag)

    def _ready(self, ep, now, floor):
        return (now - ep.validated_at < self.validation_ttl and ep.retry_at <= now
                and self._budgets[ep.provider].cooldown <= now
                and ep.head is not None and ep.head >= floor)

    def providers(self):
        with self._lock:
            now = self.clock()
            floor = self._head_floor(now)
            return sorted({ep.provider for ep in self._endpoints.values()
                           if ep.provider != "unverified" and self._ready(ep, now, floor)})

    def trusted_providers(self):
        with self._lock:
            return sorted({ep.provider for ep in self._endpoints.values()
                           if ep.provider != "unverified"})

    def status(self):
        with self._lock:
            now = self.clock()
            floor = self._head_floor(now)
            ready = 0
            endpoints = []
            for ep in self._endpoints.values():
                eligible = self._ready(ep, now, floor)
                ready += int(eligible)
                until = max(ep.retry_at, self._budgets[ep.provider].cooldown)
                if until > now:
                    state = "open" if ep.consecutive >= self.failure_threshold else "backoff"
                elif ep.head is not None and ep.head < floor and now - ep.validated_at < self.validation_ttl:
                    state = "lagging"
                elif ep.consecutive >= self.failure_threshold:
                    state = "half-open"
                else:
                    state = "ready" if eligible else "unvalidated"
                endpoints.append({
                    "id": ep.cooldown_key[3:15], "provider": ep.provider,
                    "state": state, "ready": eligible,
                    "head": ep.head, "head_age_seconds": round(now - ep.validated_at, 2)
                    if math.isfinite(ep.validated_at) else None,
                    "latency_ms": round(ep.latency * 1000, 2),
                    "inflight": ep.inflight, "calls": ep.calls, "errors": ep.errors,
                    "cooldown_seconds": round(max(0.0, until - now), 2)
                    if math.isfinite(until) else None,
                    "unsupported": sorted(k for k, expiry in ep.unsupported.items() if expiry > now),
                })
            return {"ready_count": ready, "endpoints": endpoints,
                    "cooldown_store_errors": self._store_errors,
                    "cooldown_store_loaded": self._store_loaded,
                    "cooldown_writes_pending": len(self._pending_holds)}

    def _reserve(self, candidates, method, capability, validating=False, historical=False,
                 chain_generation=None):
        """Select and acquire atomically. Only local token deficits are waitable."""
        with self._lock:
            if not self._store_loaded:
                return None, math.inf
            now = self.clock()
            floor = self._head_floor(now) if not validating else 0
            available = []
            wait = math.inf
            for ep in candidates:
                provider_budget = self._budgets[ep.provider]
                if (self._endpoints.get(ep.url) is not ep
                        or (chain_generation is not None and ep.chain_generation != chain_generation)
                        or ep.retry_at > now or provider_budget.cooldown > now
                        or (not validating and not self._ready(ep, now, floor))
                        or ep.inflight >= self.max_inflight
                        or (ep.consecutive >= self.failure_threshold and ep.inflight)
                        or ep.unsupported.get(method, 0) > now
                        or ep.unsupported.get(capability, 0) > now):
                    continue
                operator_rate = self.provider_rates.get(ep.provider, self.rate)
                delay = max(ep.budget.delay(now, operator_rate, self.burst),
                            provider_budget.delay(now, operator_rate, self.burst))
                if delay > 0:
                    wait = min(wait, delay)
                else:
                    available.append(ep)
            if not available:
                return None, wait
            ep = min(available, key=lambda e: (historical and e.archive_penalty_until > now,
                                               e.latency * (1 + e.inflight), e.calls))
            ep.budget.tokens -= 1
            self._budgets[ep.provider].tokens -= 1
            ep.inflight += 1
            ep.calls += 1
            return (ep, ep.generation, ep.chain_generation, now), 0.0

    def _failed(self, ep, failure, now):
        ep.errors += 1
        ep.consecutive += 1
        ep.generation += 1
        delay = self.backoff_base * 2 ** min(30, ep.consecutive - 1)
        delay = min(self.backoff_max, delay * (1 + 0.25 * self.jitter()))
        if ep.consecutive >= self.failure_threshold:
            delay = max(delay, self.circuit_seconds)
        ep.retry_at = max(ep.retry_at, now + max(delay, failure.retry_after))
        if failure.rate_limited:
            budget = self._budgets[ep.provider]
            budget.cooldown = max(budget.cooldown, ep.retry_at)
        if not failure.rate_limited and failure.retry_after <= 0:
            return []
        # The year-9999 ceiling also represents Retry-After values outside the
        # range of a floating-point Unix timestamp. Local holds stay unbounded.
        expiry = min(253402300799.0, self.wall_clock() + (ep.retry_at - now))
        keys = [ep.cooldown_key]
        if failure.rate_limited:
            keys.append("op-" + ep.provider)
        writes = []
        for key in keys:
            until = max(expiry, self._holds.get(key, 0))
            self._holds[key] = until
            if self._store is not None:
                self._pending_holds[key] = until
                writes.append((key, until))
        return writes

    def _attempt(self, ticket, method, params, capability, *, validating=False):
        ep, generation, chain_generation, start = ticket
        try:
            try:
                result = self.transport(ep.url, method, params)
            except RpcError as error:
                kind = _classify_error(error, method, capability, params)
                if isinstance(kind, UpstreamFailure):
                    raise kind from None
                if kind:
                    with self._lock:
                        expiry = self.clock() + self.capability_ttl
                        if kind == "archive":
                            ep.archive_penalty_until = expiry
                        elif kind != "log limit":
                            ep.unsupported[kind] = expiry
                    raise _TryAnother(error) from None
                raise
            height = None
            if method in ("eth_chainId", "eth_blockNumber"):
                if isinstance(result, str) and re.fullmatch(r"0x(0|[1-9a-fA-F][0-9a-fA-F]{0,63})", result):
                    height = int(result, 16)
                elif method == "eth_blockNumber":
                    raise UpstreamFailure("Invalid upstream head quantity")
            wrong_id = method == "eth_chainId" and height != self.chain_id
            check_genesis = (self.genesis_hash is not None and method == "eth_getBlockByNumber"
                             and isinstance(params, list) and params and params[0] == "0x0")
            wrong_genesis = check_genesis and (
                not isinstance(result, dict) or result.get("number") != "0x0"
                or not isinstance(result.get("hash"), str)
                or result["hash"].lower() != self.genesis_hash)
            if wrong_id or wrong_genesis:
                with self._lock:
                    ep.chain_generation += 1
                    ep.validated_at = -math.inf
                    ep.head = None
                raise UpstreamFailure("Upstream chain identity mismatch")
            if method == "eth_getBlockByNumber" and capability != method and result is None:
                with self._lock:
                    ep.unsupported[capability] = self.clock() + self.capability_ttl
                raise _TryAnother(RpcError(-32004, "Block tag unavailable"))
            with self._lock:
                now = self.clock()
                if self._endpoints.get(ep.url) is not ep:
                    raise UpstreamFailure("Upstream removed from registry")
                if chain_generation != ep.chain_generation:
                    raise UpstreamFailure("Upstream chain identity changed")
                if validating and method == "eth_blockNumber":
                    ep.validated_at = now
                    ep.head = height
                if generation == ep.generation and (not validating or method == "eth_blockNumber"):
                    ep.consecutive = 0
                    ep.retry_at = 0.0
                duration = max(0.001, now - start)
                ep.latency = duration if ep.calls == 1 else 0.75 * ep.latency + 0.25 * duration
            return result
        except UpstreamFailure as failure:
            with self._lock:
                writes = self._failed(ep, failure, self.clock())
            self._persist(writes)
            raise
        except (OSError, HTTPException, Unavailable):
            failure = UpstreamFailure("Upstream request failed")
            with self._lock:
                self._failed(ep, failure, self.clock())
            raise failure from None
        except (RpcError, _TryAnother):
            with self._lock:
                ep.errors += 1
                if not validating and generation == ep.generation:
                    ep.consecutive = 0
                    ep.retry_at = 0.0
            raise
        finally:
            with self._lock:
                ep.inflight -= 1

    def _probe_one(self, ep):
        calls = [("eth_chainId", [])]
        if self.genesis_hash:
            calls.append(("eth_getBlockByNumber", ["0x0", False]))
        calls.extend([("eth_blockNumber", []), ("eth_getBlockByNumber", ["finalized", False])])
        with self._lock:
            chain_generation = ep.chain_generation
        # Give required validation safe access to low-rate providers. Optional
        # capability samples yield immediately when the token budget is spent.
        deadline = self.clock() + min(60.0, remaining_budget())
        for method, params in calls:
            if remaining_budget() <= 0:
                return
            capability = _capability(method, params)
            validating = capability == method
            while True:
                ticket, delay = self._reserve([ep], method, capability, validating,
                                              chain_generation=chain_generation)
                if ticket:
                    break
                delay = max(0.001, delay)
                if not validating or self.clock() + delay >= deadline or delay >= remaining_budget():
                    return
                self.sleep(delay)
            try:
                self._attempt(ticket, method, params, capability, validating=validating)
            except (RpcError, _TryAnother, Unavailable):
                return

    def probe(self):
        """Refresh chain identity, head and finalized-read support using shared budgets."""
        if not self._probe_lock.acquire(blocking=False):
            return
        try:
            self._sync_holds()
            with self._lock:
                endpoints = list(self._endpoints.values())
                if not endpoints:
                    return
                offset = self._probe_offset % len(endpoints)
                self._probe_offset = offset + 1
            endpoints = endpoints[offset:] + endpoints[:offset]
            with ThreadPoolExecutor(max_workers=min(self.probe_workers, len(endpoints))) as pool:
                futures = [pool.submit(copy_context().run, self._probe_one, ep) for ep in endpoints]
                for future in futures:
                    future.result()
        finally:
            self._probe_lock.release()

    def call(self, method, params, *, exclude_providers=(), provider=None):
        if method not in READ_METHODS:
            raise RpcError(-32601, "Method unavailable")
        capability = _capability(method, params)
        with self._lock:
            candidates = [ep for ep in self._endpoints.values()
                          if (provider is None or ep.provider == provider)
                          and ep.provider not in exclude_providers]
            now = self.clock()
            floor = self._head_floor(now)
            ready = [ep for ep in candidates if self._ready(ep, now, floor)]
            if ready and all(ep.unsupported.get(method, 0) > now for ep in ready):
                raise RpcError(-32601, "Method unavailable")
            if capability != method and ready and all(
                max(ep.unsupported.get(method, 0), ep.unsupported.get(capability, 0)) > now
                for ep in ready
            ):
                raise RpcError(-32004, "Block tag unavailable")
        deadline = self.clock() + self.local_wait
        last_error = None
        attempts = 0
        while candidates and attempts < self.max_attempts:
            if remaining_budget() <= 0:
                raise DeadlineExceeded("RPC request deadline exceeded")
            ticket, delay = self._reserve(candidates, method, capability,
                                          historical=_historical(method, params))
            if not ticket:
                # Round token waits up slightly to cope with timer granularity.
                delay = max(delay, 0.001)
                if self.clock() + delay > deadline:
                    break
                if delay >= remaining_budget():
                    raise DeadlineExceeded("RPC request deadline exceeded")
                self.sleep(delay)
                continue
            attempts += 1
            candidates.remove(ticket[0])
            try:
                return self._attempt(ticket, method, params, capability)
            except _TryAnother as retry:
                last_error = retry.error
            except UpstreamFailure:
                continue
        if last_error:
            raise last_error
        raise Unavailable("No eligible RPC endpoint")


class _TryAnother(Exception):
    def __init__(self, error):
        super().__init__()
        self.error = error
