"""Run the gateway with explicit, credential-free command-line configuration."""

import argparse
import logging
import math
import os
import signal
import sqlite3
import threading

from .chain import Chain
from .discovery import Catalogue, MAINNET, MAINNET_GENESIS
from .gateway import Gateway, Server
from .network import PublicNetwork, request_budget
from .routing import Router, Transport
from .storage import Store


def positive_int(raw):
    value = int(raw)
    if value < 1:
        raise ValueError("expected a positive integer")
    return value


def rate(raw):
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("expected a positive rate")
    return value


def arguments(argv=None):
    parser = argparse.ArgumentParser(description="Serve a public EVM RPC hopper")
    parser.add_argument("--chain-id", type=positive_int, default=1)
    parser.add_argument("--genesis-hash", help="expected genesis block hash (pinned by default on mainnet)")
    parser.add_argument("--max-head-lag", type=positive_int, default=64)
    parser.add_argument("--seed", action="append", default=[], metavar="OPERATOR=HTTPS_URL",
                        help="repeat for each public seed, replacing the mainnet defaults")
    parser.add_argument("--no-discovery", action="store_true")
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=positive_int, default=8545)
    parser.add_argument("--database", default="rpchopper.sqlite3")
    parser.add_argument("--quorum", type=positive_int, default=2)
    parser.add_argument("--rate", type=rate, default=5, help="default sustained RPC calls per second")
    parser.add_argument("--burst", type=positive_int, default=4)
    parser.add_argument("--provider-rate", action="append", default=[], metavar="OPERATOR=RPS")
    parser.add_argument("--no-index", action="store_true", help="disable background index updates")
    parser.add_argument("--index-start", type=int, help="first block of a new index (default: finalized head)")
    parser.add_argument("--index-batch", type=positive_int, default=8)
    parser.add_argument("--log-page-cap", type=positive_int, help="split log responses at this row count")
    parser.add_argument("--probe-interval", type=positive_int, default=30)
    parser.add_argument("--index-interval", type=positive_int, default=15)
    parser.add_argument("--discovery-interval", type=positive_int, default=3600)
    return parser.parse_args(argv)


def build(args):
    network = PublicNetwork()
    seeds = []
    for entry in args.seed:
        provider, sep, url = entry.partition("=")
        if not sep:
            raise ValueError("invalid seed")
        seeds.append((url, provider))
    if not seeds and args.chain_id == 1:
        seeds = MAINNET
    if not seeds and args.no_discovery:
        raise ValueError("no endpoint source configured")
    catalogue = Catalogue(args.chain_id, seeds, network.open)
    known = {provider for _, provider in catalogue.seeds} | {"unverified"}
    rates = {}
    for entry in args.provider_rate:
        provider, sep, value = entry.partition("=")
        if not sep or provider not in known:
            raise ValueError("unknown provider rate label")
        rates[provider] = rate(value)
    genesis_hash = args.genesis_hash
    if genesis_hash is None and args.chain_id == 1:
        genesis_hash = MAINNET_GENESIS
    store = Store(args.database, args.chain_id, genesis_hash=genesis_hash)
    try:
        router = Router(catalogue.seeds, args.chain_id, transport=Transport(network.open),
                        rate=args.rate, burst=args.burst, provider_rates=rates,
                        genesis_hash=genesis_hash, max_head_lag=args.max_head_lag,
                        cooldown_store=store, validation_ttl=max(300, 3 * args.probe_interval))
        chain = Chain(router, store, args.quorum, index_start=args.index_start,
                      index_batch=args.index_batch, log_page_cap=args.log_page_cap)
        return Gateway(router, chain, store), catalogue
    except BaseException:
        store.close()
        raise


class Workers:
    def __init__(self, gateway, catalogue, args):
        self.stop = threading.Event()
        self.threads = []
        self.gateway = gateway
        self.jobs = [("health", gateway.router.probe, args.probe_interval)]
        if not args.no_index:
            self.jobs.append(("index", gateway.chain.index_step, args.index_interval))
        if not args.no_discovery:
            self.jobs.append(("discovery", lambda: catalogue.refresh(gateway.router), args.discovery_interval))

    def run(self, name, work, interval):
        while not self.stop.is_set():
            try:
                with request_budget(60):
                    result = work()
                self.gateway.worker_result(name, True, result)
            except Exception as exc:
                self.gateway.worker_result(name, False)
                logging.warning("worker_failed worker=%s kind=%s", name, type(exc).__name__)
            self.stop.wait(interval)

    def start(self):
        for name, work, interval in self.jobs:
            thread = threading.Thread(name=name, target=self.run, args=(name, work, interval))
            thread.start()
            self.threads.append(thread)

    def close(self):
        self.stop.set()
        for thread in self.threads:
            thread.join()


def main():
    args = arguments()
    os.umask(0o077)
    logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)
    app, catalogue = build(args)
    try:
        with Server((args.listen, args.port), app) as server:
            workers = Workers(app, catalogue, args)

            def stop(_signal, _frame):
                workers.stop.set()

            signal.signal(signal.SIGTERM, stop)
            signal.signal(signal.SIGINT, stop)
            workers.start()
            try:
                logging.info("gateway_listening port=%d chain_id=%d", args.port, args.chain_id)
                while not workers.stop.is_set():
                    server.handle_request()
            finally:
                workers.close()
    finally:
        app.store.close()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, OverflowError, sqlite3.Error) as exc:
        # Endpoint paths and request arguments are intentionally absent from startup logs.
        raise SystemExit(f"Gateway startup failed ({type(exc).__name__}). Check command-line configuration.") from None
