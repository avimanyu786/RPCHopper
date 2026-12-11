"""Bootstrap curated provider groups and refresh a bounded public endpoint catalogue."""

import re
from urllib.parse import urlsplit
from urllib.request import Request

from .network import public_url
from .protocol import decode_json


MAINNET_GENESIS = "0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3"
MAINNET = (
    ("https://ethereum-rpc.publicnode.com/", "publicnode"),
    ("https://eth.drpc.org/", "drpc"),
    ("https://rpc.flashbots.net/fast", "flashbots"),
)
MAX_ENDPOINTS = 32
_PROVIDER = re.compile(r"[a-z][a-z0-9_-]{0,47}")


class Catalogue:
    def __init__(self, chain_id, seeds, open_url):
        self.chain_id = chain_id
        self.open_url = open_url
        self.seeds = []
        self.hosts = set()
        for url, provider in seeds:
            url = public_url(url)
            host = urlsplit(url).hostname
            if not _PROVIDER.fullmatch(provider) or provider == "unverified":
                raise ValueError("invalid provider label")
            if host in self.hosts:
                raise ValueError("configure one endpoint per hostname")
            self.seeds.append((url, provider))
            self.hosts.add(host)
        if len(self.seeds) > MAX_ENDPOINTS:
            raise ValueError("too many seed endpoints")

    def refresh(self, router):
        url = ("https://raw.githubusercontent.com/ethereum-lists/chains/master/"
               f"_data/chains/eip155-{self.chain_id}.json")
        request = Request(url, headers={"Accept": "application/json", "User-Agent": "RPCHopper/1"})
        with self.open_url(request, timeout=5) as response:
            data = response.read(262145)
        if len(data) > 262144:
            raise ValueError("registry document too large")
        record = decode_json(data)
        if (not isinstance(record, dict) or type(record.get("chainId")) is not int
                or record["chainId"] != self.chain_id or not isinstance(record.get("rpc"), list)):
            raise ValueError("unexpected registry document")
        hosts = self.hosts.copy()
        snapshot = []
        for candidate in record["rpc"]:
            if len(hosts) >= MAX_ENDPOINTS:
                break
            try:
                url = public_url(candidate)
            except ValueError:
                continue
            host = urlsplit(url).hostname
            if host not in hosts:
                snapshot.append(url)
                hosts.add(host)
        router.reconcile_discovered(snapshot)
        return len(snapshot)
