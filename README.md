# **RPCHopper**

*Decentralizing access to decentralized infrastructure.*

RPCHopper is a read-only HTTP JSON-RPC gateway for EVM chains. It discovers public endpoints, validates their network identity and routes requests according to latency, load, capabilities and quotas. Ethereum mainnet has three configured operators out of the box. No account, API key or paid subscription is required.

## Run locally

Docker Compose publishes the gateway at `127.0.0.1:8545` and keeps SQLite state in a named volume. Start a tmux session for the build.

```sh
tmux new-session -s rpchopper
docker compose --env-file /dev/null up --build -d hopper
```

The listener starts while endpoints are being validated. `/readyz` returns HTTP 200 when ordinary reads have an eligible endpoint. Check the initial state and request a verified finalized header.

```sh
curl -sS http://127.0.0.1:8545/readyz
curl -sS -H 'Content-Type: application/json' http://127.0.0.1:8545/ \
  -d '{"jsonrpc":"2.0","id":1,"method":"hopper_finalized","params":[]}'
```

The same application runs directly from this checkout with Python 3.12 and its standard library.

```sh
python3.12 -m hopper --help
python3.12 -m hopper --database ./rpchopper.sqlite3
```

## Choose the read you need

| RPC method | Result and trust policy |
| --- | --- |
| Ordinary EVM reads, e.g. `eth_blockNumber`, `eth_getBalance`, `eth_getTransactionReceipt` | A validated endpoint serves the request. The full allowlist is in [routing.py](hopper/routing.py). |
| `eth_getLogs` | Bounded, adaptive pagination. Returns accepted pages in one sorted response. A detected limit or contradiction fails the query. An upstream can silently omit logs. |
| `hopper_finalized` with `[]` | A group of independent configured operators agrees on a common finalized block's `number`, `hash` and `parentHash`. |
| `hopper_verified` with `[method, params]` | Operators must agree on the block and the result. Use `eth_getBlockByNumber`, `eth_getBalance`, `eth_getCode`, `eth_getStorageAt`, `eth_getTransactionCount` or `eth_call`. Supply `"finalized"` or a hexadecimal block number at or below the verified finalized height. |
| `hopper_indexedHeader` with `[height]` | Looks up a previously indexed header by decimal JSON integer. Returns `null` outside local coverage. |

For example, this state read asks independent operators for the balance at the same finalized block hash.

```sh
curl -sS -H 'Content-Type: application/json' http://127.0.0.1:8545/ \
  -d '{"jsonrpc":"2.0","id":2,"method":"hopper_verified","params":["eth_getBalance",["0x0000000000000000000000000000000000000000","finalized"]]}'
```

Use JSON-RPC 2.0 with positional parameters. Batches accept up to 16 requests. Notifications execute and produce HTTP 204 when there are no replies. Error `-32099` means the gateway could not serve or verify the read within the available endpoint set and budget. Query limits use `-32005`. Signing, broadcasts, subscriptions and stateful filters fall outside this interface.

## Configure a network

| Setting | Behaviour |
| --- | --- |
| `--chain-id N`, `--genesis-hash HASH` | Select a chain and optionally pin its genesis. Ethereum mainnet pins its known genesis by default. Use a separate database for distinct unpinned networks that reuse a chain ID. |
| `--seed operator=https://host/path` | Repeat to replace the built-in seeds. Assign one label per actual operator, including across its different hostnames. Use only public, credential-free URLs. |
| `--no-discovery`, `--discovery-interval SECONDS` | Limit routing to seeds or change the registry refresh interval, which defaults to one hour. Discovered endpoints may serve ordinary reads. Only labelled seeds vote. |
| `--quorum N` | Required matching operators, minimum two. A strict majority of the entire configured operator set is also required. Outages preserve the vote threshold. |
| `--rate RPS`, `--burst N`, `--provider-rate operator=RPS` | Set sustained rates and burst capacity. Defaults are 5 calls/second and a burst of 4. Configure these against the published quota for each operator. All unverified discoveries share the label `unverified`. |
| `--probe-interval SECONDS`, `--max-head-lag BLOCKS` | Probe every 30 seconds by default. A fresh trusted majority can establish that an endpoint trails the reference head by more than the default 64 blocks. |
| `--index-start N`, `--index-batch N`, `--index-interval SECONDS` | A new index starts at the first verified finalized height by default. Choose a historical starting height for backfill. Each pass appends up to eight headers and runs again after 15 seconds by default. |
| `--log-page-cap N` | Treat an inclusive provider result count as potentially truncated and reduce the page size. Set it to the smallest known limit among the selected providers. |
| `--no-index` | Disable background index updates. Verified reads remain available on demand. |

When changing settings in Compose, replace the service's `command` and include `--listen 0.0.0.0 --database /data/hopper.sqlite3`. The Compose port binding limits access to host loopback. Other EVM chains can bootstrap ordinary reads through discovery alone. Add independently operated seeds with finalized-tag support to enable verified reads and indexing.

## Operate and validate

| HTTP route | Use |
| --- | --- |
| `GET /healthz` | Process liveness, including during a complete upstream outage. |
| `GET /readyz` | HTTP 200 or 503 for ordinary routing readiness. Quorum availability depends on the requested height and method. |
| `GET /status` | Sanitized endpoint health and capabilities, worker outcomes, indexed height, cache and quorum counters. |
| `GET /metrics` | Prometheus text exposition including request latency buckets, request outcomes, eligible endpoints, index lag, reorgs and log page reductions. |

Run the suite from the repository root in a tmux session. The test container runs as a non-root user with a read-only root filesystem, a temporary writable filesystem and external networking disabled. Local simulated operators exercise the real HTTP server, TLS client, router and database.

```sh
docker compose --env-file /dev/null -p rpchopper_test --profile test run --build --rm --no-deps -T tests
```

The default deployment is a single gateway on a trusted host. Put authentication, TLS termination and client quotas at a reverse proxy before granting other machines access. Published public RPC endpoints can see requests routed to them. The architectural decisions, failure modes, storage growth and verification limits are documented in the [architecture notes](docs/architecture.md).
