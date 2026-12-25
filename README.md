# protoc-rpc

**A Rust foundation for a Solana RPC gateway and a low-latency data plane.**

`protoc-rpc` puts one service in front of your Solana RPC providers. It fails over
between them, and gives trading and indexing clients a typed gRPC stream with
explicit replay and gap handling.

> **Status: foundation, not production-ready.** The core is implemented. Several
> integrations, listed under [What is not built yet](#what-is-not-built-yet), are not.

[Quick start](#quick-start) · [What works](#what-works) · [Configuration](#configuration) · [gRPC API](#grpc-api) · [Shred ingress](#native-shred-ingress) · [Next steps](#next-integrations)

## Quick start

You need a Rust toolchain that supports the 2024 edition. A system `protoc` is not
required, because the build uses a vendored compiler.

```bash
git clone https://github.com/stawuah/protoc-rpc.git
cd protoc-rpc
cargo run --release -- --upstreams https://api.devnet.solana.com
```

In another terminal:

```bash
curl -s http://127.0.0.1:8899 \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getSlot"}'
```

Pass several upstreams separated by commas to get round-robin selection and failover.

| Listener | Default address | Purpose |
| --- | --- | --- |
| JSON-RPC | `0.0.0.0:8899` | Solana RPC pass-through and `/health` |
| gRPC | `0.0.0.0:10000` | Event stream, account snapshots, health |
| Admin | `127.0.0.1:9090` | `/live` and `/ready` |

There is no built-in authentication or TLS. The first two listeners bind to every
network interface, so put them behind a firewall or proxy.

## What works

- Solana JSON-RPC HTTP pass-through with round-robin upstream selection, bounded request timeouts, and failover.
- Versioned, fork-aware in-memory account state with `min_context_slot` enforcement.
- Bounded event replay, stable event identifiers, monotonic region-local cursors, live fan-out, and explicit replay/consumer gap errors.
- Versioned protobuf API for filtered event streaming, account snapshots, and health.
- Pluggable ingest boundary for Turbine, DoubleZero, and Yellowstone implementations.
- Transaction submission interfaces, signature deduplication/state tracking, and TPU-first/RPC-fallback orchestration.
- Independent public RPC, internal gRPC, and administrative listeners.
- Feature-gated native Agave 4.0 UDP shred parsing, bounded deduplication, raw-shred publication, slot completeness tracking, and stale-feed readiness.

### What is not built yet

The Turbine decoder, Agave reconciliation worker, TPU/QUIC sender, persistent
replicated log, WebSocket proxy, simulation service and DEX adapters. They depend on
a chosen Agave release, validator topology and deployment credentials, and the core
does not fake them.

## Configuration

Every flag has an environment variable. See [`config/example.env`](config/example.env).

| Flag | Variable | Default |
| --- | --- | --- |
| `--upstreams` (required) | `PROTOC_UPSTREAMS` | none |
| `--region` | `PROTOC_REGION` | `local` |
| `--http-addr` | `PROTOC_HTTP_ADDR` | `0.0.0.0:8899` |
| `--grpc-addr` | `PROTOC_GRPC_ADDR` | `0.0.0.0:10000` |
| `--admin-addr` | `PROTOC_ADMIN_ADDR` | `127.0.0.1:9090` |
| `--replay-capacity` | `PROTOC_REPLAY_CAPACITY` | `100000` |
| `--request-timeout-ms` | `PROTOC_REQUEST_TIMEOUT_MS` | `1500` |
| `--shred-listen-addr` | `PROTOC_SHRED_LISTEN_ADDR` | off |
| `--shred-source` | `PROTOC_SHRED_SOURCE` | `turbine` |
| `--shred-stale-ms` | `PROTOC_SHRED_STALE_MS` | `2000` |
| `--shred-max-tracked-slots` | `PROTOC_SHRED_MAX_TRACKED_SLOTS` | `64` |

Upstream URLs often contain provider keys. Keep them in secrets, never in git.

## gRPC API

The contract is in [`proto/platform.proto`](proto/platform.proto):

| Method | Returns |
| --- | --- |
| `Subscribe` | A filtered stream of chain events |
| `GetAccount` | An account snapshot |
| `Health` | Service health |

Slow consumers receive `DATA_LOSS`, and expired cursors receive `OUT_OF_RANGE`, so a
client always knows when it has missed something.

## Native shred ingress

Build the validator-adjacent binary with the pinned Agave decoder:

```bash
cargo build --release --features shred-ingest
./target/release/protoc-rpc \
  --region frankfurt \
  --upstreams http://127.0.0.1:8890,http://127.0.0.1:8891 \
  --shred-listen-addr 0.0.0.0:20000 \
  --shred-source turbine
```

Configure the validator, DoubleZero edge, or another authorized shred relay to send UDP packets to port `20000`. The receiver parses native Agave shreds, removes duplicates with bounded memory, publishes every valid data/coding shred immediately, tracks complete data-shred ranges, and marks readiness `Lagging` when packets stop.

Raw events use `shred.data`, `shred.code`, and `slot.shreds_complete` kinds. This first native stage deliberately does not claim transaction decoding or erasure recovery; those are the next reducers on top of the verified packet path.

## Deploy on Render

The root `render.yaml` creates a Frankfurt Docker web service and exposes JSON-RPC at the service's `https://<name>.onrender.com/` URL. During Blueprint creation, set `PROTOC_UPSTREAMS` to one or more comma-separated Solana HTTP RPC endpoints. Provider keys belong in this secret and must never be committed.

Render forwards only one public port, so this Blueprint exposes JSON-RPC and `/health`; gRPC remains region-internal. A production low-latency deployment should run on validator-adjacent infrastructure rather than the free web tier.

## Production topology

Run one complete stack per region. Point each gateway at region-local read RPCs and reserve separate Agave nodes for simulation and history. Clients should connect directly to the nearest gRPC endpoint; global routing is appropriate only for stateless JSON-RPC gateways. No operation on the trading critical path should wait for another region.

Ingress adapters append decoded observations to `EventLog`; reducers update `AccountStore`; reconciliation advances commitment or rolls back dead forks. A production log adapter must persist events before acknowledging durable cursors. Slow consumers receive an explicit gRPC `DATA_LOSS`, and expired cursors receive `OUT_OF_RANGE`.

## Next integrations

1. Pin the target Agave version and implement native shred deshredding/erasure recovery behind `IngestSource`.
2. Add a disk/replicated implementation of the event-log interface plus checkpoint restore.
3. Add the Agave reconciliation worker and optimized JSON-RPC account/blockhash/fee handlers.
4. Implement TPU/QUIC leader routing and the RPC `sendTransaction` fallback behind `TransactionSender`.
5. Add isolated simulation-node routing with quote-slot and blockhash-expiry guards.
6. Implement PumpSwap, Raydium, and Orca normalized pool adapters.
7. Add WebSocket compatibility, authentication, quotas, TLS, Prometheus metrics, and multi-region deployment manifests.

## Performance validation

Timestamp at UDP receive, sufficient-shred reconstruction, decode completion, log append, and subscriber receipt. Compare identical program/account filters with a colocated Yellowstone stream. Report p50/p95/p99 and packet/replay gaps; do not claim a latency improvement from mean latency alone.

## Development

```bash
cargo test --locked
```

## License

[MIT](LICENSE)
