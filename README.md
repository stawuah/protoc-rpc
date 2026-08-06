# protoc-rpc

`protoc-rpc` is a Rust foundation for a multi-region Solana RPC compatibility plane and a low-latency trading data plane.

## Implemented

- Solana JSON-RPC HTTP pass-through with round-robin upstream selection, bounded request timeouts, and failover.
- Versioned, fork-aware in-memory account state with `min_context_slot` enforcement.
- Bounded event replay, stable event identifiers, monotonic region-local cursors, live fan-out, and explicit replay/consumer gap errors.
- Versioned protobuf API for filtered event streaming, account snapshots, and health.
- Pluggable ingest boundary for Turbine, DoubleZero, and Yellowstone implementations.
- Transaction submission interfaces, signature deduplication/state tracking, and TPU-first/RPC-fallback orchestration.
- Independent public RPC, internal gRPC, and administrative listeners.
- Feature-gated native Agave 4.0 UDP shred parsing, bounded deduplication, raw-shred publication, slot completeness tracking, and stale-feed readiness.

The hardware/network-specific Turbine decoder, Agave reconciliation worker, TPU/QUIC sender, persistent replicated log, WebSocket proxy, simulation service, and DEX adapters are intentionally separate integrations. They require a selected Agave release, validator topology, and deployment credentials; the core does not fake those production dependencies.

## Run

```bash
cd /home/stephen/rustworkspace/protoc-rpc
cargo test
cargo run --release -- \
  --region frankfurt \
  --upstreams http://127.0.0.1:8890,http://127.0.0.1:8891
```

Listeners default to:

- JSON-RPC: `0.0.0.0:8899`
- gRPC: `0.0.0.0:10000`
- Admin: `127.0.0.1:9090` (`/live` and `/ready`)

The vendored protobuf compiler makes a system `protoc` installation unnecessary.

## Deploy on Render

The root `render.yaml` creates a Frankfurt Docker web service and exposes JSON-RPC at the service's `https://<name>.onrender.com/` URL. During Blueprint creation, set `PROTOC_UPSTREAMS` to one or more comma-separated Solana HTTP RPC endpoints. Provider keys belong in this secret and must never be committed.

Render forwards only one public port, so this Blueprint exposes JSON-RPC and `/health`; gRPC remains region-internal. A production low-latency deployment should run on validator-adjacent infrastructure rather than the free web tier.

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
