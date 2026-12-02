# aetelier-connect

Exchange connectivity and reconstruction: WebSocket transports, a Yellowstone gRPC transport (feature `grpc`), per-venue protocol adapters, the order-book and trade-book reconstruction runtime, grid synchronizers, and the collection workers. This crate is where wire frames become verified market data.

## Venues

Thirteen venues run the same framework path: twelve spot venues — binance, bitget, bitso, bybit, coinbase, gateio, htx, kraken, kucoin, okx, poloniex, upbit — plus hyperliquid perpetuals (bare-coin symbols, USDC-margined, full-refresh snapshot book). Each is certified by the conformance suite in `tests/conformance/`, which replays real captured frames (committed under `datasets/`) through the production decode path on every CI run: decode surface, seeding taxonomy, symbol canonicalization, book delta application, book runtime replay, datatype isolation, gap detection, checksum validation, trade continuity, and physical book and trade invariants.

The `grpc` feature registers a fourteenth venue, `solana`: market type `onchain`, datatype `transactions`, environments `production` and `testnet`, one base58 address per worker, read from a Yellowstone gRPC endpoint (`yellowstone-grpc-proto@14.0.1`) through `framework::grpc`. With `grpc`, the conformance suite certifies it on Yellowstone captures placed under `datasets/solana/`, replayed through `replay_stream`; the captures are not distributed with the repository, and without them the stream kinds report not applicable: transaction decoding, slot assembly and reorder, duplicate suppression, the exact slot gap, the slot-driven grid, address match roles, failed-transaction inclusion and the `transactions.v1` record checks.

```rust
use aetelier_connect::framework::registry::registry;

assert!(registry().get("binance").is_some());
assert!(registry().get("upbit").is_some());
assert_eq!(registry().get("solana").is_some(), cfg!(feature = "grpc"));
```

## Architecture

- `framework/` — the venue-generic engine: `transport` (WSS pump with staleness and RTT), `grpc` (feature `grpc`: Yellowstone subscribe requests, gRPC status classification, `SubscribeUpdate` decoding, `GrpcSession`, and `GrpcConnections`, which share one subscription per endpoint, commitment, token variable and shard), `adapters/` (13 exchange protocol implementations, plus `solana` with feature `grpc`), `model` (reconstruction models and book state machines), `runtime` (seed/reseed/escalation), `feed` (per-subscription FSM), `budget` (SourceMetrics counters), `reconcile` (REST trade recovery), `atlas` (invariant-ID registry backing the conformance coverage check), `slotbook` (per-bank transaction assembly with height-ordered release and slot-gap accounting), `onchain` (decoded transaction input, address roles and `transactions.v1` row building).
- `synchronizers/` — grid alignment: `MarketSynchronizer` (clock modes, timestamp-membership attribution, emission hold-back), `ObSynchronizer`, `EventSynchronizer`.
- `workers/` — `MarketWorker` (the recommended entry point: TOML manifest in, synchronized Parquet out), `DataWorker`, the sink layer (buffered Parquet, channels, terminal), and the gap ledger.
- `clients/` — reconnect policy (jittered backoff, circuit breaker, health monitoring) and the legacy per-venue clients, deprecated in favor of the framework path.
- `sources/` — the per-venue wire-type layer for the thirteen exchanges: decoders, event enums, and response structs, one folder per venue, imported by the framework adapters. The six original venues additionally carry a `client/` module — the deprecated pre-framework ingestion path, retained while the extended datatypes (funding, open interest, liquidations) complete their migration to the framework engine.

## Features

All off by default.

- `grpc` — the `solana` venue on `yellowstone-grpc-client` 17 and `yellowstone-grpc-proto` 14.0.1: `framework::grpc`, `framework::adapters::solana`, its registry entry, `MarketWorker::with_grpc_connections`, the `capture_grpc` example and the `geyser` tests against an in-memory mock Geyser server. Without it a valid `solana` worker is refused at admission with an error naming the feature.
- `parquet` — the Parquet examples `run_market_worker`, `read_market_worker` and `multi_sync_workers`; it gates no library code.
- `private` — the signed private WebSocket API client: `framework::private` (`sign`, `api`, `session`, `request`, `status`, `store`, `lists`, `sor`, `symbol`, `rest`, `redact`, `binance_usdm`), its optional dependencies `ed25519-dalek`, `hmac`, `sha2`, `zeroize` and `base64`, and the `private_smoke` example. Keys come only from environment variables named by the caller and are never persisted; own orders persist only where the caller points `OwnOrderStore`. First venue: Binance Spot. The session publishes its state as a `watch` channel, holds a reconnect until a 418 ban's `retryAfter`, restores a lost account-event subscription, drains before a planned cut while new requests wait for the next connection, types a rejected logon and makes a rejected key final, and `close_all` confirms a sweep through `openOrders.status`; the account state measures its consistency against a fresh snapshot and counts incidents, and `recover_orders` resolves stored orders after a restart. An order answer is `OrderAnswer::Ack` or `OrderAnswer::Report`; `place_order` and `cancel_replace` refuse an order without a client order id, `OrderReport` requires its price and quantity fields, and a `ParseError` names the order it could not read. `lists` types OCO, OTO and OTOCO order lists and their queries, `sor` types smart-order-routing orders, `symbol` types a symbol's rules, tickers and commission rates; `NewOrder` takes a trailing delta and strategy labels, and `subscribe_events_signed` subscribes account events without a logon. A wait at the penalty gate or the request budget beyond one request timeout is refused with the time left (`ApiFailure::Limited`), and an unread answer to a placing call is `OrderFailure::AcceptedUnread` with the client id. `rest` is a signed REST client (key header, signed query, weight headers into a budget, unknown outcomes typed) and `binance_usdm` is the Binance USDⓈ-M futures client built on the session and on `rest`: orders, modify, cancel, conditional orders, a sweep of a symbol's orders that reports each step, the countdown cancel, account, positions, own Trades, fee rates, brackets and contract rules, with no account-event stream and no call that writes an account-wide setting; the example `private_futures_smoke` exercises it on the futures test environment.
- `telemetry` — OpenTelemetry meters on the ingestion core (`IngestionCore::with_meters`).

## Running

Live quickstart, no credentials:

```text
cargo run -p aetelier-connect --example framework_live binance 8 BTCUSDT
```

The full example catalog — collection to Parquet, read-back statistics, multi-venue sync, wire capture — is in examples/README.md.

## Tests

Workspace tests plus the conformance suite (`tests/conformance.rs`) run in CI on every push; the conformance matrix hard-fails if any certified venue loses a passing kind.
