![aetelier_banner](https://github.com/aetelierxyz/.github/blob/main/aetelier-github-reduced-banner-1400x350-light.png)

<br>

[![Build][badge-build]][url-build]
[![Rust][badge-rust]][url-rust]
[![Apache-2.0 licensed][badge-license]][url-license]

[badge-build]: https://github.com/aetelierxyz/aetelier-sdk/actions/workflows/ci.yml/badge.svg
[url-build]: https://github.com/aetelierxyz/aetelier-sdk/actions/workflows/ci.yml
[badge-rust]: https://img.shields.io/badge/rust-1.99%2B-orange.svg?maxAge=3600
[url-rust]: https://github.com/aetelierxyz/aetelier-sdk
[badge-license]: https://img.shields.io/badge/license-Apache--2.0-00baf5.svg
[url-license]: LICENSE

<br>

# aetelier-sdk

A Rust engine for high-frequency market-microstructure data: live connectivity to 13 crypto exchanges and to Solana on-chain transactions, verified order-book reconstruction, trade loss accounting, grid synchronization, and columnar Parquet I/O — built for quant researchers who need to trust every row.

Every exchange decoder is certified by a conformance suite that replays real captured wire frames through the production decode path on every CI run: seeding, delta application, sequence-gap detection, checksum validation, trade continuity, and physical book invariants (never crossed, strictly positive, ordered). Exact decimal arithmetic in memory; analytics-friendly Float64 Parquet on disk.

Machine-readable entry point: [AGENTS.md](AGENTS.md).

## 60-second quickstart

Live top-of-book from Binance, no API keys, no configuration:

```
cargo run -p aetelier-connect --example framework_live binance 8 BTCUSDT
```

```
live: binance BTCUSDT for 8s — model SeqDelta { predicate: RangeInclusive, source: RestSnapshot }
BTC/USDT #2     bid 66327.05000000 x1.43759000 | ask 66327.06000000 x2.34211000 | spread 0.01000000 | ts 1784669353249446 | depth 5000/5000
BTC/USDT #14    bid 66327.05000000 x0.90601000 | ask 66327.06000000 x2.34273000 | spread 0.01000000 | ts 1784669354314000 | depth 5010/4997
```

As a library, the curated facade exposes the whole engine through one crate:

```rust
use aetelier_sdk::{Trade, TradeSide, TradingPair};

let trade = Trade::builder()
    .source_trade_ts_us(1_700_000_000_000_000)
    .pair(TradingPair::new("BTC", "USDT"))
    .side(TradeSide::Buy)
    .amount(0.5)
    .price(42_000.0)
    .exchange("binance".into())
    .id("t-1".into())
    .build()
    .expect("all fields set");

assert_eq!(trade.pair.to_canonical(), "BTC/USDT");
```

More examples — config-driven collection to Parquet, read-back statistics, multi-venue sync, raw wire capture — in [aetelier-connect/examples](aetelier-connect/examples/README.md).

## Install

Depend on the workspace via git, pinned to the release tag:

```toml
[dependencies]
aetelier-sdk = { git = "https://github.com/aetelierxyz/aetelier-sdk", tag = "v0.1.3", features = ["parquet"] }
```

The six crates carry the layout and publish order for a registry release; [CONTRIBUTING.md](CONTRIBUTING.md) documents both.

## Workspace

| Crate | Role |
|---|---|
| `aetelier-types` | Canonical no-IO schema crate: trades, order books, liquidations, funding, configs. `forbid(unsafe_code)`. |
| `aetelier-connect` | Exchange connectivity: WSS transports, the Yellowstone gRPC transport (feature `grpc`), per-venue adapters, reconstruction runtime, synchronizers, workers. |
| `aetelier-io` | Columnar persistence: Parquet/JSON/CSV writers and readers, dataset tooling, batch rehydration. |
| `aetelier-telemetry` | Metrics and log surfaces for collectors. |
| `aetelier-entrepot` | Object-store transport for aetelier collectors: signed S3 access, listing, retrieval, and archive codecs. |
| `aetelier-sdk` | The curated facade: one dependency, named re-exports of the recommended path. |

## Venues

Fourteen venues: thirteen exchanges over WebSocket and, with the `grpc` feature, one chain over gRPC.

### Exchanges

Thirteen venues run the same certified framework path — twelve spot plus hyperliquid perpetuals. Certification means the venue's real captured frames replay through the production decoder in CI across the full conformance matrix: decode surface, seeding taxonomy, symbol canonicalization, book delta application, gap detection, checksum validation where the venue supplies one, trade continuity where the venue's ids permit exact accounting, and physical book/trade invariants.

| Venue | Market | Protocol | Book model |
|---|---|---|---|
| binance | Spot | `binance-spot-v3` | SeqDelta |
| bitget | Spot | `bitget-v2` | SeqDelta |
| bitso | Spot | `bitso-v3` | L3 |
| bybit | Spot | `bybit-v5` | SeqDelta |
| coinbase | Spot | `coinbase-adv-v3` | SeqDelta |
| gateio | Spot | `gateio-v4` | FullRefresh |
| htx | Spot | `htx-v2` | SeqDelta |
| hyperliquid | Perpetual | `hyperliquid-v1` | FullRefresh |
| kraken | Spot | `kraken-v2` | ChecksumDelta |
| kucoin | Spot | `kucoin-v1` | SeqDelta |
| okx | Spot | `okx-v5` | SeqDelta |
| poloniex | Spot | `poloniex-v2` | SeqDelta |
| upbit | Spot | `upbit-v1` | FullRefresh |

**Last integration checkpoint: 2026-08-05** — the capture date of the newest venue's conformance fixture (hyperliquid, cycle #5). `Protocol` is the venue's pinned wire revision: a bump the venue ships that this repo has not adopted fails at boot rather than decoding wrong. `Book model` is the reconstruction the adapter declares — full-refresh snapshots, sequence-validated deltas, checksum-validated deltas, or per-order L3.

A worker names its instrument by `base` and `quote`, by `symbol` in the venue's spelling, or by both, where `symbol` is what the venue is asked for and `base` and `quote` are the pair every row carries:

```toml
[[workers]]
exchange = "okx"
base = "USDT"
quote = "BRL"
```

With `symbol` alone the pair is read from its separator. A venue that joins both codes (`BNBUSD`) has none, so the split is a guess, logged as a warning; set `base` and `quote` there. `framework::instruments::list_instruments` returns every market a venue lists with its wire symbol, pair, status and whether it trades.

### On-chain

| Venue | Market | Protocol | Datatype | Book model |
|---|---|---|---|---|
| solana | Onchain | `yellowstone-grpc-proto@14.0.1` | transactions | Stream |

`solana` reads the transactions that involve each watched address, one base58 address per worker, from a Yellowstone gRPC (Geyser) endpoint and writes them as `transactions.v2` Parquet, with the balance of every token account before and after the transaction in `token_balances`. It is compiled in only with the `grpc` Cargo feature, off by default; the release `md_worker`, `validate` and `rehydrate` binaries and the image from `aetelier-sdk/serve/md_worker.Dockerfile` include it.

Its manifest sets `market_type = "onchain"`, `transport = "grpc"` with a `[collect.grpc]` section (`endpoint`; `x_token_env` names the variable holding the provider's token when it needs one), `[collect.datatypes.transactions]`, and `sync_mode = "on_slot"`, which advances the grid on chain time. Every subscribe starts at the chain tip, so an outage is recorded as one exact slot gap in the gap ledger and is not backfilled.

`Protocol` is the pinned `yellowstone-grpc-proto` release; a rejected gRPC status names it alongside the server's version. `Stream` keeps no book. With `grpc`, the conformance matrix certifies `solana` on Yellowstone captures placed under `aetelier-connect/datasets/solana/` (finalized and confirmed windows, a quiet address, a forced reconnect, an unfiltered window); the captures are not distributed with the repository, and without them the stream kinds report not applicable: transaction decoding, slot assembly and reorder, duplicate suppression, the exact slot gap, the slot-driven grid, address match roles, failed-transaction inclusion and the `transactions.v2` record checks.

## Private endpoints

The `private` feature of `aetelier-connect` (`aetelier-sdk/private`, off by default) is a signed client library for a venue's private WebSocket API, first for Binance Spot: Ed25519 session logon or HMAC-SHA-256 per request, requests correlated by id, account-event subscription, typed orders, cancels, cancel-replace with both halves, amend, order and account queries, execution reports and an account state that trusts a balance only after a snapshot taken while subscribed. A symbol's filters are checked before a send, prices and quantities are exact decimals, an unanswered request is reported as an unknown outcome to be resolved by query, and a dropped socket is reconnected with the logon and subscription restored. The session state is observable as a `watch` channel and marks the account state stale when the subscription is lost, a 418 ban holds the reconnect until `retryAfter`, a lost account-event subscription is restored, a planned cut (shutdown notice or the 24 h lifetime) is drained first while new requests wait for the next connection, and `close_all` confirms a sweep through `openOrders.status`. A rejected logon is typed (`LogonReason`): a clock skew is re-sampled once, a bad signature or a rejected key ends the logon for that key material with one venue attempt. The account state measures its own consistency against a fresh snapshot and counts a drift as an incident that forces `Stale` instead of correcting it. Own orders can be persisted where you point `OwnOrderStore` (`own_orders.v1`) and recovered after a restart from the venue's open orders and order status. An order answer is typed in the shape the venue sent: `OrderAnswer::Ack` for an `ACK`, which carries no status, and `OrderAnswer::Report` otherwise; an own order answered with an `ACK` keeps its ids and settles on its execution report. `place_order` and `cancel_replace` refuse an order without a client order id before any send, and an order answer that lacks a price or a quantity is a failure that names the order, never a zero. The client also types the rest of a trading program's calls: order lists (`NewOrderList`: OCO, OTO and OTOCO, with their cancel, status, open and history queries and a typed `listStatus` event), orders through smart order routing, trailing stops and strategy labels, order history, a symbol's commission rates, the unfilled order count (fed into the request budget), the last price and the best bid and ask, and a symbol's trading rules (`SymbolInfo`: assets, precisions, status, allowed order kinds, filters with the order-count and trailing-delta rules). Account events can also be subscribed without a logon, through a signed subscription (`subscribe_events_signed`) that an HMAC key can use; `is_logged_on` tells whether the current connection is logged on. A request that would wait at the penalty gate or at the request budget longer than one request timeout is refused at once with the time left (`ApiFailure::Limited`), and an answer to a placing call that cannot be read is typed as accepted and carries the client id (`OrderFailure::AcceptedUnread`). `close_all` reports the cancel, the canceled orders and the confirming read, so nothing it did is lost when one step fails. Client order ids, rounding onto the step and collections of own orders are the caller's: the client refuses an order without a client id and mints none.

Binance USDⓈ-M futures have a client of their own, `framework::private::binance_usdm::FuturesClient`, over the futures WebSocket API and a signed REST client: limit, post-only and market orders with reduce-only, modify, cancel, order status, open orders, `close_all_orders` (a sweep of one symbol's orders and conditional orders that attempts both cancels, reads both back and reports each step; it closes no position), conditional orders (stop, take-profit and trailing, by quantity or close-position, on the mark or the contract price), the countdown cancel, account, balances and positions, own Trades, commission rates, leverage brackets, account and symbol configuration, the mark price and the contract's rules. It reads account-wide settings and never writes them; Hedge Mode parameters are passed through, unchecked and unmeasured. `subscribe_events` opens the account events on a connection of their own and returns typed events (`FuturesEvent`) with an `EventStream` handle: the SDK obtains the listen key, keeps it alive, replaces it when it expires and opens the socket again after a drop, while the handle's state (`Starting`, `Live`, `Stale`, `Stopped`) says whether events are covered; nothing is replayed after a gap. `FuturesAccountState` holds balances and positions from a snapshot and those events, and is trusted only while the stream is `Live`. `FuturesOwnOrder` follows one order from its answers and its order events. It keeps its session to itself and offers the session state, its changes, the logged-on flag, one request budget for both transports and a raw call on each transport (`ws_call`, `rest().send`).

Keys enter only through environment variables named in the configuration and are never printed. The library holds no keys and keeps no orders of its own; execution runs in your own process, and the hosted product at [aetelier.xyz](https://aetelier.xyz) places no orders and keeps no execution keys. One live check against the Spot Testnet, with your own Testnet key:

```text
BINANCE_TESTNET_API_KEY=<key> BINANCE_TESTNET_ED25519_KEY=<pem or path> cargo run -p aetelier-connect --example private_smoke --features private -- --symbol BTCUSDT
```

## Data honesty

The engine never fabricates: unknown trade sides are dropped and counted, never coerced; malformed rows are typed errors, never silent defaults; trade loss is counted exactly where venue sequences allow and labeled as an estimate where they do not; every recovered print carries its provenance (`origin: ws | rest`). Loss, gap, and recovery counters ride every collector as first-class metrics.

## Open core

This repository is the open data layer of the Aetelier platform: everything needed to collect, verify, and persist market data on infrastructure you control, plus the `private` client library for your own execution. The managed orchestration, hosted dashboards, and billing services are a separate hosted product at [aetelier.xyz](https://aetelier.xyz); it hosts no execution keys and places no orders.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the development loop, testing tiers, and the crate publish order. Security reports: [SECURITY.md](SECURITY.md).

## License

Apache-2.0 — see [LICENSE](LICENSE).
