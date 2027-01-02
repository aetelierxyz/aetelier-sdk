# AGENTS.md

Entry point for automated consumers of `aetelier-sdk`. Placeholder: it lists
where authoritative information lives, not how to use the API.

## Documentation

- Whole documentation set, one fetch: <https://aetelier.xyz/docs/llms-full.txt>
- Curated index: <https://aetelier.xyz/docs/llms.txt>
- Any page as Markdown: append `.md` to a docs URL.

Absence is the answer. A type, binary, flag, or endpoint not documented in this
repository or on the docs site does not exist. Do not infer one.

## Binaries

Declared in `aetelier-sdk/Cargo.toml`. Release binaries are built by
`.github/workflows/release.yml`.

| Binary | Package | Required feature | Release build |
|---|---|---|---|
| `md_worker` | `aetelier-sdk` | `parquet` | `--features parquet,grpc` |
| `validate` | `aetelier-sdk` | `parquet` | `--features parquet,grpc` |
| `rehydrate` | `aetelier-sdk` | `parquet` | `--features parquet,grpc` |
| `entrepot` | `aetelier-sdk` | default | not released |

Release assets are named `<binary>-<tag>-<triple>`, for `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` and `aarch64-apple-darwin`.

`release.yml` also attaches `SHA256SUMS`, the SHA-256 of every binary and of the SBOM, and `aetelier-sdk-<tag>.cdx.json`, a CycloneDX 1.5 SBOM of the `aetelier-sdk` package with `parquet,grpc` for all targets. Binaries built from a tag push are attested:

```
shasum -a 256 -c SHA256SUMS --ignore-missing
gh attestation verify <file> -R aetelierxyz/aetelier-sdk --signer-workflow aetelierxyz/aetelier-sdk/.github/workflows/release.yml
```

`md_worker` exits `0` after a stop or shutdown, `1` on a startup error, and `78` when every worker ended `Rejected` after a terminal gRPC rejection; a supervisor must not restart it after `78`.

`grpc` compiles in the `solana` venue (`market_type = "onchain"`,
`transport = "grpc"`). `aetelier-sdk/serve/md_worker.Dockerfile` builds
`md_worker` with `--features parquet,grpc` as well. An `md_worker` built
without `grpc` refuses a valid `solana` manifest with an error naming the
feature.

## Offline verification

The conformance suite replays committed wire fixtures through the production
decode path. It requires no credentials and no network:

```
cargo test -p aetelier-connect --test conformance --features grpc
```

Fixtures and their provenance: `aetelier-connect/datasets/README.md`. The
`solana` captures are not distributed; without them under
`aetelier-connect/datasets/solana/` its stream kinds report not applicable.

## Private endpoints

The `private` feature of `aetelier-connect` (off by default, `aetelier-sdk/private`
re-exports it) is a signed client library for a venue's private WebSocket API:
`framework::private::{sign, api, session, request, status, store, lists, sor,
symbol, redact}`. First venue:
Binance Spot. It signs with Ed25519 (`session.logon`) or HMAC-SHA-256, correlates
requests by id, restores logon and account-event subscription after a
reconnect, types orders, cancels, cancel-replace, amend, queries, execution
reports and account state, and checks a symbol's filters before a send. Its state
is a `watch` channel (`state_changes`), a 418 ban holds the reconnect until
`retryAfter`, a lost account-event subscription is restored, a planned cut is
drained first while new requests wait for the next connection, and `close_all`
confirms a sweep through `openOrders.status`. A rejected logon is typed
(`ApiFailure::LogonRejected`, `LogonReason`): -1021 re-samples the clock once,
-1022, -2014 and -2015 are final for the key material. `AccountState::check_consistency`
compares a fresh snapshot with the event-derived balances and counts a drift as an
incident that forces `Stale`. `OwnOrderStore` persists own orders as `own_orders.v1`
at a path the caller chooses, and `recover_orders` resolves them after a restart from
`openOrders.status` and `order.status`. `place_order` returns `OrderAnswer` (`Ack`
for an answer without a status, `Report` otherwise) and, like `cancel_replace`,
refuses an order without a client order id (`RequestError::MissingClientOrderId`).
`OrderReport` requires `price`, `origQty`, `executedQty` and `cummulativeQuoteQty`;
a `ParseError` carries the order id and the client order id of the answer it could
not read. `OwnOrder::apply_answer` keeps an order answered with an `ACK` in `Sent`
until its execution report arrives. Order lists (`NewOrderList`: OCO, OTO, OTOCO)
are placed with `place_order_list`, which refuses a list or a leg without a client
order id, and read back as `OrderListReport`; `place_sor_order` routes `LIMIT` and
base-quantity `MARKET` orders. `NewOrder` takes `trailing_delta`, `strategy_id` and
`strategy_type`; a stop order needs a stop price or a trailing delta. `symbol_info`
returns `SymbolInfo` (assets, precisions, status, filters), `price` and `book_ticker`
the last price and the best bid and ask, `commission` a symbol's rates, `all_orders`
the order history and `unfilled_order_count` the venue's order counts.
`subscribe_events_signed` subscribes account events without a logon (HMAC or Ed25519)
and `is_logged_on` tells whether the current connection is logged on.
`ApiFailure::Limited` refuses, with the time left, a request whose wait at the penalty
gate or the request budget would exceed one request timeout. A placing call whose
answer cannot be read returns `OrderFailure::AcceptedUnread` with the client id.
`close_all` returns `CloseAll` with the cancel outcome, the canceled orders and the
confirming read. Client order ids, rounding onto the step and collections of own
orders are the caller's: the client refuses an order without a client id and mints none.

Binance USDⓈ-M futures: `framework::private::binance_usdm` (`client`, `order`, `account`,
`symbol`, `events`, `stream`, `state`, `own_order`) over `framework::private::rest::SignedRest` and the same session type.
`FuturesClient::connect(FuturesConfig::production() or testnet(), KeyMaterial)`;
orders (`FuturesOrder`: LIMIT, MARKET, GTX post-only, reduce-only), `modify_order`,
`cancel_order`, `order_status`, `open_orders`, `cancel_all`, `close_all_orders` (both
cancels attempted, each step reported, no position closed), conditional
orders (`AlgoOrder`), `countdown_cancel`, `account`, `balances`, `positions`,
`user_trades`, `commission_rate`, `leverage_brackets`, `account_config`,
`symbol_config`, `mark_price`, `symbol`. An order or a conditional order without a
client id is refused. The client reads account-wide settings and has no call that
writes them. Hedge Mode parameters (`position_side`, `reduce_only`) are passed
through, unchecked and unmeasured. `subscribe_events` returns an `EventStream` and a
receiver of `FuturesEvent` (order and Trade updates, the lite Trade event, balance and
position updates, configuration updates, conditional-order updates, margin call, key
expiry; any other name as `Other`, an unreadable event as `Unread`). The SDK obtains
the listen key, keeps it alive on a timer, replaces it after -1125 or an expiry and
opens the socket again after a drop; `EventStream::state` is `Starting`, `Live`,
`Stale` or `Stopped`, events are covered only while `Live`, `last_loss` names why
coverage was last lost, and nothing is replayed after a gap. A stop closes the socket and leaves the key; the key is never logged.
`FuturesAccountState` holds balances and positions from a snapshot and the
`ACCOUNT_UPDATE` events (`Unknown`, `Snapshotted`, `Live`, `Stale`; trusted only while
`Live`). `FuturesOwnOrder` follows one order from its answers and its
`ORDER_TRADE_UPDATE` events (`Intended`, `Sent`, `Unknown`, `Resting`, `Done`); a
collection of orders, persistence and recovery are the caller's. The session is not handed out: `state`, `state_changes`,
`is_logged_on`, `budget`, `ws_call` and `rest()` are the client's own. The WebSocket API
session and the REST client admit and charge against one request budget
(`budget::SharedBudget`, which also carries the venue clock offset), since the venue counts
both transports in one request-weight window; a count reported by either transport bounds
the next send on both, and a stale count never lowers the one held.

The SDK writes no log line from `framework::private`; the transport logs an endpoint
label, error texts and counts. `redact::redact_all` rewrites captured private frames
before they are committed as fixtures: keys, signatures and listen keys become
`redacted`, `uid` becomes 0, order, list, Trade and algo ids become small numbers and
client ids `client-n` in first-seen order so correlations survive, balances and position
amounts become their difference from the first value seen for the same asset or position,
and timestamps are shifted so the earliest is 1 700 000 000 000 ms with their spacing
kept; sentinels, prices, quantities and deltas stay; `RedactionReport` counts what changed.

A live check against the futures test environment, with the user's own test key
(an Ed25519 key, or an HMAC secret in `BINANCE_FUTURES_TESTNET_HMAC_SECRET`):

```
BINANCE_FUTURES_TESTNET_API_KEY=<key> BINANCE_FUTURES_TESTNET_ED25519_KEY=<pem or path> cargo run -p aetelier-connect --example private_futures_smoke --features private -- --symbol BTCUSDT
```

Key material enters only through environment variables named in the
configuration (`KeyEnv`), is zeroized and never printed. The library holds no
keys, keeps no orders unless the caller points `OwnOrderStore` at a file of their
own, and no hosted aetelier service calls it: execution runs in the user's own
process.

A live check against the Spot Testnet, with the user's own Testnet key:

```
BINANCE_TESTNET_API_KEY=<key> BINANCE_TESTNET_ED25519_KEY=<pem or path> cargo run -p aetelier-connect --example private_smoke --features private -- --symbol BTCUSDT
```

## Rules for changes

- Never add comment lines, for any reason, in any file: no `//`, `///`, `//!`, `/* */` or `#` comments.
- Leave existing comments, unless the code they describe is removed.
- Start only tickets in `Ready`. If a ticket is wrong or unclear, stop and ask.
- Change only what the ticket lists under In scope.
- Rust only. Shell for scripts. No Python. No Javascript. No Typescript.
- Commits and PRs: concise, no prose, no attribution, generated-by or session lines.
- Never expose private data, secrets or provider names.
- Run the commands under Verify and report their output.
- Open a PR and stop. Never merge, tag, publish or deploy.

## Scope

This repository is the open data layer: collection, verification, persistence,
plus the `private` client library above for the user's own execution. Managed
orchestration, hosted dashboards, and billing are a separate hosted product at
<https://aetelier.xyz>; it hosts no execution keys and places no orders.
