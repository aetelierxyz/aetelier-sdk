# Changelog

Every promotion into `main` adds one line under `Unreleased` → `Promotions`:
date, source branch, effect. Released version entries are frozen; a released
entry is edited only to correct a factual error, never to restate its scope.

## Unreleased

### Promotions

- 2026-11-29 · `ci/release-aarch64-targets` (#36) — the `release` workflow also builds `aarch64-unknown-linux-gnu` on `ubuntu-24.04-arm` and `aarch64-apple-darwin` on `macos-15`; each target attaches on its own, and assets already on the Release are kept.
- 2026-11-30 · `feature/private-session-hardening` (#37) — the private session waits for the venue penalty gate before a reconnect, publishes its state as a `watch` channel that marks the account state stale, and `close_all` confirms a sweep through `openOrders.status`.
- 2026-12-01 · `feature/private-session-hardening-2` (#38) — the private session restores a lost account-event subscription, drains before a planned cut while new requests wait for the next connection, models `PERCENT_PRICE_BY_SIDE`, and the smoke example measures both cancel-replace shapes on the Testnet.
- 2026-12-01 · `feature/private-session-hardening-3` (#39) — typed `session.logon` rejections (a clock skew re-sampled once, a rejected key final for the material), account consistency measured against a fresh snapshot with counted incidents, `own_orders.v1` persistence with recovery from the venue after a restart.
- 2026-12-01 · `chore/hygiene-hardening` (#40) — production code under a crate-root lint block with no `unwrap()`, rustls in place of OpenSSL for `reqwest`, a pre-epoch venue time read as absent and counted, non-finite builder values refused, release binaries attested with `SHA256SUMS` and an SBOM, CI actions pinned with a `hygiene` job and a nightly `live` run, benches and property tests added.
- 2026-12-01 · `feature/private-order-answers` (#41) — an order answer is typed in the shape the venue sent (`ACK` or a report), an order report requires its price and quantity fields and a parse failure names the order, an order without a client order id is refused before any send; both answer shapes measured on the Spot Testnet.
- 2026-12-01 · `feature/private-spot-coverage` (#43) — the private client types order lists (OCO, OTO, OTOCO), smart-order-routing orders, trailing stops and strategy labels, a symbol's rules, tickers, commission rates, order history and the unfilled order count; it rounds onto the venue's step, mints client order ids, routes answers and execution reports to many own orders, and subscribes account events without a logon.
- 2026-12-02 · `feature/binance-usdm-futures` (#44) — a signed client for Binance USDⓈ-M futures over the futures WebSocket API and a signed REST client: orders, conditional orders, account, balances and positions, a sweep of one symbol that closes no position, and no account-event stream yet; for both private clients a wait at the penalty gate or the request budget is bounded by one request timeout, an unread answer to a placing call is typed as accepted with its client id, a sweep reports every step, an absent number is no longer stored as 0, and a single LIMIT_MAKER order may carry an iceberg; the four helpers of #43 that are not venue calls are removed. OTO, OTOCO and the iceberg measured on the Spot Testnet; the futures client not yet measured on the venue.
- 2026-12-02 · `feature/binance-usdm-account-events` (#45) — the Binance USDⓈ-M futures account events: a stream on a connection of its own whose listen key the SDK obtains, keeps alive and replaces, typed events, an account state object for balances and positions and a one-order state object; the futures client and the stream measured on the futures test environment with an HMAC key, a fill not yet.

### Added

- `FuturesClient` admits and charges its WebSocket API calls and its REST calls against one request budget and one venue clock (`budget::SharedBudget`; `ApiSession::connect_with_budget` and `SignedRest::with_budget` take it): the venue counts both transports in one request-weight window (measured on the futures test environment 2026-12-02), so a count reported by either transport bounds the next send on both, and a clock offset sampled on either transport is the other's. A venue count that is not above the count already held for the same window is a stale answer and changes nothing. `FuturesClient::budget` reports the shared usage.
- `framework::private::redact`: `redact_all` rewrites captured private frames before they are committed as fixtures. Keys, signatures, listen keys and account aliases become `redacted`, `uid` becomes 0, order, list, Trade and algo ids (Spot and futures keys, numbers or digit strings) become small numbers and client ids `client-n` in first-seen order so correlations survive, balances and position amounts become their difference from the first value seen for the same asset or position so sums over deltas still hold, and timestamps are shifted so the earliest is 1 700 000 000 000 ms with their spacing kept; venue sentinels (`-1`, `0`), prices, quantities and deltas are untouched. `RedactionReport` counts what changed. The private module itself writes no log line.
- `framework::private::binance_usdm`: a signed client for Binance USDⓈ-M futures. `FuturesClient` joins the WebSocket API session (`ws-fapi`) and a signed REST client: `place_order`, `modify_order`, `cancel_order` and `order_status`, `account`, `balances` and `positions`, conditional orders (`place_algo_order`, `cancel_algo_order`), tickers and the listen-key calls go over the WebSocket API; `open_orders`, `cancel_all`, `close_all_orders`, `countdown_cancel`, `user_trades`, `commission_rate`, `leverage_brackets`, `account_config`, `symbol_config`, `mark_price`, `test_order`, the clock and the contract rules go over REST. The client keeps its session to itself and offers `state`, `state_changes`, `is_logged_on`, `budget`, `ws_call` and `rest()`. It reads account-wide settings and writes none and passes Hedge Mode parameters through unchecked. Built from the venue's documentation and connector of 2026-12-02. Measured on the futures test environment 2026-12-02 with an HMAC key: the signed REST calls, the WebSocket API calls with a signature per request, a post-only order placed, read, modified and canceled, a conditional order by quantity placed and canceled, the countdown cancel and the sweep; the venue refuses a close-position conditional order without an open position (-4509). Not measured: an Ed25519 key on REST, a filled order, Hedge Mode.
- `FuturesClient::subscribe_events` and `binance_usdm::stream::EventStream`: the futures account events on a connection of their own. A supervisor obtains the listen key, keeps it alive on a timer (`FuturesConfig::keepalive_interval`, default 30 minutes), takes a new key after -1125 or `listenKeyExpired`, and opens the socket again after a drop and before the 24 h limit. `StreamState` (`Starting`, `Live`, `Stale`, `Stopped`) is a `watch` channel, and `EventStream::last_loss` says why coverage was last lost (`StreamLoss`: the key refused, with the venue's code, or not obtained, the socket not opened, closed or silent, the key expired or gone, a planned rotation); a stop closes the socket and leaves the key, which the venue shares with the account's other connections. The listen key appears in no log line and no `Debug` output. `FuturesConfig` carries the stream base as its third argument. Measured on the futures test environment 2026-12-02: the stream goes Live on the private path and delivers `ORDER_TRADE_UPDATE` (NEW, AMENDMENT, CANCELED) and `ALGO_UPDATE` (NEW, CANCELED) for the run's own orders. Not measured: Trade and account update events, a key expiry, a rotation, a stream held longer than one run.
- `binance_usdm::events`: `FuturesEvent` types `ORDER_TRADE_UPDATE`, `TRADE_LITE`, `ACCOUNT_UPDATE`, `ACCOUNT_CONFIG_UPDATE`, `ALGO_UPDATE`, `MARGIN_CALL` and `listenKeyExpired`; any other name arrives as `Other`, and an event that cannot be read arrives as `Unread` with the event name and the field. A relied-on number is required and an absent one stays absent.
- `binance_usdm::state::FuturesAccountState`: balances per asset and positions per symbol and position side, held from a snapshot (the answers of `balances` and `positions`) and the `ACCOUNT_UPDATE` events. A snapshot is a base for events only when taken while the stream is `Live`; an event replaces what it lists and keeps the rest, and one older than the held value changes nothing; `listenKeyExpired`, or a stream that leaves `Live`, makes the state `Stale` until a new snapshot. A balance change is kept as reported and never summed. The update path is not measured on the venue: no order has been filled there.
- `binance_usdm::own_order::FuturesOwnOrder`: one order's state from its intent through `Sent`, `Resting`, `Unknown` and `Done`, fed by the answers of the placing, modifying, canceling and reading calls and by `ORDER_TRADE_UPDATE`. An answer or an event for another client order id is refused; the filled quantity and the average price are taken as the venue reports them and the quantity never decreases; a terminal status absorbs; an answer older than the last applied change moves neither status nor price; `resolve` leaves `Unknown` with the result of the caller's own query. Collections of orders, routing, persistence and recovery stay the caller's. A fill is not measured on the venue yet.
- `ProtocolHooks::endpoint_label`: what the transport writes in its connect log line (default: the endpoint); the event stream labels its connection by its base address.
- `private_futures_smoke` opens the event stream, waits for `Live`, follows its order through `ORDER_TRADE_UPDATE` NEW, AMENDMENT and CANCELED and a conditional order by quantity through `ALGO_UPDATE`, reports a close-position attempt as a note, holds a `FuturesAccountState` from a snapshot through the run, follows its order with a `FuturesOwnOrder`, and takes `--stream-base`.
- `FuturesClient::close_all_orders` and `FuturesCloseAll`: a sweep of one symbol's orders and conditional orders that attempts both cancels even when one fails, reads both back, repeats once while anything remains, and reports each step (`orders`, `algo_orders`, `remaining`, `remaining_algo`); it closes no position.
- Futures orders and answers: `FuturesOrder` (LIMIT and MARKET; GTC, IOC, FOK, GTX, GTD, RPI; reduce-only, position side, price match, good-till date), `ModifyOrder`, `FuturesOrderReport` (price and quantities required, a parse failure names the order), and conditional orders `AlgoOrder` (STOP_MARKET, TAKE_PROFIT_MARKET, STOP, TAKE_PROFIT, TRAILING_STOP_MARKET; a quantity or close-position; mark or contract price) with `AlgoReport`. An order or a conditional order without a client id is refused before any send.
- Futures account and contract types: `FuturesAccount`, `FuturesBalance`, `Position`, `FuturesCommission`, `SymbolBrackets`, `AccountConfig`, `SymbolConfig`, `FuturesTrade`, `MarkPrice`, and `FuturesSymbol` with `FuturesFilters` (PRICE_FILTER, LOT_SIZE, MARKET_LOT_SIZE, MIN_NOTIONAL, PERCENT_PRICE against the mark price, order-count limits); a reduce-only order skips the notional check.
- `framework::private::rest::SignedRest`: a signed REST client for a venue's private endpoints: the key in `X-MBX-APIKEY`, `timestamp` and an HMAC or Ed25519 signature over the query string, the used-weight and order-count headers fed into a request budget, a 429 or 418 arming the venue penalty gate, an HTTP 503 "Unknown error" and a lost connection reported as an unknown outcome, and no URL in any error. The documented REST signing example reproduces.
- `SessionConfig::clock_method` and `SessionConfig::cost`: a session takes its clock from a venue method of the caller's choice and prices requests with a per-venue weight table (`budget::futures_method_cost` beside `method_cost`); `Security::ApiKey` sends the key without a signature; `ApiSession::set_clock_offset_ms` and `declare_rate_limits`; `RequestBudget::observe_counts` for header counts.
- Example `private_futures_smoke`: one signed round trip on the futures test environment with an Ed25519 key or an HMAC secret.
- `ApiFailure::Limited { method, wait_ms }`: a request waits at the venue penalty gate and at the request budget for at most one request timeout; a longer wait is refused at once, unsent, with the time left. It applies to the session and to the REST client (`budget::admit_within`).
- `ApiSession::is_logged_on` (and `FuturesClient::is_logged_on`): whether the current connection is logged on, which `Subscribed` no longer implies.
- `OrderFailure::AcceptedUnread { client_id, error }`: an answer to `place_order`, `place_order_list`, `place_sor_order` or the futures `place_order` and `place_algo_order` that the venue sent with a success status and the client cannot read. It carries the request's client id (the list's own id for a list) and the parse error, which names the order id when the answer has one.
- `private_smoke` runs an OTO and an OTOCO round trip beside the OCO, and places and cancels one LIMIT_MAKER order with an iceberg, checking the `icebergQty` of the answer. Measured on the Spot Testnet 2026-12-02: both lists are placed, reported through `listStatus`, read back and canceled, and an OTOCO reports the contingency type `OTO`.
- `private_smoke` and `private_futures_smoke` accept only known test hosts and stop before anything else on any other endpoint.
- `framework::private::lists`: order lists. `NewOrderList::oco`, `oto` and `otoco` build a list from `NewOrder` legs and refuse, before any send, a leg kind the list does not take, legs that differ in symbol or, where the venue shares them, in side or quantity, and a list or a leg without a client order id. `ApiSession::place_order_list`, `cancel_order_list`, `order_list_status`, `open_order_lists` and `all_order_lists` return `OrderListReport`, whose order reports are `OrderAnswer`s; the request budget charges 2 or 3 orders per list. Measured on the Spot Testnet 2026-12-01: an OCO BUY (a stop-limit above the last price, a limit maker below) answers `EXEC_STARTED` and `EXECUTING` with two order reports, its `listStatus` event follows, and its cancel answers `ALL_DONE`; OTO and OTOCO follow the documented parameters.
- `framework::private::sor`: `ApiSession::place_sor_order` and `test_sor_order` for `LIMIT` and base-quantity `MARKET` orders. `SorReport` reads the answer as an object or a one-element list and keeps allocation fills (`tradeId` -1 with an `allocId`). Built from the documented shape; not measured.
- Trailing stops and strategy labels on `NewOrder`: `trailing_delta`, `strategy_id` and `strategy_type`. A stop order needs a stop price or a trailing delta (`RequestError::MissingTrigger`), a trailing delta belongs to a stop order only, a strategy type below 1,000,000 is refused, and the `TRAILING_DELTA` filter is checked by side. Measured on the Spot Testnet 2026-12-01: a TAKE_PROFIT_LIMIT BUY with a trailing delta of 500 and no stop price is accepted and answered with an `ACK`.
- `framework::private::symbol`: `SymbolInfo` (assets, precisions, status, allowed order kinds, the list, trailing, amend and cancel-replace flags, filters), `PriceTicker`, `BookTicker` and `SymbolCommission`, behind `ApiSession::symbol_info`, `symbols_info`, `price`, `prices`, `book_ticker`, `book_tickers` and `commission`. `SymbolFilters` also reads `MAX_NUM_ORDERS`, `MAX_NUM_ALGO_ORDERS`, `MAX_NUM_ICEBERG_ORDERS`, `MAX_NUM_ORDER_LISTS` and `TRAILING_DELTA`. Measured on the Spot Testnet 2026-12-01 for BTCUSDT: 200 orders and 5 algo orders per symbol, order lists and trailing stops allowed, and commission rates with their special, tax and discount sections.
- `ApiSession::all_orders` with `HistoryQuery`, `unfilled_order_count` (the venue's counts replace the budget's local estimate; the Spot Testnet answered windows of 50 per 10 seconds and 160,000 per day on 2026-12-01).
- `ApiSession::subscribe_events_signed`: account events through `userDataStream.subscribe.signature`, without a logon, for an HMAC or an Ed25519 key. The subscription survives `logout`, is restored after a reconnect and after a terminated stream, and requests keep their own signature while it is active. A nested parameter is signed as compact JSON with sorted keys (`sign::canonical_json`). Measured on the Spot Testnet 2026-12-01 with an Ed25519 key and no logon: the subscription answers an id, execution reports and the `listStatus` event arrive, and every order request carries its own signature; an HMAC key and the restore after a reconnect are covered by the mock only.
- `private_smoke` reads the symbol's rules, the best bid and ask, the commission rates, the unfilled order count, the order history and the open order lists, places and cancels an OCO and a trailing take-profit, and takes `--signature-subscription` to run without a logon.
- `OrderAnswer` and `OrderAck`: an order answer is `OrderAnswer::Ack` in the venue's `ACK` shape (no `status`; the documented default for every order type but `LIMIT` and `MARKET`) and `OrderAnswer::Report` otherwise; `order_id()`, `client_order_id()` and `report()` read either (measured on the Spot Testnet 2026-12-01: a LIMIT_MAKER order with the response type unset is answered in the `ACK` shape, and its `NEW` report follows on the account-event stream).
- `OwnOrder::apply_answer` and `OwnOrder::apply_ack`: an own order answered with an `ACK` records its order id, stays `Sent` and settles on its `executionReport`; `apply_replace` does the same for the new order of a cancel-replace.
- `RequestError::MissingClientOrderId` and `NewOrder::require_client_order_id`: `place_order` and `cancel_replace` refuse an order without a client order id before any send; `test_order` does not check.
- `OrderReport::parse_amended`: the `order.amend.keepPriority` answer is read with its own keys, `qty` and `cumulativeQuoteQty` (measured on the Spot Testnet 2026-12-01, where BTCUSDT has `amendAllowed` true).
- `private_smoke` places one LIMIT_MAKER order with the response type unset, follows it as an `OwnOrder` through its `NEW` report, reduces its quantity with `order.amend.keepPriority` when the symbol's `amendAllowed` is true, and cancels it; an order answer that cannot be read is followed by a cancel of the order it names.
- Typed `session.logon` rejections: `ApiFailure::LogonRejected { reason: LogonReason, error }` for -1021 (`Timestamp`), -1022 (`Signature`), -2014 (`KeyFormat`) and -2015 (`KeyRejected`). A -1021 re-samples the clock offset once and retries the logon once; the other three are final for the session's key material: the venue sees one attempt, the supervisor restores no logon after a reconnect, every later `logon` answers the recorded rejection without a request, and `ApiSession::logon_rejection` reports it.
- `AccountState::check_consistency` and `ApiSession::account_consistency`: a fresh `account.status` snapshot is compared asset by asset with the event-derived balances (dirty assets skipped, a snapshot whose `updateTime` is older than the last applied account update `u` not compared); a difference beyond the caller's per-asset bound is a counted incident (`AccountState::incidents`) that forces `Stale` and corrects nothing; the caller recovers with `apply_snapshot`. The `Consistency` report carries the compared count, the skipped assets and each `BalanceDrift`.
- `framework::private::store`: `OwnOrderStore` persists `OwnOrder` instances as `own_orders.v1` (JSON, written through a temp file and a rename; a missing file loads as no orders; a foreign format is refused) and `ApiSession::recover_orders` resolves the stored instances after a restart from `openOrders.status` per symbol and `order.status` by client id: found orders settle to `Resting` or `Done`, an order the venue never saw (-2013) returns to `Intended`, and venue open orders without a stored instance are reported as orphans. `NewOrder`, `OrderKind`, `Side`, `TimeInForce`, `StpMode`, `ResponseType`, `OrderStatus`, `OwnOrder` and `OwnOrderState` derive `Serialize` and `Deserialize`.
- `private_smoke` takes the account snapshot after subscribing, applies every account event to an `AccountState`, and after the cancel compares a fresh snapshot with the derived balances (step `account consistency`, a drift fails the run).
- The private session restores a lost account-event subscription: `eventStreamTerminated` or a -2036 answer moves the session to `LoggedOn` and, unless draining, subscribes again with the recorded filter; the terminating event still reaches the caller.
- The private session drains before a planned cut: a `serverShutdown` notice (`ApiHooks::shutdown_notices`) or the 24 h lifetime moves the session to `Draining` one request timeout before the transport's rotation, new requests wait for the next connection instead of failing, the socket is cut as soon as no request is in flight, and the reconnect is immediate. Signing now happens at send time, after the gate and budget waits, so a held request carries a fresh `timestamp` and the right credentials for the connection it lands on.
- `private_smoke --probe-cancel-replace`: two measured cancel-replace outcomes on the Testnet order, an unknown cancel id and a filter-valid new order beyond the account's balance, reported as both halves with status and code; a new order that fails a filter is rejected before any cancel, as a plain error without halves (measured 2026-12-01).
- `SymbolFilters` reads `PERCENT_PRICE_BY_SIDE` (and the legacy `PERCENT_PRICE`) into `PercentPriceBySide`; `check` keeps a limit price inside the side's band around the caller's reference price (`FilterViolation::PercentPrice`), and `private_smoke` prices its order inside that band (measured 2026-12-01: the Testnet rejects a bid at half the last price with -1013 `PERCENT_PRICE_BY_SIDE`).
- `ApiSession::state_changes`: a `watch::Receiver<SessionState>` that follows the session; `AccountState::apply_session_state` marks the account `Stale` on any state but `Subscribed`, so a balance is trusted again only after a snapshot taken while subscribed.
- `ApiSession::close_all` and `CloseAll`: cancels a symbol's open orders, confirms through `openOrders.status`, repeats once when orders remain, and reports the canceled and the remaining orders; a venue answer of -2011 counts as nothing to cancel.
- `live` workflow: a nightly run at 04:23 UTC, also on `workflow_dispatch`, of the five `#[ignore]` live suites with `cargo test --workspace --tests --no-fail-fast -- --ignored`; it stays outside `ci-green`.
- CI job `hygiene`: `typos` (words and paths in `typos.toml`) and `cargo machete --with-metadata`; `ci-green` waits for it.
- `release` workflow: every binary of a tag push is attested with `actions/attest`, and a `checksums` job attaches `SHA256SUMS` and `aetelier-sdk-<tag>.cdx.json`, a CycloneDX 1.5 SBOM of `aetelier-sdk` with `parquet,grpc` for all targets; `AGENTS.md` lists the two verification commands.
- `aetelier-entrepot` README: two usage examples that compile as doc tests, an anonymous S3 listing and fetch and an LZ4 archive decode.
- `try_f64_to_decimal`: the fallible twin of `f64_to_decimal`, `None` for NaN, an infinity or a value past the `Decimal` range.
- Benchmarks under `cargo bench -p aetelier-connect`, both on the committed Binance capture: `binance_decode` (decode, and decode plus normalize, for Trade and depth frames) and `binance_orderbook` (seed from the REST snapshot, apply the recorded deltas).
- Property tests: the orderbook delta engine against a reference model after every frame (`aetelier-types`), and every exchange adapter's replay path fed arbitrary text, arbitrary JSON and cut or altered Binance frames without a panic (`aetelier-connect`).

### Changed

- `FuturesClient::budgets`, which returned the WebSocket API and REST usages as a pair, is `FuturesClient::budget`, one usage for both transports.
- Types released in v0.1.3 that change before the next release, for callers that match or build them exhaustively: the stop kinds of `OrderKind` (`stop_price: Option<Decimal>`), `AccountEvent::ListStatus` (a typed `ListStatus`), `Security` (variants `ApiKey` and `Explicit`), `RequestError` (4 variants in v0.1.3, 15 now), `ApiFailure` (`LogonRejected`, `Limited`), `OrderFailure` (`AcceptedUnread`), `ExecutionReport`, `BalanceDelta` and `TradeFill` (required and optional numbers), `ParseError` (a struct), `HalfOutcome` and `CancelReplaceOutcome`, `SessionConfig` (fields `clock_method` and `cost`) and the return type of `ApiSession::place_order`.
- `ExecutionReport` requires `q`, `p`, `l`, `z`, `L`, `Z` and `Y` and holds `stop_price` and `commission` as `Option<Decimal>`; a `balanceUpdate` or `externalLockUpdate` without `d` is an `EventParseError`; `TradeFill` requires `quoteQty` and holds `commission` and `commission_asset` as options. An absent number was stored as 0.
- `ApiSession::close_all` returns `CloseAll` itself (was a `Result`): `cancel` holds the outcome of the last cancel, `remaining` the outcome of the confirming read, and `canceled` every report gathered, so a failing step loses nothing.
- The four helpers added with the Spot coverage that are not venue calls are removed before any release: `ids::ClientIdMint`, `own::OwnOrders`, `RangeStep::floor` and `ceil`, and `ApiSession::close_all_symbols`. Client order ids, rounding onto the step and collections of own orders are the caller's.
- `ApiError` prints `status <n> code <c>: <message>` (was `ws api <n> ...`): the same type carries the rejections of the signed REST client.
- A single `LIMIT_MAKER` order may carry `iceberg_qty`: the Spot Testnet accepts one, sent without a time in force, and returns its `icebergQty` in the `RESULT` answer and in the cancel report (measured 2026-12-02). `RequestError::IcebergNeedsGtc` remains for every other kind whose time in force is not GTC.
- `ApiSession::connect` takes its key material as `impl Into<Arc<KeyMaterial>>`, so one key can serve a session and a REST client; passing a `KeyMaterial` still works. `SessionConfig` gains the fields `clock_method` and `cost`, and `Security` the variant `ApiKey`.
- The stop kinds of `OrderKind` hold `stop_price: Option<Decimal>`, so a trailing stop needs no stop price; an `own_orders.v1` file written before still loads.
- `AccountEvent::ListStatus` carries a typed `ListStatus` (was the raw event); a `listStatus` event without its ids is an `EventParseError`.
- `Security` gains `Explicit`, which signs a request even on an authenticated session. The session decides by its own authenticated flag whether a request carries a signature, so `Subscribed` no longer implies a logon.
- `ApiSession::place_order` returns `OrderAnswer` (was `OrderReport`); `HalfOutcome` is generic over its success value, and `CancelReplaceOutcome` holds `cancel: HalfOutcome<OrderReport>` and `new_order: HalfOutcome<OrderAnswer>`. An answer in the `ACK` shape was a parse failure that dropped the order id.
- `OrderReport` requires `price`, `origQty`, `executedQty` and `cummulativeQuoteQty`: an absent or unreadable value is a `ParseError`, where it was stored as 0.
- `ParseError` is a struct with `what`, `order_id` and `client_order_id` (was a tuple struct holding the field name), built with `ParseError::new`: a failed order answer names its order whenever the answer carries the ids.
- `OwnOrder::intended` writes its client order id into the intent, replacing an id the intent carried.
- `ApiFailure` gained the `LogonRejected` variant and `AccountState` the `incidents` field; both are matched or built exhaustively by callers.
- `ApiHooks` is built with `ApiHooks::new(endpoint)`; its struct literal gained a private field.
- `logout` and `unsubscribe_events` clear the desired logon and subscription before the request leaves, so a terminating event that arrives first is not answered with a new subscription.
- The private session supervisor waits for the venue's penalty gate before a reconnect, so a 418 ban keeps the socket closed until `retryAfter`; every 429 or 418 response arms the gate and every `rateLimits` array feeds the budget, even when the request that caused it had already timed out.
- The workspace `reqwest` dependency drops `default-tls` for `rustls-tls` (`charset`, `http2` and `system-proxy` stay on): every `reqwest` 0.12 client, the `aetelier-entrepot` S3 client and the venue REST clients included, now uses rustls with the bundled `webpki-roots` set and no longer reads the system trust store.
- `openssl`, `openssl-sys`, `openssl-macros`, `native-tls`, `tokio-native-tls`, `hyper-tls`, `foreign-types`, `foreign-types-shared` and `vcpkg` leave `Cargo.lock`; no target depends on OpenSSL.
- `[profile.release]` sets `lto = "thin"` and `codegen-units = 1`, which applies to `cargo build --release`, the `release` workflow and the `serve` Dockerfiles.
- The five hyperliquid manifests at the repository root (`entrepot-BTC-20230916-20260801.toml`, `entrepot-test-1d.toml`, `equity-basket-1h.toml`, `equity-basket-standing.toml`, `equity-live-test.toml`) moved to `aetelier-sdk/configs/`, contents unchanged; pass the new path to `--config`.
- Crate `keywords` are `crypto`, `exchange`, `market-data`, `orderbook`, `trading` (were `framework`, `machine-learning`, `math`), and `categories` are set per crate in place of `development-tools` and `simulation`; `aetelier-telemetry` keeps its own lists.
- The README Rust badge reads 1.99+, the `rust-version` the workspace declares (was 1.88+).
- The 12 builder structs (`TradeBuilder`, `OrderBuilder`, `WssClientBuilder`, `HttpClientBuilder` and the rest) are `#[must_use]`: a builder dropped without `build()` raises `unused_must_use`.
- `TradeBuilder::build` and `LiquidationBuilder::build` return `BuildError::InvalidField` when `amount` or `price` is NaN, infinite or past the `Decimal` range; such a value was stored as 0.
- No crate enables `tokio/full`: each names the features it uses, `aetelier-connect` keeps `parking_lot`, and the workspace no longer turns on `fs`, `io-std` or `process`.
- Unused dependencies are removed: `csv`, `thiserror` and `toml` from `aetelier-io`; `tracing`, `tracing-opentelemetry` and the dev `serde_json` from `aetelier-telemetry`, where `tokio` becomes a dev-dependency; `serde-wasm-bindgen` from the `wasm` feature of `aetelier-types`.
- `documentation` in the five manifests that named docs.rs points at <https://aetelier.xyz/docs/sdk/>; docs.rs holds only the `0.0.0` placeholders.
- Every workflow action is pinned by commit SHA and every job sets `timeout-minutes` (5 to 60).
- The 35 unit tests of `framework/runtime.rs` live in `framework/runtime/tests.rs`; the module path `framework::runtime::tests` is the same.
- The BitMEX live test of `aetelier-entrepot` is removed: `public.bitmex.com` no longer serves anonymous S3 requests, and the offline S3 unit test names a neutral bucket.
- Production code is held to more lints through a crate-root block on every library and binary root: `clippy::unwrap_used`, `clippy::panic`, `clippy::dbg_macro`, `clippy::todo`, `clippy::unimplemented`, `clippy::cast_lossless` and `unreachable_pub`; tests, examples and benches are outside it, and `CONTRIBUTING.md` shows the block.
- The 12 `unwrap()` calls in production code are gone: `Orderbook::delete_order`, `insert_order` and `modify_order` return `OrderbookError::LevelNotFound` where they could panic, `wall_clock_us` returns 0 for a clock before the epoch, and `BufferedSink` keeps its snapshot buffer after a poisoned lock.
- A venue or archive timestamp before the Unix epoch reads as absent (0) where it wrapped to a far-future value, at the ten places that cast `timestamp_micros()` or `timestamp_millis()` to `u64`.
- Each such timestamp is counted process-wide, read through `framework::clamped_venue_times()`, and logged as `venue_time.negative_clamped` at counts 1, 2, 4, 8 and so on.

## v0.1.3 — 2026-11-29

### Promotions

- 2026-11-15 · `ci/release-github-hosted` (#31) — the `release` workflow runs on GitHub-hosted `ubuntu-24.04` runners, and a `workflow_dispatch` `tag` input builds an existing tag and attaches its binaries without moving the tag.
- 2026-11-29 · `fix/rustsec-url-parquet` (#34) — `url` 2.5.9 and `arrow`/`parquet` 60.2.0 for RUSTSEC-2026-0592 and RUSTSEC-2026-0595, lock file only.
- 2026-11-29 · `feature/binance-spot-private` (#33) — the `private` feature (signed Binance Spot WebSocket API client), the binance 24 h rotation, the shutdown-notice rotation, typed REST errors with the venue penalty gate.

### Added

- Feature `private` on `aetelier-connect` (`aetelier-sdk/private`), off by default: `framework::private::sign` (`KeyEnv`, `KeyMaterial::from_env`, `HmacSigner`, `Ed25519Signer`, `canonical_ws_payload`), `framework::private::api` (`ApiHooks`, `ApiDecoder`, `ApiResponse`, `ApiError`, `RateLimit`), `framework::private::session` (`ApiSession`: supervised WebSocket API connection with `sync_clock`, `logon`, `status`, `logout`, `subscribe_events`, `unsubscribe_events`, `drain`, typed order and account calls, reconnect with restored logon and subscription), `framework::private::request` (`NewOrder`, `CancelOrder`, `CancelReplace`, `AmendKeepPriority`, `SymbolFilters`, `OrderReport`, `AccountSnapshot`, `TradeFill`, `CancelReplaceOutcome`) and `framework::private::status` (`AccountEvent`, `ExecutionReport`, `OwnOrder`, `AccountState`). First venue: Binance Spot.
- `WssTransport::with_outbound`: an outbound frame channel for request/response venues.
- `ControlAction::ShutdownAt` and `protocol::shutdown_notice`: a venue's in-band shutdown notice moves the socket's rotation deadline; `SourceMetricsSnapshot.server_shutdown_notices`.
- `framework::venue_http`: `VenueHttpError` (status, venue code, message, `Retry-After`, `RetryClass`) as `ExchangeError::VenueHttp`, and a process-wide per-venue `PenaltyGate` honoured by the binance depth seed and the binance, bitso and coinbase trade-repair fetchers; error text carries no URL.
- The `binance` profile declares the 24 h connection lifetime, so its sockets rotate before the venue closes them.
- `atlas.rs` admits the plane code `EXE`.
- Example `private_smoke` (`--features private`): one signed round trip on the Spot Testnet.

### Changed

- `url` 2.5.8 → 2.5.9 (RUSTSEC-2026-0592: stack overflow in `Url::origin()` on nested `blob:` URLs) and `arrow`/`parquet` 60.1.0 → 60.2.0 (RUSTSEC-2026-0595: bloom filters written in plaintext into encrypted Parquet; the SDK writes no encrypted Parquet), lock file only.

## v0.1.2 — 2026-11-12

### Promotions

- 2026-11-12 · `feature/onchain-solana` (#30) — the `solana` venue over Yellowstone gRPC (feature `grpc`): `transactions.v1` Parquet, the slot clock, slot heartbeats on quiet windows; `md_worker` exits `78` when every worker is rejected.

### Added

- `aetelier_types::onchain`: `Chain`, `ChainAddress` (case-preserving base58, validated to 32 bytes), `Instrument`, and the `Transaction` record with `MatchRole`, `Commitment`, `TransactionVersion` (`legacy`, `v0`, `v1`) and `TransactionFailure`. `DeclaredDatatype::Transactions`, the `[datatypes.transactions]` feed (`enabled`, `match`, `include_failed`, `logs`) and `MarketSnapshot.transactions`.
- `aetelier_io::onchain`: the `transactions.v1` Parquet writer and reader (file tag `txs`, leaf `transactions`), its schema fingerprint, and `check_transactions`.
- `validate` T11–T13: unique `(address, signature)` per file, `(slot, tx_index)` order per address, block context and row invariants. T01 expects `transactions` for `solana` and `orderbooks` + `trades` elsewhere.
- `Exchange::Solana` (`solana`, no alias) and `MarketType::Onchain` (`onchain`); `Exchange::chain()` names a venue's chain. `Instrument` serializes as `BASE/QUOTE` or bare base58 and parses by the slash; `Instrument::from_exchange_symbol` decodes per venue.
- `SymbolCodec::ChainAddress` and `SymbolCodec::decode_instrument`; `FeedDatatype::Transactions` with `FeedDatatype::ALL` and `FeedDatatype::for_declared`.
- `SyncMode::OnSlot` (`on_slot`) and `ClockMode::SlotDriven` (label `ON_SLOT`); `SyncMode::clock_mode`, `WorkerStatus::initial` and `IngestionCore::exchange`.
- `transport = "grpc"` with a strict `[collect.grpc]` section (`GrpcSection`: endpoint, token env, commitment, filter and size limits).
- Admission: `ExchangeAdapter::supported_market_types`, `ExchangeAdapter::default_emission_delay_us`, `admit_market_type`, `admit_datatypes`, `admit_registered`, `MarketWorkerConfig::admit` and `MarketWorkerManifest::resolve_admitted`.
- `FeedSet::for_declared`.
- `SourceMetricsSnapshot` counters `filtered_out`, `slot_gaps`, `blocks_lost`, `late_txs`, `partial_banks_discarded`, `abandoned_banks`, `fanout_overflow`, `votes_excluded`, `tx_error_decode_failures` and the gauge `behind_tip_slots`, zero on CEX venues.
- Gap ledger cause `slot_gap` with `prev_slot`, `prev_height`, `next_slot`, `next_height` and `blocks_lost`, omitted from lines of other causes.
- Conformance kind `feed_lifecycle` on every venue.
- `aetelier_connect::framework::slotbook`: `SourcedSlotbook` assembles transactions per `(slot, bank_id)`, seals each bank on its block meta, releases banks in block-height order with a bounded reorder hold, opens coverage after each subscribe, and reports `SlotGap`, `SlotTick` and loss counters.
- `aetelier_connect::framework::onchain`: decoded transaction input, address roles, the watched-address predicate, requested compute (ComputeBudget payloads read by their leading bytes, as the runtime reads them), `failure_*` derivation and `transaction_rows` for `transactions.v1`.
- `aetelier_types::onchain::encode_base58`.
- `ReconstructionModel::Stream` (book level `none`; no books, no seeding).
- `DomainEvent` and `ReconstructedEvent` `Transaction`, `SlotTick`, `SlotGap`, `ConnectionLost`, `ConnectionResumed`; a slot gap is counted (`slot_gaps`, `blocks_lost`) and written to the gap ledger, never resynced.
- `MarketSynchronizer::slot_driven`, `on_transaction` and `on_slot_tick`: a chain-time grid whose emission hold-back is measured in chain time.
- `GapIncident::from_slot_gap`, `ExchangeAdapter::replay_stream` and `ReplayFrame`.
- `aetelier_io::onchain::read_transaction_keys` and `LeafKeys`.
- Cargo feature `grpc` in `aetelier-connect` and `aetelier-sdk`, off by default: `yellowstone-grpc-client` 17 and `yellowstone-grpc-proto` 14.0.1, with `TransactionError` decoded through `wincode`.
- `framework::grpc`: the full Yellowstone subscribe request (one transaction filter over every watched address, `blocks_meta`, explicit commitment, never `from_slot`) and ping-only requests, checked against `account_include_max` and `account_include_reject`; `classify_status` with retryable, rate-limited, terminal and rejected-update outcomes, terminal statuses staying terminal after data; `SubscribeUpdate` decoding into the on-chain transaction input and slot-book block meta, keeping undecodable error bytes.
- `framework::grpc::GrpcSession`: one Yellowstone subscription opened with its full request first, each subscribe and filter update acknowledged by a ping, server pings answered, client pings on `ping_interval_secs` for the round trip, a 30 s `blocks_meta` staleness bound and per-connection receipt stamps; `GrpcSettings` (TLS with native roots, x-token, zstd, decode limit, HTTP/2 keepalive) and the `GeyserDial` connect seam with `NetworkDial`.
- `framework::grpc::GrpcConnections`: gRPC workers attach to one Yellowstone subscription per endpoint, commitment, token variable and shard; the connection owns reconnect at tip, backoff, a connect-attempt limit and the rate-limit cool-down, keeps its slot book across reconnects, covers each attach from the second bank after its acknowledgement whatever slots were skipped, fans out per attach through bounded queues, and reports each outage to every attach as `ConnectionLost`, `ConnectionResumed` and one exact `SlotGap`. After its last detach, a connection's reconnect deadline and connect attempts hold the next connection with the same key until that deadline passes.
- `GrpcAttach`, `drive_grpc` and `SourceMetrics::set_conn_epoch_us`.
- The `solana` venue under feature `grpc`: market type `onchain`, datatype `transactions`, `production` and `testnet`, a 2 s chain-time emission delay, live workers attached through `framework::grpc::GrpcConnections`, and `replay_stream` over captured `SubscribeUpdate` frames.
- `MarketWorker::with_grpc_connections`.
- Example `capture_grpc` (feature `grpc`): raw Yellowstone `SubscribeUpdate` bytes as base64 JSON lines with receipt times and reconnect markers.
- Provenance in `datasets/README.md` for eight whole-slot windows of raw `SubscribeUpdate` bytes, covering finalized and confirmed, filtered and unfiltered, a quiet address and a resubscribe at tip. The captures are not distributed; they are read from `aetelier-connect/datasets/solana/`, which git ignores.
- The `solana` conformance suite under feature `grpc`, on those captures (`done: true`; its stream kinds report not applicable when the captures are absent): kinds `tx_decode_surface`, `slot_assembly`, `slot_reorder`, `tx_dedup`, `slot_gap_detection`, `slot_tick_grid`, `shared_connection_fanout`, `address_match_roles`, `failed_inclusion` and `tx_invariants`, not applicable on the 13 CEX venues.
- Atlas ids `DAT-TX-INV-1` to `DAT-TX-INV-4`, `DAT-SB-INV-1`, `DAT-SB-INV-2`, `DAT-SB-T-1`, `DAT-SB-T-2` and `DAT-SY-INV-25` in `framework::atlas::ENFORCED` under feature `grpc`.
- `index.jsonl` heartbeat lines on `transactions` leaves: a flush window with no transaction rows appends `{"heartbeat":true,"symbol","rows":0,"t_min_us","t_max_us","last_slot","last_block_height","schema_id":"transactions.v1"}` to the leaf of the UTC day of `t_max_us`, creating the leaf when absent; `last_slot` and `last_block_height` come from the newest `SlotTick` at or before `t_max_us`, `null` when none was seen. CEX leaves never get one.
- `aetelier_io::leaf_index`: `HeartbeatEntry`, `LeafIndex`, `read_leaf_index` and `append_heartbeat`; `OutputSink::emit_slot_tick`, `OutputSinkSet::emit_slot_tick`, `SnapshotFlusher::flush_slot_window`, `SlotWindow` and `MarketWorkerReport.feeds`.

### Changed

- `WorkerStatus.pair` is an `Instrument`; CEX status JSON is unchanged.
- `md_worker` admits every worker before starting any.
- `MarketWorker` refuses `transport = "grpc"`, `sync_mode = "on_slot"`, `market_type = "onchain"` and `[collect.datatypes.transactions]` on CEX venues. A `solana` worker needs `transport = "grpc"`, a valid `[collect.grpc]`, a `[collect.reconnect]`, when present, with `jitter_factor` from 0 to 1, a nonzero `initial_delay_ms` when jittered and `initial_delay_ms` at most `max_delay_ms`, a base58 address, `sync_mode = "on_slot"`, no enabled `[collect.reconcile]` and a declared datatype, and fails naming the `grpc` feature while no solana adapter is built in.
- `DataWorker` refuses chain venues, `market_type = "onchain"` and `[collect.datatypes.transactions]`.
- `[collect.datatypes.transactions]` rejects unknown keys; a manifest with a chain venue rejects duplicate addresses and unread keys under `[collect.sync]` and `[[workers]]`.
- `Feed`, `FeedSet` and `SourceRuntime` liveness are keyed by `Instrument`; `Feed::new` takes any `Into<Instrument>`; feed snapshots keep the `BASE/QUOTE` string.
- `FeedSet::mark_all_reconnecting` and `mark_all_subscribing` leave feeds already in the target state unchanged.
- `validate` walks `<exchange>/<market_type>/<datatype>/<binding_id>/<YYYY-MM-DD>/` leaves as well as `<exchange>/<datatype>/`, takes a leaf's files from its `index.jsonl` when present, and counts pending files and torn index lines. T11 checks `(address, signature)` across the files of a leaf day.
- CI runs clippy and nextest with `aetelier-sdk/parquet,aetelier-sdk/grpc` in the gate and portability jobs, audits that dependency graph with `cargo deny`, and runs `cargo check --all-features`.
- `md_worker` installs the rustls `ring` provider as the process default before it builds any worker.
- A `transport = "grpc"` worker ends only on a terminal rejection (feeds `Rejected`, state `Disconnected`), a stop or a shutdown; outages reach it as connection-state events and slot gaps, never as a wall-clock gap incident. A stop, restart or shutdown inside a bank finishes that bank within the stop drain bound; a bank it cannot finish, or one cut by a pause, closes the feeds `partial`.
- `md_worker` starts `transport = "grpc"` workers without the 250 ms startup stagger.
- `md_worker` with `RUST_LOG` unset logs at `info` with the `rustls` targets off; an explicit `RUST_LOG` is used as given.
- The release workflow runs clippy and nextest with `aetelier-sdk/parquet,aetelier-sdk/grpc` in its gates and builds the released `md_worker`, `validate` and `rehydrate` binaries with `--features parquet,grpc`; `md_worker.Dockerfile` builds `md_worker` with `--features parquet,grpc`.
- `VenueConformance` gains `expect_instrument` and `stream_fixtures`, with a loader for `{"t_us","upd"}` and `{"t_us","reconnect":true}` lines; `symbol_canonicalization` checks `decode_instrument`, `feed_lifecycle` replays stream venues through `replay_stream`, and `datatype_isolation` is not applicable on single-datatype venues.
- A line with `"heartbeat": true` in `index.jsonl` is a heartbeat, never a file and never torn; `read_index` and `pending_files` skip it. `validate` reports `heartbeats`, counts them toward T01 and skips them in T10 and the file checks.
- `md_worker` exits `78` when every worker ended `Rejected` after a terminal gRPC rejection, logging each reason first; a stop or shutdown still exits `0` and a startup error `1`.

### Fixed

- Workers flushing into the same leaf in one process could delete each other's staged Parquet file in the `.staging` sweep, failing the flush with `ENOENT` and forcing a retry. Flushes into one leaf are now serialized in-process.
- A file left unlisted by a crashed flush is reported as pending instead of validated, so it no longer overlaps its retried sibling in T10.

## v0.1.1 — 2026-10-06

### Promotions

- 2026-10-06 · `fix/validate-filename-and-span-units` (#26) — grid-stamped book rows; microsecond file stamps; `validate` aligned with the writers.
- 2026-10-06 · `chore/rust-1.99-lints` (#27) — Rust 1.99.0 toolchain pin; async-trait 0.1.92; `aetelier-connect` `md_worker` stub removed.
- 2026-08-22 · `staging` (#14) — staging promoted to `main`.
- 2026-08-22 · `chore/pr-template` (#13) — pull-request template gains evidence sections.
- 2026-08-22 · `fix/storage-type-correctness` (#12) — decode bounds, archive client deadlines, delta column declaration order.
- 2026-08-19 · `feat/entrepot-transport` (#11) — `aetelier-entrepot` object-store transport crate, Hyperliquid S3 archive replay, `entrepot` binary, bounded backfill retries, decode-panic containment.
- 2026-08-14 · `chore/hyperliquid-monitoring-tune` (#9) — fleet heartbeat, settlement window contract, arrival-clock settlement drain.
- 2026-08-10 · `hotfix/pin-actions-scrub-comments` (#8) — release workflow actions pinned to commit SHAs.
- 2026-08-10 · hyperliquid WSS (#7) — hyperliquid registered as the thirteenth framework adapter (perpetual, FullRefresh); funding and open-interest settlement path; stage-2 conformance.
- 2026-08-05 · `feature/delta-before-snapshot-guards` — out-of-band seeding taxonomy, in-band buffering exit, seed deadline.

### Fixed

- Delta orderbook Parquet declared its `side` and `exchange` columns in the opposite order to the values it wrote, so every consumer resolving by column name read exchange strings as sides and sides as exchanges. The declaration now matches the data, the sibling snapshot writer, and both readers. Readers that resolve positionally — including this crate's own — are unaffected in either direction, since no byte position moved; positional tolerance cannot express a rename, so a file written before this fix is identified by its embedded schema, where `side` precedes `exchange`.
- `validate` T03 rejected every writer file; T05 rejected every full book file.
- Funding-settlement file names replace `:` like the other writers.

### Added

- Decode bounds on untrusted input: a gzip WebSocket frame that inflates past 64 MiB and an archive object that decompresses past 256 MiB are refused rather than allocated, so a compression bomb cannot exhaust a long-running collector.
- Deadlines on the archive HTTP client: a 15 s connect bound so a black-holed endpoint surfaces instead of parking, and a 30 s idle-read bound that fires only when no bytes arrive. No total request timeout is set, so multi-gigabyte object downloads are never killed mid-transfer.
- `aetelier_io::naming` (`file_name`, `parse_file_name`, `FileKind`) and `Orderbook::effective_ts_us`.

### Changed

- A failed response-body read on the archive path is now classified and retried by the same transport policy as a failed send, instead of terminating the run; the two paths share one retry budget.
- Builds use Rust 1.99.0 via `rust-toolchain.toml`; MSRV stays 1.88.0.
- `aetelier-connect` no longer ships an `md_worker` binary; run `aetelier-sdk`'s.
- Parquet book rows carry the grid tick in `orderbook_ts_us` (never earlier than the book); venue time stays in `source_orderbook_ts_us`.
- Per-symbol writer file stamps are the earliest row time in µs (v0.1.0: write time in ms); `parse_file_name` reads both.
- `validate` takes `--grid-period-us`; `serve/run_validate.sh` reads `AETELIER_GRID_PERIOD_US`; report field `span_ms` is `span_us`.

## v0.1.0 — 2026-07-30

The first public release: the public front door of the aetelier market-data engine. Five crates — types, connect, io, telemetry, and the sdk facade — with 12 conformance-certified venues, exact loss accounting, and columnar Parquet persistence.

### Added

- Venue conformance harness: every venue is certified by replaying its own captured wire frames through the production decode path, across a ratcheting matrix of test kinds — decode surface, seeding taxonomy, symbol canonicalization, book delta application, sequence-gap detection (a dropped delta must gap the book, proven per venue), checksum validation, trade continuity, and independent physical oracles (books never crossed, strictly positive, ordered; trades positive with microsecond-scale timestamps). The suite runs in CI on every push; a certified venue losing a passing kind fails the build.
- Data-completeness instrumentation in every collector: exact trade-loss counters where venue sequences are dense (nine venues, including across reconnects), labeled estimates where they are not; book gap incidents and windows; a crash-safe JSONL gap ledger beside the Parquet output; connection-level gap oracles for Coinbase (split sockets, heartbeat-attributed sequence tracking) and Bitso (dense per-book envelope sequence).
- Live reconciliation: REST-recovered trades merge into their still-buffered grid rows within a configurable emission hold-back window, deduplicated and stamped with `origin: rest`; recovery never rewrites loss accounting.
- Batch rehydration: a `rehydrate` engine and binary that set-differences persisted trade parquets against the venue's REST history by id, writes a dense `*_rehydrated` file beside the immutable originals, and reports honestly what retention makes unrecoverable.
- Trade provenance: `Trade.origin` (`ws` | `rest`) in memory and as a Parquet column appended last; readers tolerate files written before the column existed.
- Grid synchronization guarantees: timestamp-membership attribution (every event lands in the row that closes its own period — no look-ahead leakage, no backlog dumping), as-of-boundary books with true timestamps, idempotent `finalize()` with a real terminal state, and counted late-event drops.
- A snapshot broadcast channel: the synchronized stream is subscribable in-process (`MarketWorker::snapshot_channel`), never blocking the collector, with receiver-side lag quantified exactly.
- The curated facade: `aetelier-sdk` re-exports the recommended path by name — canonical types, `MarketWorker`, Parquet persistence, telemetry, and the unified `AetelierError` — with whole-crate re-exports for power users.
- Tier-0 CI: format, clippy with denied warnings, workspace nextest on default and parquet legs, doc tests, rustdoc with denied warnings, per-feature check via cargo hack, cargo deny, an MSRV job at 1.88, and a macOS leg.
- First-class datasets: the captured fixture corpus ships in-repo with a provenance manifest, powering both the conformance suite and offline replay.

### Changed

- Trades and liquidations carry exact `rust_decimal::Decimal` amounts and prices in memory; the JSON wire format (floats) and the Parquet physical type (Float64) are unchanged.
- Timestamps are UTC epoch microseconds everywhere, under `_us` field and column names; venue wire units convert exactly once at the adapter boundary.
- The WebSocket transport runs tokio-tungstenite 0.30 on a single rustls 0.23 line.
- The error taxonomy is fully typed: no stringly-typed results in public signatures, no anyhow in library targets of the IO and telemetry crates, venue transport errors wrapped opaquely.
- Ingestion is framework-first: every shipped configuration runs the 12-venue framework engine; the legacy per-venue clients are deprecated with forwarding re-exports.
- Seeding derives from each adapter's declared reconstruction model — a single source of truth replaced string-matched venue special-casing.
- The private platform wire contract and the remote agent moved out of the workspace into their own repository; this repo builds from a bare clone with no private dependencies.
- Every venue's wire layer lives in `sources/<venue>/` — one folder per venue for all twelve: the six later venues' decoders, event enums, and response structs moved out of their adapter files into the same layout the original six always had; adapters are uniform composition files importing from `sources/`.

### Fixed

- Reconnect backoff resets on recovery (`on_connected`/`on_message_received` are wired into the framework loop), the circuit breaker is reachable, and all three reconnect mechanisms carry test coverage with an injected clock.
- Parquet readers reject malformed input with typed errors: an unknown trade side or malformed symbol is an error, never a panic and never a silently fabricated value.
- A misconfigured Parquet output (declared sink, no flusher) is a startup error instead of a silent data drop; flush failures retain the buffer for retry on every path.
- Adapters drop and count trades with unrecognized sides instead of coercing them.
- OKX book reconstruction migrated off the venue's deprecated checksum to sequence continuity — caught live by the conformance capture before it could gap-loop production.
- A live Bitso decode defect (trade timestamps read from the wrong wire field) was caught by the first independent-oracle conformance run and fixed the same day.

### Documented

- The README layer is the front door: root README with a credential-free live quickstart and real captured output, five real per-crate READMEs whose code blocks compile as doc tests in CI, an indexed example catalog with exact commands, and CONTRIBUTING with the true CI gate and the crates.io publish order.
