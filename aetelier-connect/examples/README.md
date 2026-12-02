# Examples

Every example except `capture_grpc` runs against live public venue endpoints — no API keys, no accounts, no configuration beyond the command line. Commands run from the workspace root. `capture_grpc` reads a Yellowstone gRPC provider token from the variable named by `--x-token-env` (default `GRPC_X_TOKEN`).

## framework_live — the 60-second quickstart

Connects to a venue, seeds the order book, and prints reconstructed top-of-book rows in real time.

```
cargo run -p aetelier-connect --example framework_live binance 8 BTCUSDT
```

Expected output within a few seconds:

```
live: binance BTCUSDT for 8s — model SeqDelta { predicate: RangeInclusive, source: RestSnapshot }
BTC/USDT #2     bid 66327.05000000 x1.43759000 | ask 66327.06000000 x2.34211000 | spread 0.01000000 | ts 1784669353249446 | depth 5000/5000
BTC/USDT #14    bid 66327.05000000 x0.90601000 | ask 66327.06000000 x2.34273000 | spread 0.01000000 | ts 1784669354314000 | depth 5010/4997
```

Runtime: as many seconds as requested plus a ~2s connect/seed preamble. Any of the 12 supported venues works as the first argument.

## data_worker_framework — raw event stream

The DataWorker path: decoded venue events without grid synchronization.

```
cargo run -p aetelier-connect --example data_worker_framework -- binance 8 BTCUSDT
```

Runtime: as requested. Prints decoded trade and book events as they arrive.

## run_market_worker — config-driven collection to Parquet

The full MarketWorker: TOML manifest in, grid-synchronized Parquet files out.

```
cargo run -p aetelier-connect --example run_market_worker --features parquet -- --config aetelier-connect/examples/md_worker/md_worker_binance.toml
```

Venue manifests for binance, bybit, coinbase, gateio, kraken, and okx sit beside it. Runtime: until interrupted; files land in the configured output directory.

## read_market_worker — Parquet read-back

Closes the write-read loop: reads the files a MarketWorker run produced and prints per-symbol summary statistics (row counts, best bid/ask, spread, VWAP, buy/sell flow, grid spacing).

```
cargo run -p aetelier-connect --example read_market_worker --features parquet -- --dir datasets/collected/bybit
```

Runtime: seconds. Point `--dir` at any directory a MarketWorker wrote.

## run_data_worker — config-driven raw collection

```
cargo run -p aetelier-connect --example run_data_worker -- --config aetelier-connect/examples/data_worker/data_worker_config.toml
```

Runtime: until interrupted.

## multi_sync_workers — several venues in one process

```
cargo run -p aetelier-connect --example multi_sync_workers --features parquet -- --config aetelier-connect/examples/multi_sync/multi_sync_workers.toml
```

Runtime: until interrupted; one synchronized worker per configured venue.

## capture_fixture — raw wire capture

Records raw WebSocket frames to JSONL through each venue's production protocol hooks — the tool behind the conformance fixture corpus.

```
cargo run -p aetelier-connect --example capture_fixture -- binance BTCUSDT 60 /tmp/binance_capture.jsonl
```

Runtime: as requested.

## capture_grpc — raw Yellowstone gRPC capture

Subscribes with the production request (the transaction and `blocks_meta` filters, explicit commitment, never `from_slot`) and records every raw `SubscribeUpdate` to JSONL, one line per message, with its receipt time in microseconds and the message bytes in standard base64:

```
{"t_us":<receipt µs>,"upd":"<base64 of the raw SubscribeUpdate>"}
{"t_us":<µs>,"reconnect":true}
```

The second line marks the resubscribe at tip that `--reconnect-after <seconds>` forces once. Without addresses the capture is unfiltered; `--votes` keeps vote transactions. A stream status ends the capture with that status. Needs the `grpc` feature.

```
GRPC_X_TOKEN=<token> cargo run -p aetelier-connect --example capture_grpc --features grpc -- --endpoint https://solana-yellowstone-grpc.publicnode.com:443 --seconds 60 --out /tmp/solana_capture.jsonl JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4
```

Runtime: as requested.

## private_smoke — one signed round trip on Spot Testnet

Needs the `private` feature and two environment variables: the API key, and the Ed25519 private key as PKCS#8 PEM text or a path to the PEM file, both registered on the Spot Testnet. Nothing is printed from either. The run syncs the clock, logs on, subscribes to account events, takes the account snapshot, reads the symbol's filters and last price, tests and places a LIMIT BUY inside the bid band for the smallest notional, waits for its `NEW` report, cancels it, waits for `CANCELED`, lets the remaining account events settle, compares a fresh snapshot with the event-derived balances (`account consistency`: a drift fails the run), logs out and drains. Exit code 0 means every step passed.

```
BINANCE_TESTNET_API_KEY=<key> BINANCE_TESTNET_ED25519_KEY=<pem or path> cargo run -p aetelier-connect --example private_smoke --features private -- --symbol BTCUSDT
```

Flags: `--endpoint` (default `wss://ws-api.testnet.binance.vision/ws-api/v3`), `--symbol`, `--api-key-env`, `--ed25519-key-env`, `--probe-cancel-replace`, `--signature-subscription`. Runtime: a few seconds. The run places orders, so it accepts only the Spot Testnet and Demo Mode hosts (`ws-api.testnet.binance.vision`, `demo-ws-api.binance.com`) and stops before anything else on any other endpoint.

`--probe-cancel-replace` adds two `order.cancelReplace` requests against the resting order before the cancel step: one naming an unknown cancel id, one replacing the order with a filter-valid quantity near the symbol's caps, beyond the account's balance. Each prints both halves as the venue answered them, with status and code, or the plain rejection when the venue refused before any cancel; when the second one cancels the order, the `order.cancel` step is skipped and the `CANCELED` report is awaited as usual, and a replacement that rested is canceled too.

After the first order is canceled the run places a LIMIT_MAKER BUY at the same price for twice the quantity, with the response type unset, and prints the answer shape the venue chose (`ACK orderId <id>`, or an order id with a status) beside the state of the own order that tracks it. It waits for that order's `NEW` report, which must move the own order to `Resting`, reduces the quantity to the first order's with `order.amend.keepPriority` (skipped when the symbol's `amendAllowed` is false), cancels the order and waits for `CANCELED`. When an order answer cannot be read (`OrderFailure::AcceptedUnread`), the run cancels the order, or the order list, by the id the failure carries.

Before it logs out the run reads the symbol's rules (`exchangeInfo symbol rules`), the best bid and ask (`ticker.book`), the commission rates (`account.commission`), the unfilled order count (`account.rateLimits.orders`), the last five orders (`allOrders`) and the open order lists (`openOrderLists.status`). When the symbol allows it and the bid band leaves room above the last price, it places an OCO BUY (a stop-limit above the last price, a limit maker at the first order's price), waits for the list's `listStatus` event, queries the list and cancels it; it then does the same round trip for an OTO (a working limit maker BUY, a pending limit maker SELL above the last price) and an OTOCO (the same working order, a pending limit maker SELL above and a pending stop-limit SELL below). When the symbol allows icebergs it places one LIMIT_MAKER BUY for twice the quantity with an iceberg of the first order's quantity, asks for the `RESULT` answer, fails the step unless that answer carries the same `icebergQty`, and cancels the order. When the symbol allows trailing stops it places a TAKE_PROFIT_LIMIT BUY with a trailing delta and no stop price, and cancels it. A step the symbol does not allow prints `skip`.

`--signature-subscription` runs the same steps without a logon: account events come through `userDataStream.subscribe.signature` and every signed request carries its own signature. The run ends with `userDataStream.unsubscribe` in place of `session.logout`.

## private_futures_smoke — one signed round trip on the futures test environment

Needs the `private` feature, the API key in `BINANCE_FUTURES_TESTNET_API_KEY`, and one signing key registered on the futures test environment: an Ed25519 private key as PKCS#8 PEM text or a path in `BINANCE_FUTURES_TESTNET_ED25519_KEY`, or an HMAC secret in `BINANCE_FUTURES_TESTNET_HMAC_SECRET`. The Ed25519 variable wins when both are set. Nothing is printed from any of them, and a listen key is reported by its length only.

```
BINANCE_FUTURES_TESTNET_API_KEY=<key> BINANCE_FUTURES_TESTNET_ED25519_KEY=<pem or path> cargo run -p aetelier-connect --example private_futures_smoke --features private -- --symbol BTCUSDT
```

The run syncs the clock over REST, reads the contract's rules, logs on when the key is Ed25519 (an HMAC key signs each request instead), reads the account, the balances, the positions, the account and symbol configuration, the commission rates, the leverage brackets, the mark price and the best bid and ask, opens the account-event stream and waits for it to be `Live`, takes a snapshot of the balances and positions into an account state object that every later event is applied to, then tests and places a post-only LIMIT BUY ten percent under the mark price for the smallest notional, queries it, moves it one tick down with `order.modify`, finds it among the open orders and cancels it, waiting for the order's `ORDER_TRADE_UPDATE` after the place (NEW), the modify (AMENDMENT) and the cancel (CANCELED), while a one-order state object follows it and must end `Done`. It then places a STOP_MARKET SELL by quantity twenty percent under the mark price as a conditional order, notes its `ALGO_UPDATE` events and cancels it, tries the same as a close-position order (the venue refuses one without an open position: -4509, measured 2026-12-02), stops the event stream, arms and clears the countdown cancel, reads the last own Trades, starts, extends and closes a listen key, and ends with `close all orders`: it cancels every order and conditional order on the symbol, including any the run did not place, and reads both back. Steps printed as `note` report what the venue answered without failing the run; exit code 0 means every other step passed.

Flags: `--ws-endpoint` (default `wss://testnet.binancefuture.com/ws-fapi/v1`), `--rest-base` (default `https://demo-fapi.binance.com`), `--stream-base` (default `wss://demo-fstream.binance.com/private`), `--symbol`, `--api-key-env`, `--ed25519-key-env`, `--hmac-secret-env`. The run places orders, so it accepts only the test hosts `testnet.binancefuture.com`, `demo-fapi.binance.com` and `demo-fstream.binance.com` and stops before anything else on any other endpoint. Use an account that runs nothing else on the symbol.
