use std::str::FromStr;
use std::time::Duration;

use aetelier_connect::framework::private::binance_usdm::client::{
    FuturesClient, FuturesConfig, TESTNET_REST_BASE, TESTNET_WS_ENDPOINT,
};
use aetelier_connect::framework::private::binance_usdm::events::{
    FuturesEvent, FuturesExecutionType,
};
use aetelier_connect::framework::private::binance_usdm::order::{
    AlgoKind, AlgoOrder, AlgoRef, AlgoSize, AlgoStatus, FuturesOrder, ModifyOrder,
};
use aetelier_connect::framework::private::binance_usdm::own_order::FuturesOwnOrder;
use aetelier_connect::framework::private::binance_usdm::state::FuturesAccountState;
use aetelier_connect::framework::private::binance_usdm::stream::{
    StreamState, TESTNET_STREAM_BASE,
};
use aetelier_connect::framework::private::request::{
    HistoryQuery, OrderRef, Side, decimal_text,
};
use aetelier_connect::framework::private::session::OrderFailure;
use aetelier_connect::framework::private::sign::{KeyEnv, KeyKind, KeyMaterial};
use rust_decimal::Decimal;
use tokio::sync::mpsc;

const DEFAULT_SYMBOL: &str = "BTCUSDT";
const DEFAULT_API_KEY_ENV: &str = "BINANCE_FUTURES_TESTNET_API_KEY";
const DEFAULT_ED25519_ENV: &str = "BINANCE_FUTURES_TESTNET_ED25519_KEY";
const DEFAULT_HMAC_ENV: &str = "BINANCE_FUTURES_TESTNET_HMAC_SECRET";
const COUNTDOWN_MS: u64 = 120_000;
const EVENT_WAIT: Duration = Duration::from_secs(10);
const TEST_HOSTS: [&str; 3] = [
    "testnet.binancefuture.com",
    "demo-fapi.binance.com",
    "demo-fstream.binance.com",
];

struct Args {
    ws_endpoint: String,
    rest_base: String,
    stream_base: String,
    symbol: String,
    api_key_env: String,
    ed25519_env: String,
    hmac_env: String,
}

fn parse_args() -> Args {
    let mut args = std::env::args().skip(1);
    let mut parsed = Args {
        ws_endpoint: TESTNET_WS_ENDPOINT.to_string(),
        rest_base: TESTNET_REST_BASE.to_string(),
        stream_base: TESTNET_STREAM_BASE.to_string(),
        symbol: DEFAULT_SYMBOL.to_string(),
        api_key_env: DEFAULT_API_KEY_ENV.to_string(),
        ed25519_env: DEFAULT_ED25519_ENV.to_string(),
        hmac_env: DEFAULT_HMAC_ENV.to_string(),
    };
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_default();
        match flag.as_str() {
            "--ws-endpoint" => parsed.ws_endpoint = value,
            "--rest-base" => parsed.rest_base = value,
            "--stream-base" => parsed.stream_base = value,
            "--symbol" => parsed.symbol = value,
            "--api-key-env" => parsed.api_key_env = value,
            "--ed25519-key-env" => parsed.ed25519_env = value,
            "--hmac-secret-env" => parsed.hmac_env = value,
            other => {
                eprintln!("unknown flag {other}");
                std::process::exit(2);
            }
        }
    }
    parsed
}

fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    host.split(':').next().unwrap_or(host)
}

fn is_test_host(url: &str) -> bool {
    let host = host_of(url);
    TEST_HOSTS
        .iter()
        .any(|known| known.eq_ignore_ascii_case(host))
}

fn step(name: &str, outcome: Result<String, String>) -> bool {
    match outcome {
        Ok(detail) => {
            println!("ok    {name}: {detail}");
            true
        }
        Err(why) => {
            println!("FAIL  {name}: {why}");
            false
        }
    }
}

fn note(name: &str, outcome: Result<String, String>) {
    match outcome {
        Ok(detail) => println!("ok    {name}: {detail}"),
        Err(why) => println!("note  {name}: {why}"),
    }
}

fn set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| !value.is_empty())
}

fn text(value: Option<Decimal>) -> String {
    value.map_or("none".to_string(), decimal_text)
}

fn done(outcome: &Result<(), OrderFailure>) -> String {
    match outcome {
        Ok(()) => "done".to_string(),
        Err(failure) => failure.to_string(),
    }
}

fn left<T>(outcome: &Result<Vec<T>, OrderFailure>) -> String {
    match outcome {
        Ok(open) => open.len().to_string(),
        Err(failure) => format!("unread ({failure})"),
    }
}

struct Feed {
    events: mpsc::Receiver<FuturesEvent>,
    account: FuturesAccountState,
    own: Option<FuturesOwnOrder>,
}

fn own_text(feed: &Feed) -> String {
    feed.own
        .as_ref()
        .map_or("not tracked".to_string(), |own| format!("{:?}", own.state))
}

async fn wait_for_event(
    feed: &mut Feed,
    what: &str,
    wanted: impl Fn(&FuturesEvent) -> bool,
) -> Result<FuturesEvent, String> {
    let deadline = tokio::time::Instant::now() + EVENT_WAIT;
    loop {
        let event = match tokio::time::timeout_at(deadline, feed.events.recv()).await {
            Ok(Some(event)) => event,
            Ok(None) => return Err("the event stream ended".to_string()),
            Err(_) => return Err(format!("no {what} within {EVENT_WAIT:?}")),
        };
        feed.account.apply_event(&event);
        if let Some(own) = feed.own.as_mut() {
            own.apply_event(&event);
        }
        if wanted(&event) {
            return Ok(event);
        }
        if let FuturesEvent::Unread { name, error } = event {
            return Err(format!("{name} could not be read: {error}"));
        }
    }
}

async fn order_event(
    feed: &mut Feed,
    client_id: &str,
    execution: FuturesExecutionType,
) -> Result<String, String> {
    let what = format!("ORDER_TRADE_UPDATE {execution:?}");
    let found = wait_for_event(feed, &what, |event| {
        matches!(event, FuturesEvent::Order(update)
            if update.client_order_id == client_id && update.execution_type == execution)
    })
    .await?;
    match found {
        FuturesEvent::Order(update) => Ok(format!(
            "status {:?} price {} filled {}",
            update.status,
            decimal_text(update.price),
            decimal_text(update.filled_qty)
        )),
        _ => Err("another event".to_string()),
    }
}

async fn algo_event(
    feed: &mut Feed,
    client_id: &str,
    status: AlgoStatus,
) -> Result<String, String> {
    let what = format!("ALGO_UPDATE {status:?}");
    let found = wait_for_event(feed, &what, |event| {
        matches!(event, FuturesEvent::Algo(update)
            if update.client_algo_id == client_id && update.status == status)
    })
    .await?;
    match found {
        FuturesEvent::Algo(update) => Ok(format!(
            "status {:?} trigger {}",
            update.status,
            text(update.trigger_price)
        )),
        _ => Err("another event".to_string()),
    }
}

async fn algo_round_trip(
    client: &FuturesClient,
    feed: &mut Feed,
    live: bool,
    symbol: &str,
    order: &AlgoOrder,
    label: &str,
) {
    let client_id = order.client_algo_id.clone().unwrap_or_default();
    let placed = match client.place_algo_order(order).await {
        Ok(placed) => placed,
        Err(e) => {
            note(&format!("algoOrder.place {label}"), Err(e.to_string()));
            return;
        }
    };
    note(
        &format!("algoOrder.place {label}"),
        Ok(format!(
            "algoId {} status {:?}",
            placed.algo_id, placed.status
        )),
    );
    if live {
        note(
            &format!("ALGO_UPDATE NEW {label}"),
            algo_event(feed, &client_id, AlgoStatus::New).await,
        );
    }
    note(
        &format!("GET openAlgoOrders {label}"),
        client
            .open_algo_orders(Some(symbol))
            .await
            .map(|open| format!("{} open", open.len()))
            .map_err(|e| e.to_string()),
    );
    note(
        &format!("algoOrder.cancel {label}"),
        client
            .cancel_algo_order(&AlgoRef::Id(placed.algo_id))
            .await
            .map(|gone| format!("code {:?} msg {:?}", gone.code, gone.msg))
            .map_err(|e| e.to_string()),
    );
    if live {
        note(
            &format!("ALGO_UPDATE CANCELED {label}"),
            algo_event(feed, &client_id, AlgoStatus::Canceled).await,
        );
    }
}

fn floor_to(value: Decimal, step: Decimal) -> Decimal {
    if step.is_zero() {
        return value;
    }
    (value / step).floor() * step
}

fn ceil_to(value: Decimal, step: Decimal) -> Decimal {
    if step.is_zero() {
        return value;
    }
    (value / step).ceil() * step
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    for endpoint in [&args.ws_endpoint, &args.rest_base, &args.stream_base] {
        if !is_test_host(endpoint) {
            println!(
                "FAIL  endpoint: {} is not a known test host and this run places orders",
                host_of(endpoint)
            );
            std::process::exit(2);
        }
    }
    let env = KeyEnv {
        api_key_env: args.api_key_env.clone(),
        hmac_secret_env: (!set(&args.ed25519_env)).then(|| args.hmac_env.clone()),
        ed25519_key_env: set(&args.ed25519_env).then(|| args.ed25519_env.clone()),
    };
    let material = match KeyMaterial::from_env(&env, |name| std::env::var(name).ok()) {
        Ok(material) => material,
        Err(why) => {
            println!("FAIL  key material: {why}");
            std::process::exit(1);
        }
    };
    let key_kind = material.signer.kind();
    println!(
        "smoke {} {} {} {} key kind {key_kind:?}",
        args.ws_endpoint, args.rest_base, args.stream_base, args.symbol
    );
    let config = FuturesConfig::new(
        args.ws_endpoint.clone(),
        args.rest_base.clone(),
        args.stream_base.clone(),
    );
    let client = match FuturesClient::connect(config, material) {
        Ok(client) => client,
        Err(why) => {
            println!("FAIL  connect: {why}");
            std::process::exit(1);
        }
    };
    let run_id = format!("fsm{}", client.venue_time_ms() % 1_000_000_000);
    let symbol = args.symbol.as_str();
    let mut all_ok = true;

    all_ok &= step(
        "GET time",
        client
            .sync_clock()
            .await
            .map(|offset| format!("clock offset {offset} ms"))
            .map_err(|e| e.to_string()),
    );
    let rules = match client.symbol(symbol).await {
        Ok(rules) => {
            step(
                "GET exchangeInfo",
                Ok(format!(
                    "status {} contract {:?} margin asset {:?} tick {} lot {} min notional {} band {:?} max orders {:?} max algo orders {:?}",
                    rules.status,
                    rules.contract_type,
                    rules.margin_asset,
                    text(rules.filters.price.as_ref().map(|p| p.step)),
                    text(rules.filters.lot.as_ref().map(|l| l.step)),
                    text(rules.filters.min_notional),
                    rules
                        .filters
                        .percent_price
                        .map(|p| (decimal_text(p.down), decimal_text(p.up))),
                    rules.filters.max_num_orders,
                    rules.filters.max_num_algo_orders
                )),
            );
            rules
        }
        Err(e) => {
            step("GET exchangeInfo", Err(e.to_string()));
            client.drain().await;
            std::process::exit(1);
        }
    };
    if key_kind == KeyKind::Ed25519 {
        all_ok &= step(
            "session.logon",
            client
                .logon()
                .await
                .map(|r| format!("authorizedSince {}", r["authorizedSince"]))
                .map_err(|e| e.to_string()),
        );
    } else {
        println!("skip  session.logon: an HMAC key signs each request");
    }
    all_ok &= step(
        "v2/account.status",
        client
            .account()
            .await
            .map(|account| {
                format!(
                    "wallet {} margin {} available {} assets {} positions {}",
                    decimal_text(account.total_wallet_balance),
                    decimal_text(account.total_margin_balance),
                    decimal_text(account.available_balance),
                    account.assets.len(),
                    account.positions.len()
                )
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "v2/account.balance",
        client
            .balances()
            .await
            .map(|balances| {
                let funded = balances.iter().filter(|b| !b.balance.is_zero()).count();
                format!("{} assets, {funded} funded", balances.len())
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "v2/account.position",
        client
            .positions(Some(symbol))
            .await
            .map(|positions| {
                let open = positions.iter().filter(|p| !p.is_flat()).count();
                format!("{} rows, {open} open", positions.len())
            })
            .map_err(|e| e.to_string()),
    );
    note(
        "GET accountConfig",
        client
            .account_config()
            .await
            .map(|config| {
                format!(
                    "canTrade {} dualSidePosition {} multiAssetsMargin {}",
                    config.can_trade,
                    config.dual_side_position,
                    config.multi_assets_margin
                )
            })
            .map_err(|e| e.to_string()),
    );
    note(
        "GET symbolConfig",
        client
            .symbol_config(Some(symbol))
            .await
            .map(|configs| {
                configs.first().map_or("no row".to_string(), |c| {
                    format!("marginType {} leverage {}", c.margin_type, c.leverage)
                })
            })
            .map_err(|e| e.to_string()),
    );
    note(
        "GET commissionRate",
        client
            .commission_rate(symbol)
            .await
            .map(|rates| {
                format!(
                    "maker {} taker {} rpi {}",
                    decimal_text(rates.maker),
                    decimal_text(rates.taker),
                    text(rates.rpi)
                )
            })
            .map_err(|e| e.to_string()),
    );
    note(
        "GET leverageBracket",
        client
            .leverage_brackets(Some(symbol))
            .await
            .map(|brackets| {
                brackets.first().map_or("no row".to_string(), |b| {
                    format!(
                        "{} brackets, max leverage {:?}",
                        b.brackets.len(),
                        b.max_leverage()
                    )
                })
            })
            .map_err(|e| e.to_string()),
    );
    let mark = match client.mark_price(symbol).await {
        Ok(mark) => {
            step(
                "GET premiumIndex",
                Ok(format!(
                    "mark {} index {}",
                    decimal_text(mark.mark_price),
                    text(mark.index_price)
                )),
            );
            mark.mark_price
        }
        Err(e) => {
            step("GET premiumIndex", Err(e.to_string()));
            client.drain().await;
            std::process::exit(1);
        }
    };
    all_ok &= step(
        "ticker.book",
        client
            .book_ticker(symbol)
            .await
            .map(|book| {
                format!(
                    "bid {} ask {}",
                    decimal_text(book.bid_price),
                    decimal_text(book.ask_price)
                )
            })
            .map_err(|e| e.to_string()),
    );

    let (stream, events) = client.subscribe_events();
    let mut feed = Feed {
        events,
        account: FuturesAccountState::default(),
        own: None,
    };
    let mut stream_states = stream.state_changes();
    let live = tokio::time::timeout(
        EVENT_WAIT,
        stream_states.wait_for(|state| *state == StreamState::Live),
    )
    .await
    .is_ok_and(|reached| reached.is_ok());
    all_ok &= step(
        "event stream",
        if live {
            Ok("Live".to_string())
        } else {
            Err(format!(
                "not Live within {EVENT_WAIT:?}, state {:?}, last loss {:?}",
                stream.state(),
                stream.last_loss()
            ))
        },
    );

    all_ok &= step(
        "account state",
        match (client.balances().await, client.positions(None).await) {
            (Ok(balances), Ok(positions)) => {
                feed.account
                    .apply_snapshot(&balances, &positions, stream.is_live());
                Ok(format!(
                    "{:?} from a snapshot of {} balances and {} positions",
                    feed.account.kind,
                    feed.account.balances.len(),
                    feed.account.positions.len()
                ))
            }
            (Err(e), _) | (_, Err(e)) => Err(e.to_string()),
        },
    );

    let filters = &rules.filters;
    let below = mark * Decimal::from_str("0.9").unwrap();
    let price = filters
        .price
        .as_ref()
        .map(|rule| floor_to(below, rule.step))
        .unwrap_or(below);
    let min_notional = filters.min_notional.unwrap_or(Decimal::ZERO);
    let needed = if price.is_zero() {
        Decimal::ZERO
    } else {
        min_notional * Decimal::from_str("1.1").unwrap() / price
    };
    let quantity = filters
        .lot
        .as_ref()
        .map(|rule| ceil_to(needed, rule.step).max(rule.min))
        .unwrap_or(needed);
    let order_id = format!("{run_id}o");
    let order = FuturesOrder::post_only(symbol, Side::Buy, quantity, price)
        .with_client_order_id(order_id.clone());
    println!(
        "order LIMIT GTX BUY {symbol} {} at {} (client id {order_id})",
        decimal_text(quantity),
        decimal_text(price)
    );
    all_ok &= step(
        "filters",
        filters
            .check(&order, Some(mark))
            .map(|_| "passed".to_string())
            .map_err(|v| v.to_string()),
    );
    note(
        "POST order/test",
        client
            .test_order(&order)
            .await
            .map(|_| "accepted".to_string())
            .map_err(|e| e.to_string()),
    );
    if !all_ok {
        client.drain().await;
        println!("RESULT failure");
        std::process::exit(1);
    }

    let mut own = FuturesOwnOrder::intended(order.clone(), order_id.clone());
    own.mark_sent();
    match client.place_order(&order, Some(filters), Some(mark)).await {
        Ok(placed) => {
            own.apply_report(&placed);
            feed.own = Some(own);
            step(
                "order.place",
                Ok(format!(
                    "orderId {} status {:?} timeInForce {:?}, own order {}",
                    placed.order_id,
                    placed.status,
                    placed.time_in_force,
                    own_text(&feed)
                )),
            );
            let by = OrderRef::Id(placed.order_id);
            if live {
                all_ok &= step(
                    "ORDER_TRADE_UPDATE NEW",
                    order_event(&mut feed, &order_id, FuturesExecutionType::New).await,
                );
            }
            all_ok &= step(
                "order.status",
                client
                    .order_status(symbol, &by)
                    .await
                    .map(|found| {
                        format!(
                            "status {:?} executed {} avgPrice {}",
                            found.status,
                            decimal_text(found.executed_qty),
                            text(found.avg_price)
                        )
                    })
                    .map_err(|e| e.to_string()),
            );
            let lower = filters
                .price
                .as_ref()
                .map(|rule| floor_to(price - rule.step, rule.step))
                .unwrap_or(price);
            all_ok &= step(
                "order.modify",
                client
                    .modify_order(&ModifyOrder {
                        symbol: symbol.to_string(),
                        by: by.clone(),
                        side: Side::Buy,
                        quantity,
                        price: lower,
                    })
                    .await
                    .map(|modified| {
                        format!(
                            "price {} status {:?}",
                            decimal_text(modified.price),
                            modified.status
                        )
                    })
                    .map_err(|e| e.to_string()),
            );
            if live {
                all_ok &= step(
                    "ORDER_TRADE_UPDATE AMENDMENT",
                    order_event(&mut feed, &order_id, FuturesExecutionType::Amendment)
                        .await,
                );
            }
            all_ok &= step(
                "GET openOrders",
                client
                    .open_orders(Some(symbol))
                    .await
                    .map(|open| {
                        let ours = open
                            .iter()
                            .filter(|o| o.client_order_id == order_id)
                            .count();
                        format!("{} open, {ours} ours", open.len())
                    })
                    .map_err(|e| e.to_string()),
            );
            all_ok &= step(
                "order.cancel",
                match client.cancel_order(symbol, &by).await {
                    Ok(canceled) => {
                        if let Some(own) = feed.own.as_mut() {
                            own.apply_report(&canceled);
                        }
                        Ok(format!("status {:?}", canceled.status))
                    }
                    Err(e) => Err(e.to_string()),
                },
            );
            if live {
                all_ok &= step(
                    "ORDER_TRADE_UPDATE CANCELED",
                    order_event(&mut feed, &order_id, FuturesExecutionType::Canceled)
                        .await,
                );
            }
            all_ok &= step(
                "own order",
                match feed.own.as_ref() {
                    Some(own) if own.is_terminal() => Ok(format!(
                        "{:?} status {:?} price {} filled {}",
                        own.state,
                        own.status,
                        text(own.price),
                        decimal_text(own.filled_qty)
                    )),
                    _ => Err(own_text(&feed)),
                },
            );
        }
        Err(e) => {
            all_ok = false;
            step("order.place", Err(e.to_string()));
        }
    }

    let trigger = filters
        .price
        .as_ref()
        .map(|rule| floor_to(mark * Decimal::from_str("0.8").unwrap(), rule.step))
        .unwrap_or(mark);
    let sized = AlgoOrder::new(
        symbol,
        Side::Sell,
        AlgoKind::StopMarket {
            trigger_price: trigger,
        },
        AlgoSize::Quantity(quantity),
    )
    .on_mark_price()
    .with_client_algo_id(format!("{run_id}q"));
    println!(
        "conditional STOP_MARKET SELL {symbol} {} trigger {} on the mark price (client id {run_id}q)",
        decimal_text(quantity),
        decimal_text(trigger)
    );
    algo_round_trip(&client, &mut feed, live, symbol, &sized, "quantity").await;
    let closing = AlgoOrder::new(
        symbol,
        Side::Sell,
        AlgoKind::StopMarket {
            trigger_price: trigger,
        },
        AlgoSize::ClosePosition,
    )
    .on_mark_price()
    .with_client_algo_id(format!("{run_id}s"));
    println!(
        "conditional STOP_MARKET SELL close-position {symbol} trigger {} on the mark price (client id {run_id}s)",
        decimal_text(trigger)
    );
    algo_round_trip(&client, &mut feed, live, symbol, &closing, "close-position").await;

    note(
        "POST countdownCancelAll",
        client
            .countdown_cancel(symbol, COUNTDOWN_MS)
            .await
            .map(|armed| format!("countdown {} ms", armed.countdown_ms))
            .map_err(|e| e.to_string()),
    );
    note(
        "POST countdownCancelAll 0",
        client
            .countdown_cancel(symbol, 0)
            .await
            .map(|cleared| format!("countdown {} ms", cleared.countdown_ms))
            .map_err(|e| e.to_string()),
    );
    note(
        "GET userTrades",
        client
            .user_trades(
                symbol,
                None,
                &HistoryQuery {
                    limit: Some(5),
                    ..HistoryQuery::default()
                },
            )
            .await
            .map(|trades| format!("{} trades", trades.len()))
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "account state at the end",
        if feed.account.is_live() == live {
            Ok(format!(
                "{:?}, {} open positions, {} events not applied",
                feed.account.kind,
                feed.account.open_positions().count(),
                feed.account.unapplied_events
            ))
        } else {
            Err(format!("{:?}", feed.account.kind))
        },
    );
    let losses = stream.losses();
    stream.stop().await;
    println!("ok    event stream stop: {losses} losses of coverage during the run");
    note(
        "userDataStream.start",
        client
            .start_user_stream()
            .await
            .map(|key| format!("listen key of {} characters", key.len()))
            .map_err(|e| e.to_string()),
    );
    note(
        "userDataStream.ping",
        client
            .keepalive_user_stream()
            .await
            .map(|key| format!("listen key of {} characters", key.len()))
            .map_err(|e| e.to_string()),
    );
    note(
        "userDataStream.stop",
        client
            .close_user_stream()
            .await
            .map(|_| "closed".to_string())
            .map_err(|e| e.to_string()),
    );
    let swept = client.close_all_orders(symbol).await;
    all_ok &= step(
        "close all orders",
        if swept.is_clean() {
            Ok(format!("clean after {} attempt(s)", swept.attempts))
        } else {
            Err(format!(
                "not clean after {} attempt(s): cancel {}, conditional cancel {}, open orders {}, open conditional orders {}",
                swept.attempts,
                done(&swept.orders),
                done(&swept.algo_orders),
                left(&swept.remaining),
                left(&swept.remaining_algo)
            ))
        },
    );
    let (ws_budget, rest_budget) = client.budgets();
    println!(
        "budget ws {:?} rest {:?}",
        ws_budget
            .iter()
            .map(|w| (w.used, w.limit))
            .collect::<Vec<_>>(),
        rest_budget
            .iter()
            .map(|w| (w.used, w.limit))
            .collect::<Vec<_>>()
    );
    let exit = client.drain().await;
    println!("drain {exit}");
    println!(
        "{}",
        if all_ok {
            "RESULT success"
        } else {
            "RESULT failure"
        }
    );
    std::process::exit(if all_ok { 0 } else { 1 });
}
