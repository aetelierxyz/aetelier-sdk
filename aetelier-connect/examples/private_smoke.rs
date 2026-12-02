use std::str::FromStr;
use std::time::Duration;

use aetelier_connect::framework::private::lists::{
    ListStatus, NewOrderList, OrderListRef,
};
use aetelier_connect::framework::private::request::{
    AmendKeepPriority, CancelOrder, CancelReplace, CancelReplaceOutcome, HalfOutcome,
    HistoryQuery, NewOrder, OrderAnswer, OrderKind, OrderRef, ReplaceMode, ResponseType,
    Side, SymbolFilters, TimeInForce, dec, decimal_text,
};
use aetelier_connect::framework::private::session::{
    ApiSession, OrderFailure, Security, SessionConfig,
};
use aetelier_connect::framework::private::sign::{KeyEnv, KeyMaterial};
use aetelier_connect::framework::private::status::{
    AccountEvent, AccountState, ExecutionReport, ExecutionType, OwnOrder, OwnOrderState,
};
use rust_decimal::Decimal;
use serde_json::{Map, json};
use tokio::sync::mpsc;

const DEFAULT_ENDPOINT: &str = "wss://ws-api.testnet.binance.vision/ws-api/v3";
const DEFAULT_SYMBOL: &str = "BTCUSDT";
const DEFAULT_API_KEY_ENV: &str = "BINANCE_TESTNET_API_KEY";
const DEFAULT_ED25519_ENV: &str = "BINANCE_TESTNET_ED25519_KEY";
const TEST_HOSTS: [&str; 2] =
    ["ws-api.testnet.binance.vision", "demo-ws-api.binance.com"];
const EVENT_WAIT: Duration = Duration::from_secs(10);
const SETTLE_QUIET: Duration = Duration::from_millis(1_500);

struct Args {
    endpoint: String,
    symbol: String,
    api_key_env: String,
    ed25519_env: String,
    probe_cancel_replace: bool,
    signature_subscription: bool,
}

fn parse_args() -> Args {
    let mut args = std::env::args().skip(1);
    let mut parsed = Args {
        endpoint: DEFAULT_ENDPOINT.to_string(),
        symbol: DEFAULT_SYMBOL.to_string(),
        api_key_env: DEFAULT_API_KEY_ENV.to_string(),
        ed25519_env: DEFAULT_ED25519_ENV.to_string(),
        probe_cancel_replace: false,
        signature_subscription: false,
    };
    while let Some(flag) = args.next() {
        if flag == "--probe-cancel-replace" {
            parsed.probe_cancel_replace = true;
            continue;
        }
        if flag == "--signature-subscription" {
            parsed.signature_subscription = true;
            continue;
        }
        let value = args.next().unwrap_or_default();
        match flag.as_str() {
            "--endpoint" => parsed.endpoint = value,
            "--symbol" => parsed.symbol = value,
            "--api-key-env" => parsed.api_key_env = value,
            "--ed25519-key-env" => parsed.ed25519_env = value,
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

fn answer_text(answer: &OrderAnswer) -> String {
    match answer {
        OrderAnswer::Ack(ack) => format!("ACK orderId {}", ack.order_id),
        OrderAnswer::Report(report) => {
            format!("orderId {} status {:?}", report.order_id, report.status)
        }
    }
}

fn half_text<T>(half: &HalfOutcome<T>, success: impl Fn(&T) -> String) -> String {
    match half {
        HalfOutcome::Success(answer) => format!("SUCCESS {}", success(answer)),
        HalfOutcome::Failure(error) => format!(
            "FAILURE http {} code {}",
            error.status,
            error.code.map_or("none".to_string(), |c| c.to_string())
        ),
        HalfOutcome::NotAttempted => "NOT_ATTEMPTED".to_string(),
    }
}

fn halves_text(outcome: &CancelReplaceOutcome) -> String {
    format!(
        "cancel {}, new {}",
        half_text(&outcome.cancel, |report| format!("{:?}", report.status)),
        half_text(&outcome.new_order, answer_text)
    )
}

async fn cancel_unread(session: &ApiSession, symbol: &str, failure: &OrderFailure) {
    let OrderFailure::AcceptedUnread { client_id, error } = failure else {
        return;
    };
    let by = match error.order_id {
        Some(order_id) => OrderRef::Id(order_id),
        None => OrderRef::ClientId(client_id.clone()),
    };
    step(
        "order.cancel after an unread answer",
        session
            .cancel_order(&CancelOrder::new(symbol, by))
            .await
            .map(|report| format!("status {:?}", report.status))
            .map_err(|e| e.to_string()),
    );
}

async fn cancel_unread_list(session: &ApiSession, symbol: &str, failure: &OrderFailure) {
    let OrderFailure::AcceptedUnread { client_id, .. } = failure else {
        return;
    };
    step(
        "orderList.cancel after an unread answer",
        session
            .cancel_order_list(symbol, &OrderListRef::ClientId(client_id.clone()), None)
            .await
            .map(|report| format!("list status {:?}", report.list_order_status))
            .map_err(|e| e.to_string()),
    );
}

type Events = mpsc::Receiver<aetelier_connect::framework::private::api::ApiEvent>;

async fn wait_for_report(
    events: &mut Events,
    account: &mut AccountState,
    client_order_id: &str,
    wanted: ExecutionType,
) -> Result<ExecutionReport, String> {
    let deadline = tokio::time::Instant::now() + EVENT_WAIT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(format!("no {wanted:?} report within {EVENT_WAIT:?}"));
        }
        let event = tokio::time::timeout(remaining, events.recv())
            .await
            .map_err(|_| format!("no {wanted:?} report within {EVENT_WAIT:?}"))?
            .ok_or_else(|| "event channel closed".to_string())?;
        let Ok(parsed) = AccountEvent::parse(&event) else {
            continue;
        };
        account.apply_event(&parsed);
        if let AccountEvent::Execution(report) = parsed
            && (report.client_order_id == client_order_id
                || report.orig_client_order_id.as_deref() == Some(client_order_id))
            && report.execution_type == wanted
        {
            return Ok(report);
        }
    }
}

async fn wait_for_list(
    events: &mut Events,
    account: &mut AccountState,
    list_client_order_id: &str,
) -> Result<ListStatus, String> {
    let deadline = tokio::time::Instant::now() + EVENT_WAIT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(format!("no listStatus event within {EVENT_WAIT:?}"));
        }
        let event = tokio::time::timeout(remaining, events.recv())
            .await
            .map_err(|_| format!("no listStatus event within {EVENT_WAIT:?}"))?
            .ok_or_else(|| "event channel closed".to_string())?;
        let Ok(parsed) = AccountEvent::parse(&event) else {
            continue;
        };
        account.apply_event(&parsed);
        if let AccountEvent::ListStatus(status) = parsed
            && status.list_client_order_id == list_client_order_id
        {
            return Ok(status);
        }
    }
}

struct ListRun<'a> {
    session: &'a ApiSession,
    symbol: &'a str,
    filters: &'a SymbolFilters,
    last: Decimal,
}

async fn list_round_trip(
    run: &ListRun<'_>,
    events: &mut Events,
    account: &mut AccountState,
    name: &str,
    list: &NewOrderList,
) -> bool {
    let list_id = list.list_client_order_id.clone().unwrap_or_default();
    let place = format!("orderList.place.{name}");
    let report = match run
        .session
        .place_order_list(list, Some(run.filters), Some(run.last))
        .await
    {
        Ok(report) => report,
        Err(e) => {
            step(&place, Err(e.to_string()));
            cancel_unread_list(run.session, run.symbol, &e).await;
            return false;
        }
    };
    step(
        &place,
        Ok(format!(
            "orderListId {} {} {:?} {:?}, {} orders, {} order reports",
            report.order_list_id,
            report.contingency_type,
            report.list_status_type,
            report.list_order_status,
            report.orders.len(),
            report.order_reports.len()
        )),
    );
    let mut ok = step(
        &format!("listStatus event {name}"),
        wait_for_list(events, account, &list_id)
            .await
            .map(|status| {
                format!(
                    "{:?} {:?} reject reason {}",
                    status.list_status_type,
                    status.list_order_status,
                    status.reject_reason
                )
            }),
    );
    ok &= step(
        &format!("orderList.status {name}"),
        run.session
            .order_list_status(&OrderListRef::ClientId(list_id.clone()))
            .await
            .map(|found| {
                format!(
                    "orderListId {} {:?}",
                    found.order_list_id, found.list_order_status
                )
            })
            .map_err(|e| e.to_string()),
    );
    ok &= step(
        &format!("orderList.cancel {name}"),
        run.session
            .cancel_order_list(run.symbol, &OrderListRef::Id(report.order_list_id), None)
            .await
            .map(|done| {
                format!(
                    "{:?} {:?}, {} order reports",
                    done.list_status_type,
                    done.list_order_status,
                    done.order_reports.len()
                )
            })
            .map_err(|e| e.to_string()),
    );
    ok
}

async fn settle_events(
    events: &mut Events,
    account: &mut AccountState,
    quiet: Duration,
) -> usize {
    let mut applied = 0;
    while let Ok(Some(event)) = tokio::time::timeout(quiet, events.recv()).await {
        if let Ok(parsed) = AccountEvent::parse(&event) {
            account.apply_event(&parsed);
            applied += 1;
        }
    }
    applied
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    if !is_test_host(&args.endpoint) {
        println!(
            "FAIL  endpoint: {} is not a known test host and this run places orders",
            host_of(&args.endpoint)
        );
        std::process::exit(2);
    }
    let env = KeyEnv {
        api_key_env: args.api_key_env.clone(),
        hmac_secret_env: None,
        ed25519_key_env: Some(args.ed25519_env.clone()),
    };
    let material = match KeyMaterial::from_env(&env, |name| std::env::var(name).ok()) {
        Ok(material) => material,
        Err(why) => {
            println!("FAIL  key material: {why}");
            std::process::exit(1);
        }
    };
    println!(
        "smoke {} {} key kind {:?}",
        args.endpoint,
        args.symbol,
        material.signer.kind()
    );

    let config = SessionConfig::new(args.endpoint.clone());
    let (session, mut events) = ApiSession::connect(config, material);
    let mut states = session.state_changes();
    let mut all_ok = true;

    all_ok &= step(
        "time",
        session
            .sync_clock()
            .await
            .map(|offset| format!("clock offset {offset} ms"))
            .map_err(|e| e.to_string()),
    );
    if args.signature_subscription {
        all_ok &= step(
            "userDataStream.subscribe.signature",
            session
                .subscribe_events_signed(None)
                .await
                .map(|id| format!("subscriptionId {id}, state {:?}", session.state()))
                .map_err(|e| e.to_string()),
        );
    } else {
        all_ok &= step(
            "session.logon",
            session
                .logon()
                .await
                .map(|r| format!("authorizedSince {}", r["authorizedSince"]))
                .map_err(|e| e.to_string()),
        );
        all_ok &= step(
            "session.status",
            session
                .status()
                .await
                .map(|r| format!("apiKey present {}", !r["apiKey"].is_null()))
                .map_err(|e| e.to_string()),
        );
        all_ok &= step(
            "userDataStream.subscribe",
            session
                .subscribe_events(None)
                .await
                .map(|id| format!("subscriptionId {id}"))
                .map_err(|e| e.to_string()),
        );
    }
    let mut account = AccountState::default();
    all_ok &= step(
        "account.status",
        session
            .account_status(true)
            .await
            .map(|snapshot| {
                account.apply_snapshot(&snapshot, true);
                format!(
                    "{} assets with a balance, state {:?}",
                    snapshot.balances.len(),
                    account.kind
                )
            })
            .map_err(|e| e.to_string()),
    );
    if !all_ok {
        session.drain().await;
        std::process::exit(1);
    }

    let mut info_params = Map::new();
    info_params.insert("symbols".into(), json!([args.symbol]));
    let (filters, amend_allowed) = match session
        .call("exchangeInfo", info_params, Security::Public)
        .await
    {
        Ok(info) => {
            let symbol = info["symbols"]
                .as_array()
                .and_then(|s| s.first())
                .cloned()
                .unwrap_or_default();
            let filters = SymbolFilters::from_exchange_info(&symbol);
            let amend_allowed = symbol["amendAllowed"].as_bool().unwrap_or(false);
            step(
                "exchangeInfo",
                Ok(format!(
                    "price {:?} lot {:?} notional {:?} bid band {:?} amendAllowed {amend_allowed}",
                    filters.price.as_ref().map(|p| decimal_text(p.step)),
                    filters.lot.as_ref().map(|l| decimal_text(l.step)),
                    filters.notional.as_ref().map(|n| decimal_text(n.min)),
                    filters
                        .percent_price
                        .as_ref()
                        .map(|p| (decimal_text(p.bid_down), decimal_text(p.bid_up)))
                )),
            );
            (filters, amend_allowed)
        }
        Err(e) => {
            step("exchangeInfo", Err(e.to_string()));
            session.drain().await;
            std::process::exit(1);
        }
    };

    let mut price_params = Map::new();
    price_params.insert("symbol".into(), json!(args.symbol));
    let last = match session
        .call("ticker.price", price_params, Security::Public)
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| {
            dec(r.get("price")).ok_or_else(|| "ticker.price without price".to_string())
        }) {
        Ok(price) => {
            step("ticker.price", Ok(decimal_text(price)));
            price
        }
        Err(why) => {
            step("ticker.price", Err(why));
            session.drain().await;
            std::process::exit(1);
        }
    };

    let tick = filters
        .price
        .as_ref()
        .map(|p| p.step)
        .unwrap_or(Decimal::ZERO);
    let lot_step = filters
        .lot
        .as_ref()
        .map(|l| l.step)
        .unwrap_or(Decimal::ZERO);
    let min_qty = filters.lot.as_ref().map(|l| l.min).unwrap_or(Decimal::ZERO);
    let min_notional = filters
        .notional
        .as_ref()
        .map(|n| n.min)
        .unwrap_or(Decimal::ZERO);
    let half = Decimal::from_str("0.5").unwrap();
    let band_floor = filters
        .percent_price
        .as_ref()
        .map(|p| p.bid_down * Decimal::from_str("1.05").unwrap())
        .unwrap_or(Decimal::ZERO);
    let factor = half.max(band_floor).min(Decimal::from_str("0.95").unwrap());
    let price = floor_to(last * factor, tick);
    let needed = if price.is_zero() {
        min_qty
    } else {
        min_notional * Decimal::from_str("1.1").unwrap() / price
    };
    let quantity = ceil_to(needed.max(min_qty), lot_step);
    let client_order_id = format!("smoke{}", session.venue_time_ms() % 1_000_000_000);
    let order = NewOrder::limit(
        args.symbol.clone(),
        Side::Buy,
        quantity,
        price,
        TimeInForce::Gtc,
    )
    .with_client_order_id(client_order_id.clone());
    println!(
        "order LIMIT BUY {} {} at {} (client id {client_order_id})",
        args.symbol,
        decimal_text(quantity),
        decimal_text(price)
    );

    all_ok &= step(
        "filters",
        filters
            .check(&order, Some(last))
            .map(|_| "passed".to_string())
            .map_err(|v| v.to_string()),
    );
    all_ok &= step(
        "order.test",
        session
            .test_order(&order)
            .await
            .map(|_| "accepted".to_string())
            .map_err(|e| e.to_string()),
    );
    if !all_ok {
        session.drain().await;
        std::process::exit(1);
    }

    let placed = session
        .place_order(&order, Some(&filters), Some(last))
        .await;
    let order_id = match &placed {
        Ok(answer) => {
            step("order.place", Ok(answer_text(answer)));
            Some(answer.order_id())
        }
        Err(e) => {
            step("order.place", Err(e.to_string()));
            cancel_unread(&session, &args.symbol, e).await;
            None
        }
    };
    all_ok &= order_id.is_some();

    if order_id.is_some() {
        all_ok &= step(
            "executionReport NEW",
            wait_for_report(
                &mut events,
                &mut account,
                &client_order_id,
                ExecutionType::New,
            )
            .await
            .map(|report| format!("{:?}", report.status)),
        );
        let mut canceled_by_probe = false;
        if args.probe_cancel_replace {
            let unknown = CancelReplace {
                cancel: OrderRef::ClientId(format!("{client_order_id}x")),
                mode: ReplaceMode::StopOnFailure,
                new_order: order
                    .clone()
                    .with_client_order_id(format!("{client_order_id}r1")),
                cancel_new_client_order_id: None,
                rate_limit_mode: None,
            };
            all_ok &= step(
                "order.cancelReplace unknown cancel id",
                session
                    .cancel_replace(&unknown, Some(&filters), Some(last))
                    .await
                    .map(|outcome| halves_text(&outcome))
                    .map_err(|e| e.to_string()),
            );
            let lot_cap = filters.lot.as_ref().map(|l| l.max);
            let notional_cap = filters
                .notional
                .as_ref()
                .and_then(|n| n.max)
                .filter(|_| !price.is_zero())
                .map(|max| max / price);
            let cap = match (lot_cap, notional_cap) {
                (Some(a), Some(b)) => a.min(b),
                (a, b) => a.or(b).unwrap_or(Decimal::from(100)),
            };
            let oversized = floor_to(cap * Decimal::from_str("0.9").unwrap(), lot_step);
            let replacement_id = format!("{client_order_id}r2");
            let partial = CancelReplace {
                cancel: OrderRef::ClientId(client_order_id.clone()),
                mode: ReplaceMode::StopOnFailure,
                new_order: NewOrder::limit(
                    args.symbol.clone(),
                    Side::Buy,
                    oversized,
                    price,
                    TimeInForce::Gtc,
                )
                .with_client_order_id(replacement_id.clone()),
                cancel_new_client_order_id: None,
                rate_limit_mode: None,
            };
            match session
                .cancel_replace(&partial, Some(&filters), Some(last))
                .await
            {
                Ok(outcome) => {
                    canceled_by_probe = matches!(outcome.cancel, HalfOutcome::Success(_));
                    step(
                        "order.cancelReplace oversized new order",
                        Ok(halves_text(&outcome)),
                    );
                    if matches!(outcome.new_order, HalfOutcome::Success(_)) {
                        all_ok &= step(
                            "order.cancel replacement",
                            session
                                .cancel_order(&CancelOrder::new(
                                    args.symbol.clone(),
                                    OrderRef::ClientId(replacement_id),
                                ))
                                .await
                                .map(|report| format!("status {:?}", report.status))
                                .map_err(|e| e.to_string()),
                        );
                    }
                }
                Err(e) => {
                    step(
                        "order.cancelReplace oversized new order",
                        Ok(format!("rejected before the cancel: {e}")),
                    );
                }
            }
        }
        if !canceled_by_probe {
            all_ok &= step(
                "order.cancel",
                session
                    .cancel_order(&CancelOrder::new(
                        args.symbol.clone(),
                        OrderRef::ClientId(client_order_id.clone()),
                    ))
                    .await
                    .map(|report| format!("status {:?}", report.status))
                    .map_err(|e| e.to_string()),
            );
        }
        all_ok &= step(
            "executionReport CANCELED",
            wait_for_report(
                &mut events,
                &mut account,
                &client_order_id,
                ExecutionType::Canceled,
            )
            .await
            .map(|report| format!("{:?}", report.status)),
        );

        let maker_id = format!("{client_order_id}m");
        let mut maker = OwnOrder::intended(
            NewOrder::limit_maker(
                args.symbol.clone(),
                Side::Buy,
                quantity + quantity,
                price,
            ),
            maker_id.clone(),
        );
        maker.mark_sent();
        match session
            .place_order(&maker.intent, Some(&filters), Some(last))
            .await
        {
            Ok(answer) => {
                maker.apply_answer(&answer);
                step(
                    "order.place LIMIT_MAKER",
                    Ok(format!(
                        "{}, own order {:?}",
                        answer_text(&answer),
                        maker.state
                    )),
                );
                all_ok &= step(
                    "executionReport NEW LIMIT_MAKER",
                    wait_for_report(
                        &mut events,
                        &mut account,
                        &maker_id,
                        ExecutionType::New,
                    )
                    .await
                    .and_then(|report| {
                        maker.apply_report(&report);
                        if maker.state == OwnOrderState::Resting {
                            Ok(format!(
                                "{:?}, own order {:?}",
                                report.status, maker.state
                            ))
                        } else {
                            Err(format!("own order {:?}", maker.state))
                        }
                    }),
                );
                if amend_allowed {
                    all_ok &= step(
                        "order.amend.keepPriority",
                        session
                            .amend_keep_priority(&AmendKeepPriority {
                                symbol: args.symbol.clone(),
                                by: OrderRef::Id(answer.order_id()),
                                new_qty: quantity,
                                new_client_order_id: Some(maker_id.clone()),
                            })
                            .await
                            .map_err(|e| e.to_string())
                            .and_then(|amended| {
                                if amended.orig_qty == quantity {
                                    Ok(format!(
                                        "qty {} cumulativeQuoteQty {} status {:?}",
                                        decimal_text(amended.orig_qty),
                                        decimal_text(amended.cummulative_quote_qty),
                                        amended.status
                                    ))
                                } else {
                                    Err(format!(
                                        "qty {} after an amend to {}",
                                        decimal_text(amended.orig_qty),
                                        decimal_text(quantity)
                                    ))
                                }
                            }),
                    );
                } else {
                    step(
                        "order.amend.keepPriority",
                        Ok("skipped, the symbol has amendAllowed false".to_string()),
                    );
                }
                all_ok &= step(
                    "order.cancel LIMIT_MAKER",
                    session
                        .cancel_order(&CancelOrder::new(
                            args.symbol.clone(),
                            OrderRef::Id(answer.order_id()),
                        ))
                        .await
                        .map(|report| format!("status {:?}", report.status))
                        .map_err(|e| e.to_string()),
                );
                all_ok &= step(
                    "executionReport CANCELED LIMIT_MAKER",
                    wait_for_report(
                        &mut events,
                        &mut account,
                        &maker_id,
                        ExecutionType::Canceled,
                    )
                    .await
                    .map(|report| format!("{:?}", report.status)),
                );
            }
            Err(e) => {
                all_ok = false;
                step("order.place LIMIT_MAKER", Err(e.to_string()));
                cancel_unread(&session, &args.symbol, &e).await;
            }
        }
        all_ok &= step(
            "openOrders.status",
            session
                .open_orders(Some(&args.symbol))
                .await
                .map(|open| {
                    let ours = open
                        .iter()
                        .filter(|o| o.client_order_id == client_order_id)
                        .count();
                    format!("{} open, {ours} ours", open.len())
                })
                .map_err(|e| e.to_string()),
        );
        let settled = settle_events(&mut events, &mut account, SETTLE_QUIET).await;
        all_ok &= step(
            "account consistency",
            session
                .account_consistency(&mut account, |_| Decimal::ZERO)
                .await
                .map_err(|e| e.to_string())
                .and_then(|measured| {
                    if !measured.comparable {
                        Err(format!(
                            "not comparable: state {:?}, snapshot updateTime {:?}, derived update time {}, {settled} events settled",
                            account.kind, measured.snapshot_time, measured.derived_time
                        ))
                    } else if measured.incident {
                        let drifts: Vec<String> = measured
                            .drifts
                            .iter()
                            .map(|d| format!("{} by {}", d.asset, decimal_text(d.difference)))
                            .collect();
                        Err(format!(
                            "incident {}: {} after {settled} events, state {:?}",
                            account.incidents,
                            drifts.join(", "),
                            account.kind
                        ))
                    } else {
                        Ok(format!(
                            "{} assets compared, {} skipped, {settled} events applied, no drift",
                            measured.compared,
                            measured.skipped.len()
                        ))
                    }
                }),
        );
    }

    let rules = match session.symbol_info(&args.symbol).await {
        Ok(rules) => {
            step(
                "exchangeInfo symbol rules",
                Ok(format!(
                    "status {} base {} quote {} oco {} oto {} trailing {} max orders {:?} max algo orders {:?}",
                    rules.status,
                    rules.base_asset,
                    rules.quote_asset,
                    rules.oco_allowed,
                    rules.oto_allowed,
                    rules.trailing_stop_allowed,
                    rules.filters.max_num_orders,
                    rules.filters.max_num_algo_orders
                )),
            );
            Some(rules)
        }
        Err(e) => {
            all_ok = false;
            step("exchangeInfo symbol rules", Err(e.to_string()));
            None
        }
    };
    all_ok &= step(
        "ticker.book",
        session
            .book_ticker(&args.symbol)
            .await
            .map(|book| {
                format!(
                    "bid {} ask {} spread {}",
                    decimal_text(book.bid_price),
                    decimal_text(book.ask_price),
                    decimal_text(book.spread())
                )
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "account.commission",
        session
            .commission(&args.symbol)
            .await
            .map(|rates| {
                format!(
                    "maker {} taker {} special {} tax {} discount {}",
                    decimal_text(rates.standard.maker),
                    decimal_text(rates.standard.taker),
                    rates.special.is_some(),
                    rates.tax.is_some(),
                    rates.discount.is_some()
                )
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "account.rateLimits.orders",
        session
            .unfilled_order_count()
            .await
            .map(|counts| {
                counts
                    .iter()
                    .map(|c| {
                        format!(
                            "{} of {} per {} {}",
                            c.count, c.limit, c.interval_num, c.interval
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "allOrders",
        session
            .all_orders(
                &args.symbol,
                &HistoryQuery {
                    limit: Some(5),
                    ..HistoryQuery::default()
                },
            )
            .await
            .map(|orders| {
                format!(
                    "{} orders, last status {:?}",
                    orders.len(),
                    orders.last().map(|o| o.status.clone())
                )
            })
            .map_err(|e| e.to_string()),
    );
    all_ok &= step(
        "openOrderLists.status",
        session
            .open_order_lists()
            .await
            .map(|lists| format!("{} open", lists.len()))
            .map_err(|e| e.to_string()),
    );

    let band_ceiling = filters
        .percent_price
        .as_ref()
        .map(|p| p.bid_up * Decimal::from_str("0.95").unwrap())
        .unwrap_or(Decimal::from_str("1.15").unwrap());
    let up_factor = band_ceiling.min(Decimal::from_str("1.15").unwrap());
    let up = floor_to(last * up_factor, tick);
    let run = ListRun {
        session: &session,
        symbol: &args.symbol,
        filters: &filters,
        last,
    };
    if rules.as_ref().is_some_and(|r| r.oco_allowed) && up > last {
        let mut above = NewOrder::new(
            args.symbol.clone(),
            Side::Buy,
            OrderKind::StopLossLimit {
                price: up,
                stop_price: Some(up),
                time_in_force: TimeInForce::Gtc,
            },
        );
        above.quantity = Some(quantity);
        let above = above.with_client_order_id(format!("{client_order_id}a"));
        let below =
            NewOrder::limit_maker(args.symbol.clone(), Side::Buy, quantity, price)
                .with_client_order_id(format!("{client_order_id}b"));
        let oco = NewOrderList::oco(above, below)
            .with_list_client_order_id(format!("{client_order_id}l"));
        println!(
            "order list OCO BUY {} {}: stop limit at {}, limit maker at {}",
            args.symbol,
            decimal_text(quantity),
            decimal_text(up),
            decimal_text(price)
        );
        all_ok &= list_round_trip(&run, &mut events, &mut account, "oco", &oco).await;
    } else {
        println!(
            "skip  orderList.place.oco: not allowed on the symbol or no room in the price band"
        );
    }

    let ask_floor = filters
        .percent_price
        .as_ref()
        .map(|p| p.ask_down * Decimal::from_str("1.05").unwrap())
        .unwrap_or(Decimal::ZERO);
    let down = floor_to(
        last * ask_floor.max(Decimal::from_str("0.9").unwrap()),
        tick,
    );
    if rules.as_ref().is_some_and(|r| r.oto_allowed)
        && up > last
        && down > Decimal::ZERO
        && down < last
    {
        let working =
            NewOrder::limit_maker(args.symbol.clone(), Side::Buy, quantity, price)
                .with_client_order_id(format!("{client_order_id}w"));
        let pending =
            NewOrder::limit_maker(args.symbol.clone(), Side::Sell, quantity, up)
                .with_client_order_id(format!("{client_order_id}p"));
        let oto = NewOrderList::oto(working, pending)
            .with_list_client_order_id(format!("{client_order_id}o"));
        println!(
            "order list OTO {} {}: working limit maker BUY at {}, pending limit maker SELL at {}",
            args.symbol,
            decimal_text(quantity),
            decimal_text(price),
            decimal_text(up)
        );
        all_ok &= list_round_trip(&run, &mut events, &mut account, "oto", &oto).await;

        let working =
            NewOrder::limit_maker(args.symbol.clone(), Side::Buy, quantity, price)
                .with_client_order_id(format!("{client_order_id}c1"));
        let take = NewOrder::limit_maker(args.symbol.clone(), Side::Sell, quantity, up)
            .with_client_order_id(format!("{client_order_id}c2"));
        let mut stop = NewOrder::new(
            args.symbol.clone(),
            Side::Sell,
            OrderKind::StopLossLimit {
                price: down,
                stop_price: Some(down),
                time_in_force: TimeInForce::Gtc,
            },
        );
        stop.quantity = Some(quantity);
        let stop = stop.with_client_order_id(format!("{client_order_id}c3"));
        let otoco = NewOrderList::otoco(working, take, stop)
            .with_list_client_order_id(format!("{client_order_id}c"));
        println!(
            "order list OTOCO {} {}: working BUY at {}, pending SELL limit maker at {} and stop limit at {}",
            args.symbol,
            decimal_text(quantity),
            decimal_text(price),
            decimal_text(up),
            decimal_text(down)
        );
        all_ok &= list_round_trip(&run, &mut events, &mut account, "otoco", &otoco).await;
    } else {
        println!(
            "skip  orderList.place.oto and otoco: not allowed on the symbol or no room in the price band"
        );
    }

    if rules.as_ref().is_some_and(|r| r.iceberg_allowed) {
        let total = quantity * Decimal::from(2);
        let mut iceberg =
            NewOrder::limit_maker(args.symbol.clone(), Side::Buy, total, price)
                .with_client_order_id(format!("{client_order_id}i"));
        iceberg.iceberg_qty = Some(quantity);
        iceberg.response_type = Some(ResponseType::Result);
        println!(
            "order LIMIT_MAKER BUY {} {} at {} iceberg {}",
            args.symbol,
            decimal_text(total),
            decimal_text(price),
            decimal_text(quantity)
        );
        match session
            .place_order(&iceberg, Some(&filters), Some(last))
            .await
        {
            Ok(answer) => {
                let kept = answer.report().and_then(|report| report.iceberg_qty);
                all_ok &= step(
                    "order.place LIMIT_MAKER iceberg",
                    if kept == Some(quantity) {
                        Ok(format!(
                            "{} icebergQty {}",
                            answer_text(&answer),
                            decimal_text(quantity)
                        ))
                    } else {
                        Err(format!(
                            "{} icebergQty {:?}, sent {}",
                            answer_text(&answer),
                            kept.map(decimal_text),
                            decimal_text(quantity)
                        ))
                    },
                );
                all_ok &= step(
                    "order.cancel LIMIT_MAKER iceberg",
                    session
                        .cancel_order(&CancelOrder::new(
                            args.symbol.clone(),
                            OrderRef::Id(answer.order_id()),
                        ))
                        .await
                        .map(|report| {
                            format!(
                                "status {:?} icebergQty {:?}",
                                report.status,
                                report.iceberg_qty.map(decimal_text)
                            )
                        })
                        .map_err(|e| e.to_string()),
                );
            }
            Err(e) => {
                all_ok = false;
                step("order.place LIMIT_MAKER iceberg", Err(e.to_string()));
                cancel_unread(&session, &args.symbol, &e).await;
            }
        }
    } else {
        println!(
            "skip  order.place LIMIT_MAKER iceberg: icebergs not allowed on the symbol"
        );
    }

    let trailing_kind = OrderKind::TakeProfitLimit {
        price,
        stop_price: None,
        time_in_force: TimeInForce::Gtc,
    };
    let trailing_rule = rules
        .as_ref()
        .filter(|r| r.trailing_stop_allowed && r.takes(&trailing_kind))
        .and_then(|r| r.filters.trailing_delta);
    if let Some(rule) = trailing_rule {
        let delta = 500u32.clamp(rule.min_below, rule.max_below);
        let mut trailing = NewOrder::new(args.symbol.clone(), Side::Buy, trailing_kind);
        trailing.quantity = Some(quantity);
        trailing.trailing_delta = Some(delta);
        let trailing = trailing.with_client_order_id(format!("{client_order_id}t"));
        println!(
            "order TAKE_PROFIT_LIMIT BUY {} {} at {} trailing delta {delta}",
            args.symbol,
            decimal_text(quantity),
            decimal_text(price)
        );
        match session
            .place_order(&trailing, Some(&filters), Some(last))
            .await
        {
            Ok(answer) => {
                step("order.place trailing stop", Ok(answer_text(&answer)));
                all_ok &= step(
                    "order.cancel trailing stop",
                    session
                        .cancel_order(&CancelOrder::new(
                            args.symbol.clone(),
                            OrderRef::Id(answer.order_id()),
                        ))
                        .await
                        .map(|report| {
                            format!(
                                "status {:?} type {} stopPrice {:?}",
                                report.status, report.kind, report.stop_price
                            )
                        })
                        .map_err(|e| e.to_string()),
                );
            }
            Err(e) => {
                all_ok = false;
                step("order.place trailing stop", Err(e.to_string()));
                cancel_unread(&session, &args.symbol, &e).await;
            }
        }
    } else {
        println!("skip  order.place trailing stop: not allowed on the symbol");
    }
    settle_events(&mut events, &mut account, SETTLE_QUIET).await;

    if args.signature_subscription {
        all_ok &= step(
            "userDataStream.unsubscribe",
            session
                .unsubscribe_events(None)
                .await
                .map(|_| format!("state {:?}", session.state()))
                .map_err(|e| e.to_string()),
        );
    } else {
        all_ok &= step(
            "session.logout",
            session
                .logout()
                .await
                .map(|_| "done".to_string())
                .map_err(|e| e.to_string()),
        );
    }
    all_ok &= step("state watch", {
        let watched = *states.borrow_and_update();
        if watched == session.state() {
            Ok(format!("{watched:?}"))
        } else {
            Err(format!("watch {watched:?}, session {:?}", session.state()))
        }
    });
    let exit = session.drain().await;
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
