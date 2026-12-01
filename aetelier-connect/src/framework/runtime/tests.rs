fn funding_event(pair: &TradingPair) -> DomainEvent {
    DomainEvent::FundingRate(aetelier_types::funding::FundingRate {
        funding_rate_ts_us: 1,
        local_funding_ts_us: 1,
        recv_seq: 1,
        conn_epoch_us: 0,
        pair: pair.clone(),
        funding_rate: "0.0001".parse().unwrap(),
        premium: None,
        interval_hours: 1,
        next_funding_ts_us: 0,
        exchange: "binance".to_string(),
    })
}

fn oi_event(pair: &TradingPair) -> DomainEvent {
    DomainEvent::OpenInterest(aetelier_types::open_interest::OpenInterest {
        open_interest_ts_us: 1,
        local_oi_ts_us: 1,
        recv_seq: 1,
        conn_epoch_us: 0,
        pair: pair.clone(),
        open_interest: "10".parse().unwrap(),
        open_interest_value: None,
        mark_px: None,
        exchange: "binance".to_string(),
    })
}

fn cadence_runtime(
    feeds: SharedFeedSet,
    cadences: Vec<(FeedDatatype, Duration)>,
) -> SourceRuntime {
    SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    )
    .with_feeds(feeds)
    .with_datatype_cadence(cadences)
}

fn feed_state(feeds: &SharedFeedSet, pair: &TradingPair, dt: FeedDatatype) -> FeedState {
    feeds
        .lock()
        .unwrap()
        .snapshot()
        .into_iter()
        .find(|f| f.instrument == pair.to_canonical() && f.datatype == dt)
        .expect("feed present")
        .state
}

fn live_feed_set(pair: &TradingPair) -> SharedFeedSet {
    let mut set = FeedSet::new(vec![
        Feed::new(Exchange::Binance, pair.clone(), FeedDatatype::FundingRates),
        Feed::new(Exchange::Binance, pair.clone(), FeedDatatype::OpenInterest),
    ]);
    set.mark_all_subscribing();
    set.into_shared()
}

#[tokio::test]
async fn a_silent_declared_datatype_goes_stale_while_its_sibling_streams() {
    let pair = TradingPair::new("BTC", "USDT");
    let feeds = live_feed_set(&pair);
    let mut runtime = cadence_runtime(
        feeds.clone(),
        vec![
            (FeedDatatype::FundingRates, Duration::from_millis(20)),
            (FeedDatatype::OpenInterest, Duration::from_millis(20)),
        ],
    );

    let (out_tx, mut out_rx) = mpsc::channel(8);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let (_seed_tx, mut _seed_rx) = mpsc::channel::<SeedResult>(1);
    let mut in_flight = 0usize;
    let seeder: Option<Arc<dyn RestSnapshot>> = None;

    runtime
        .handle_event(
            funding_event(&pair),
            &out_tx,
            &seeder,
            &_seed_tx,
            &mut in_flight,
        )
        .await
        .unwrap();
    runtime
        .handle_event(oi_event(&pair), &out_tx, &seeder, &_seed_tx, &mut in_flight)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime
        .handle_event(oi_event(&pair), &out_tx, &seeder, &_seed_tx, &mut in_flight)
        .await
        .unwrap();
    runtime.sweep_stale_datatypes();

    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::FundingRates),
        FeedState::Stale,
        "the silent datatype is marked"
    );
    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::OpenInterest),
        FeedState::Live,
        "its streaming sibling on the same socket is untouched"
    );
}

#[tokio::test]
async fn a_datatype_without_a_declared_cadence_is_never_marked_stale() {
    let pair = TradingPair::new("BTC", "USDT");
    let feeds = live_feed_set(&pair);
    let mut runtime = cadence_runtime(feeds.clone(), Vec::new());

    let (out_tx, mut out_rx) = mpsc::channel(8);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let (_seed_tx, mut _seed_rx) = mpsc::channel::<SeedResult>(1);
    let mut in_flight = 0usize;
    let seeder: Option<Arc<dyn RestSnapshot>> = None;

    runtime
        .handle_event(
            funding_event(&pair),
            &out_tx,
            &seeder,
            &_seed_tx,
            &mut in_flight,
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime.sweep_stale_datatypes();

    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::FundingRates),
        FeedState::Live,
        "silence is not evidence where the venue guarantees nothing"
    );
}

#[tokio::test]
async fn a_declared_datatype_inside_its_envelope_is_not_marked() {
    let pair = TradingPair::new("BTC", "USDT");
    let feeds = live_feed_set(&pair);
    let mut runtime = cadence_runtime(
        feeds.clone(),
        vec![(FeedDatatype::FundingRates, Duration::from_secs(3600))],
    );

    let (out_tx, mut out_rx) = mpsc::channel(8);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let (_seed_tx, mut _seed_rx) = mpsc::channel::<SeedResult>(1);
    let mut in_flight = 0usize;
    let seeder: Option<Arc<dyn RestSnapshot>> = None;

    runtime
        .handle_event(
            funding_event(&pair),
            &out_tx,
            &seeder,
            &_seed_tx,
            &mut in_flight,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    runtime.sweep_stale_datatypes();

    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::FundingRates),
        FeedState::Live
    );
}
use super::*;
use crate::clients::wss::WssDecoder;
use crate::framework::feed::{Feed, FeedDatatype, FeedSet, FeedState};
use crate::framework::model::{SeqPredicate, SnapshotSource};
use crate::sources::binance::decoder::BinanceDecoder;
use crate::sources::binance::events::BinanceWssEvent;
use crate::sources::binance::responses::orderbooks::BinanceDepthSnapshot;
use aetelier_types::exchanges::Exchange;
use aetelier_types::orderbooks::{OrderbookDelta, f64_to_decimal};
use aetelier_types::trades::TradeSide;

const WS_FRAMES: &str =
    include_str!("../../../datasets/binance/btcusdt_depth_trade.jsonl");
const REST_SNAPSHOT: &str =
    include_str!("../../../datasets/binance/btcusdt_rest_snapshot.json");

fn binance_model() -> ReconstructionModel {
    ReconstructionModel::SeqDelta {
        predicate: SeqPredicate::RangeInclusive,
        source: SnapshotSource::RestSnapshot,
    }
}

/// A `RestSnapshot` failing its first `fails` fetches, then serving
/// `snapshot` — exercises the failed-fetch retry ladder.
struct FlakySeeder {
    fails: std::sync::Mutex<u32>,
    snapshot: NormalizedDelta,
}

#[async_trait::async_trait]
impl RestSnapshot for FlakySeeder {
    async fn fetch_snapshot(
        &self,
        _symbol: &str,
    ) -> Result<NormalizedDelta, ExchangeError> {
        let mut left = self.fails.lock().unwrap();
        if *left > 0 {
            *left -= 1;
            return Err(ExchangeError::IoError(std::io::Error::other(
                "seed endpoint down",
            )));
        }
        Ok(self.snapshot.clone())
    }
}

/// A `RestSnapshot` serving each queued snapshot once, then erroring —
/// lets a test pin a feed in `Resubscribing` by exhausting the seeder.
struct OnceSeeder(std::sync::Mutex<VecDeque<NormalizedDelta>>);

#[async_trait::async_trait]
impl RestSnapshot for OnceSeeder {
    async fn fetch_snapshot(
        &self,
        _symbol: &str,
    ) -> Result<NormalizedDelta, ExchangeError> {
        self.0.lock().unwrap().pop_front().ok_or_else(|| {
            ExchangeError::IoError(std::io::Error::other("seeder exhausted"))
        })
    }
}

/// A `RestSnapshot` returning a per-symbol snapshot from a map.
struct MapSeeder(HashMap<String, NormalizedDelta>);

#[async_trait::async_trait]
impl RestSnapshot for MapSeeder {
    async fn fetch_snapshot(
        &self,
        symbol: &str,
    ) -> Result<NormalizedDelta, ExchangeError> {
        self.0
            .get(symbol)
            .cloned()
            .ok_or_else(|| ExchangeError::IoError(std::io::Error::other("no snapshot")))
    }
}

fn nd(
    symbol: &str,
    bids: Vec<(&str, &str)>,
    asks: Vec<(&str, &str)>,
    update_id: u64,
    sequence: u64,
    is_snapshot: bool,
) -> NormalizedDelta {
    NormalizedDelta {
        symbol: symbol.into(),
        bids: bids
            .iter()
            .map(|(p, s)| (p.to_string(), s.to_string()))
            .collect(),
        asks: asks
            .iter()
            .map(|(p, s)| (p.to_string(), s.to_string()))
            .collect(),
        update_id,
        sequence,
        source_orderbook_ts_us: 0,
        local_orderbook_ts_us: 0,
        source_orderbook_rtt_us: 0,
        checksum: None,
        orders: Vec::new(),
        is_snapshot,
    }
}

#[tokio::test]
async fn runtime_reconstructs_real_capture_to_the_parity_book() {
    let snap: BinanceDepthSnapshot = serde_json::from_str(REST_SNAPSHOT).unwrap();
    let snap_id = snap.last_update_id;
    let seed_delta = snap.to_normalized("BTCUSDT");
    let pair = TradingPair::new("BTC", "USDT");

    let mut expected = OrderbookDelta::new(pair.clone());
    expected.process(&seed_delta).unwrap();

    let (ev_tx, ev_rx) = mpsc::channel(8192);
    let (out_tx, mut out_rx) = mpsc::channel(8192);
    let (_sd_tx, sd_rx) = watch::channel(false);

    let mut trade_events = 0usize;
    for line in WS_FRAMES.lines() {
        match BinanceDecoder::decode(line.trim()).unwrap() {
            Some(BinanceWssEvent::DepthUpdate(u)) => {
                if u.last_update_id > snap_id {
                    expected.process(&u.to_normalized()).unwrap();
                }
                ev_tx
                    .send(DomainEvent::Book(u.to_normalized()))
                    .await
                    .unwrap();
            }
            Some(BinanceWssEvent::TradeData(t)) => {
                ev_tx
                    .send(DomainEvent::Trade {
                        trade: Trade {
                            source_trade_ts_us: t.trade_time,
                            local_trade_ts_us: 0,
                            source_trade_rtt_us: 0,
                            pair: pair.clone(),
                            side: TradeSide::Buy,
                            amount: f64_to_decimal(t.quantity.parse().unwrap_or(0.0)),
                            price: f64_to_decimal(t.price.parse().unwrap_or(0.0)),
                            exchange: "binance".into(),
                            id: t.trade_id.to_string(),
                            origin: Default::default(),
                        },
                        sequence: None,
                    })
                    .await
                    .unwrap();
                trade_events += 1;
            }
            _ => {}
        }
    }
    drop(ev_tx);

    let mut seeds = HashMap::new();
    seeds.insert("BTCUSDT".to_string(), seed_delta);
    let seeder: Arc<dyn RestSnapshot> = Arc::new(MapSeeder(seeds));

    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    runtime.run(ev_rx, Some(seeder), out_tx, sd_rx).await;

    let mut last_book: Option<Orderbook> = None;
    let mut emitted_books = 0usize;
    let mut emitted_trades = 0usize;
    while let Some(ev) = out_rx.recv().await {
        match ev {
            ReconstructedEvent::Book { book, .. } => {
                last_book = Some(book);
                emitted_books += 1;
            }
            ReconstructedEvent::Trade(_) => emitted_trades += 1,
            _ => {}
        }
    }

    assert_eq!(
        emitted_trades, trade_events,
        "every trade must pass through"
    );
    assert!(
        emitted_books > 50,
        "expected a run of book updates, got {emitted_books}"
    );

    let final_book = last_book.expect("at least one book emitted");
    let exp_bids: HashMap<_, _> = expected.top_bids(usize::MAX).into_iter().collect();
    let exp_asks: HashMap<_, _> = expected.top_asks(usize::MAX).into_iter().collect();
    let got_bids: HashMap<_, _> = final_book
        .bids
        .values()
        .map(|l| (l.price, l.volume))
        .collect();
    let got_asks: HashMap<_, _> = final_book
        .asks
        .values()
        .map(|l| (l.price, l.volume))
        .collect();
    assert_eq!(
        got_bids, exp_bids,
        "final bids diverged from the reconciled book"
    );
    assert_eq!(
        got_asks, exp_asks,
        "final asks diverged from the reconciled book"
    );
}

#[tokio::test]
async fn routes_two_symbols_to_independent_books() {
    let (ev_tx, ev_rx) = mpsc::channel(64);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (_sd_tx, sd_rx) = watch::channel(false);

    // Per-symbol seeds; ids chosen so each delta abuts its own snapshot.
    let mut seeds = HashMap::new();
    seeds.insert(
        "BTCUSDT".to_string(),
        nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            10,
            10,
            true,
        ),
    );
    seeds.insert(
        "ETHUSDT".to_string(),
        nd(
            "ETHUSDT",
            vec![("50", "3")],
            vec![("51", "3")],
            20,
            20,
            true,
        ),
    );
    let seeder: Arc<dyn RestSnapshot> = Arc::new(MapSeeder(seeds));

    // Interleaved deltas + trades for both symbols.
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "2")],
            vec![],
            11,
            11,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "ETHUSDT",
            vec![],
            vec![("51", "5")],
            21,
            21,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Trade {
            trade: Trade {
                source_trade_ts_us: 1,
                local_trade_ts_us: 0,
                source_trade_rtt_us: 0,
                pair: TradingPair::new("ETH", "USDT"),
                side: TradeSide::Sell,
                amount: f64_to_decimal(0.5),
                price: f64_to_decimal(51.0),
                exchange: "binance".into(),
                id: "e1".into(),
                origin: Default::default(),
            },
            sequence: None,
        })
        .await
        .unwrap();
    drop(ev_tx);

    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    assert_eq!(runtime.len(), 2);
    runtime.run(ev_rx, Some(seeder), out_tx, sd_rx).await;

    // Keep the latest book per pair + count trades.
    let mut latest: HashMap<String, Orderbook> = HashMap::new();
    let mut trades = 0usize;
    while let Some(ev) = out_rx.recv().await {
        match ev {
            ReconstructedEvent::Book { pair, book, .. } => {
                latest.insert(pair.to_canonical(), book);
            }
            ReconstructedEvent::Trade(_) => trades += 1,
            _ => {}
        }
    }

    let btc = latest.get("BTC/USDT").expect("btc book");
    let eth = latest.get("ETH/USDT").expect("eth book");
    // BTC: snapshot bid 100x1 then delta set 100->2; ask 101x1 untouched.
    assert_eq!(
        btc.bids.values().next_back().map(|l| (l.price, l.volume)),
        Some(("100".parse().unwrap(), "2".parse().unwrap()))
    );
    assert_eq!(
        btc.asks.values().next().map(|l| (l.price, l.volume)),
        Some(("101".parse().unwrap(), "1".parse().unwrap()))
    );
    // ETH: snapshot ask 51x3 then delta set 51->5; bid 50x3 untouched.
    assert_eq!(
        eth.asks.values().next().map(|l| (l.price, l.volume)),
        Some(("51".parse().unwrap(), "5".parse().unwrap()))
    );
    assert_eq!(
        eth.bids.values().next_back().map(|l| (l.price, l.volume)),
        Some(("50".parse().unwrap(), "3".parse().unwrap()))
    );
    assert_eq!(trades, 1);
}

/// Gate.io-class regression: a FullRefresh venue whose wire symbol parses to
/// a *non-canonical* pair (`BTC_USDT` → `BTC/USDT`) must still reconstruct.
/// The runtime stamps the canonical symbol before apply, so the book's
/// symbol check (`OrderbookDelta::process`) matches instead of raising
/// `SymbolMismatch` (which would gap every frame and emit nothing).
#[tokio::test]
async fn full_refresh_underscore_symbol_routes_without_mismatch() {
    let (ev_tx, ev_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let (_sd_tx, sd_rx) = watch::channel(false);

    // Wire symbol "BTC_USDT" parses to a pair (underscore is a separator),
    // so the unstamped delta would mismatch the canonical "BTC/USDT" book.
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTC_USDT",
            vec![("100", "1")],
            vec![("101", "2")],
            1,
            1,
            false,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let runtime = SourceRuntime::new(
        "gateio",
        SymbolCodec::Underscore { upper: true },
        vec!["BTC_USDT".to_string()],
        ReconstructionModel::FullRefresh,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    assert!(
        matches!(outcome, RuntimeOutcome::Finished),
        "should not resync on a symbol-mismatch gap"
    );

    let ev = out_rx.recv().await.expect("a book should be emitted");
    match ev {
        ReconstructedEvent::Book { pair, book, .. } => {
            assert_eq!(pair, TradingPair::new("BTC", "USDT"));
            assert_eq!(
                book.bids.values().next_back().map(|l| (l.price, l.volume)),
                Some(("100".parse().unwrap(), "1".parse().unwrap()))
            );
            assert_eq!(
                book.asks.values().next().map(|l| (l.price, l.volume)),
                Some(("101".parse().unwrap(), "2".parse().unwrap()))
            );
        }
        other => panic!("expected a Book, got {}", reconstructed_kind(&other)),
    }
}

/// Timestamp-model regression: a self-seeding `FullRefresh` venue (no REST)
/// must thread the delta's `source_orderbook_ts_us`, `local_orderbook_ts_us`, and
/// `source_orderbook_rtt_us` onto the emitted reconstructed `Orderbook`. The
/// source ts is *preserved* (exchange event time), the local ts is the
/// receipt instant, and the rtt is the connection round-trip — all carried
/// straight through reconstruction rather than re-stamped.
fn reconstructed_kind(ev: &ReconstructedEvent) -> &'static str {
    match ev {
        ReconstructedEvent::Book { .. } => "Book",
        ReconstructedEvent::Trade(_) => "Trade",
        ReconstructedEvent::FundingRate(_) => "FundingRate",
        ReconstructedEvent::OpenInterest(_) => "OpenInterest",
        ReconstructedEvent::FundingSettlement(_) => "FundingSettlement",
        ReconstructedEvent::Transaction(_) => "Transaction",
        ReconstructedEvent::SlotTick(_) => "SlotTick",
        ReconstructedEvent::SlotGap(_) => "SlotGap",
        ReconstructedEvent::ConnectionLost { .. } => "ConnectionLost",
        ReconstructedEvent::ConnectionResumed => "ConnectionResumed",
    }
}

#[tokio::test]
async fn book_timestamps_thread_through_reconstruction() {
    let (ev_tx, ev_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let (_sd_tx, sd_rx) = watch::channel(false);

    const SRC_TS: u64 = 1_700_000_000_123_000; // exchange event time (µs)
    const LOCAL_TS: u64 = 1_700_000_000_456_000; // receipt instant (µs)
    const RTT_US: u64 = 4_242; // connection round-trip (µs)

    let mut delta = nd(
        "BTC_USDT",
        vec![("100", "1")],
        vec![("101", "2")],
        1,
        1,
        false,
    );
    delta.source_orderbook_ts_us = SRC_TS;
    delta.local_orderbook_ts_us = LOCAL_TS;
    delta.source_orderbook_rtt_us = RTT_US;
    ev_tx.send(DomainEvent::Book(delta)).await.unwrap();
    drop(ev_tx);

    let runtime = SourceRuntime::new(
        "gateio",
        SymbolCodec::Underscore { upper: true },
        vec!["BTC_USDT".to_string()],
        ReconstructionModel::FullRefresh,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    runtime.run(ev_rx, None, out_tx, sd_rx).await;

    let ev = out_rx.recv().await.expect("a book should be emitted");
    match ev {
        ReconstructedEvent::Book { book, .. } => {
            assert_eq!(
                book.source_orderbook_ts_us, SRC_TS,
                "exchange event time must be preserved through reconstruction"
            );
            assert_eq!(
                book.local_orderbook_ts_us, LOCAL_TS,
                "local receipt time must thread through reconstruction"
            );
            assert_eq!(
                book.source_orderbook_rtt_us, RTT_US,
                "round-trip must thread through reconstruction"
            );
        }
        other => panic!("expected a Book, got {}", reconstructed_kind(&other)),
    }
}

#[tokio::test]
async fn self_seed_gap_resyncs_and_counts() {
    // Bybit-style self-seeded RangeInclusive book: a snapshot then a delta
    // that jumps the sequence must end the runtime with ResyncRequired and
    // bump gaps + resyncs on the shared handle.
    let model = ReconstructionModel::SeqDelta {
        predicate: SeqPredicate::RangeInclusive,
        source: SnapshotSource::WssSelfSeed,
    };
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = SourceRuntime::new(
        "bybit",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        model,
        RecoveryAction::Resubscribe,
        metrics.clone(),
        DeclaredSet::all(),
    );

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            100,
            100,
            true,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "2")],
            vec![("101", "2")],
            105,
            105,
            false,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    while out_rx.recv().await.is_some() {}

    assert!(
        matches!(outcome, RuntimeOutcome::ResyncRequired),
        "gap must force a reconnect"
    );
    let m = metrics.snapshot();
    assert_eq!(m.gaps, 1, "one continuity gap");
    assert_eq!(m.resyncs, 1, "one resync triggered");
    assert_eq!(m.checksum_fail, 0, "not a checksum failure");
}

#[tokio::test]
async fn rest_book_without_seeder_escalates_to_resync() {
    // A REST-seeded model with no seeder used to apply deltas to a
    // known-bad book silently; it now ends with ResyncRequired.
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        metrics.clone(),
        DeclaredSet::all(),
    );

    // Non-snapshot delta on a never-seeded book: gap, no reseed possible.
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            10,
            10,
            false,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    while out_rx.recv().await.is_some() {}

    assert!(
        matches!(outcome, RuntimeOutcome::ResyncRequired),
        "reseed-exhausted/no-seeder book must reconnect, not degrade silently"
    );
    let m = metrics.snapshot();
    assert!(m.gaps >= 1, "gap counted");
    assert!(m.resyncs >= 1, "resync counted");
}

#[tokio::test]
async fn connection_gap_event_forces_resync_and_counts() {
    // A ConnectionGap (the adapter proved messages left the socket
    // undelivered — Coinbase's connection-wide counter) must end the
    // runtime with ResyncRequired even though every applied delta was
    // individually accepted, and must count a gap + a resync.
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let model = ReconstructionModel::SeqDelta {
        predicate: crate::framework::model::SeqPredicate::Monotonic,
        source: crate::framework::model::SnapshotSource::WssSelfSeed,
    };
    let runtime = SourceRuntime::new(
        "coinbase",
        SymbolCodec::Hyphen,
        vec!["BTC-USD".to_string()],
        model,
        RecoveryAction::Resubscribe,
        metrics.clone(),
        DeclaredSet::all(),
    );

    // Self-seed the book cleanly, then the tracker's verdict arrives.
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTC-USD",
            vec![("100", "1")],
            vec![("101", "1")],
            1,
            1,
            true,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::ConnectionGap { dropped: 3 })
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    while out_rx.recv().await.is_some() {}

    assert!(
        matches!(outcome, RuntimeOutcome::ResyncRequired),
        "a proven connection gap must reconnect, never stream on"
    );
    let m = metrics.snapshot();
    assert!(m.gaps >= 1, "gap counted");
    assert!(m.resyncs >= 1, "resync counted");
}

#[tokio::test]
async fn trade_seq_carry_counts_cross_reconnect_gaps_exactly() {
    // Connection 1 ends with last trade seq 100 (persisted to the carry).
    // Connection 2's first trade arrives at seq 105 — the 4 prints lost in
    // the outage must be counted by the SAME exact arithmetic instead of
    // silently resetting, and the confidence must read Exact.
    let carry: Arc<std::sync::Mutex<HashMap<TradingPair, u64>>> = Arc::default();
    let pair = TradingPair::new("BTC", "USDT");
    carry.lock().unwrap().insert(pair.clone(), 100);

    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        metrics.clone(),
        DeclaredSet::all(),
    )
    .with_trade_seq_carry(carry.clone());

    let mut t = aetelier_types::trades::Trade::random();
    t.pair = pair.clone();
    ev_tx
        .send(DomainEvent::Trade {
            trade: t,
            sequence: Some(105),
        })
        .await
        .unwrap();
    drop(ev_tx);
    let _ = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    while out_rx.recv().await.is_some() {}

    let m = metrics.snapshot();
    assert_eq!(m.trades_lost, 4, "outage prints counted exactly");
    assert_eq!(m.trade_gaps, 1);
    assert_eq!(
        m.trade_loss_confidence,
        crate::framework::budget::TradeLossConfidence::Exact as u64,
        "a sequenced trade proves exact accounting"
    );
    assert_eq!(
        carry.lock().unwrap().get(&pair).copied(),
        Some(105),
        "the carry advances for the NEXT connection"
    );
}

#[tokio::test]
async fn feeds_reach_live_on_first_book_and_trade() {
    let pair = TradingPair::new("BTC", "USDT");
    let feeds = FeedSet::new(vec![
        Feed::new(Exchange::Binance, pair.clone(), FeedDatatype::Orders),
        Feed::new(Exchange::Binance, pair.clone(), FeedDatatype::Trades),
    ])
    .into_shared();
    if let Ok(mut fs) = feeds.lock() {
        fs.mark_all_subscribing();
    }

    let (ev_tx, ev_rx) = mpsc::channel(64);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (_sd_tx, sd_rx) = watch::channel(false);

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            101,
            101,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Trade {
            trade: Trade {
                source_trade_ts_us: 1,
                local_trade_ts_us: 0,
                source_trade_rtt_us: 0,
                pair: pair.clone(),
                side: TradeSide::Buy,
                amount: f64_to_decimal(1.0),
                price: f64_to_decimal(100.0),
                exchange: "binance".into(),
                id: "1".into(),
                origin: Default::default(),
            },
            sequence: None,
        })
        .await
        .unwrap();
    drop(ev_tx);

    let seeder: Arc<dyn RestSnapshot> =
        Arc::new(OnceSeeder(std::sync::Mutex::new(VecDeque::from([nd(
            "BTC/USDT",
            vec![("100", "2")],
            vec![("101", "2")],
            100,
            100,
            true,
        )]))));
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    )
    .with_feeds(feeds.clone());
    runtime.run(ev_rx, Some(seeder), out_tx, sd_rx).await;
    while out_rx.try_recv().is_ok() {}

    let snap = feeds.lock().unwrap().snapshot();
    let state = |dt| snap.iter().find(|f| f.datatype == dt).unwrap().state;
    assert_eq!(state(FeedDatatype::Orders), FeedState::Live);
    assert_eq!(state(FeedDatatype::Trades), FeedState::Live);
}

#[tokio::test]
async fn trade_gap_is_accounted_never_escalated() {
    let pair = TradingPair::new("BTC", "USDT");
    let (ev_tx, ev_rx) = mpsc::channel(64);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();

    let mk = |seq: u64| DomainEvent::Trade {
        trade: Trade {
            source_trade_ts_us: seq,
            local_trade_ts_us: 0,
            source_trade_rtt_us: 0,
            pair: pair.clone(),
            side: TradeSide::Buy,
            amount: f64_to_decimal(1.0),
            price: f64_to_decimal(100.0),
            exchange: "binance".into(),
            id: seq.to_string(),
            origin: Default::default(),
        },
        sequence: Some(seq),
    };
    for seq in [10u64, 11, 15, 15, 16] {
        ev_tx.send(mk(seq)).await.unwrap();
    }
    drop(ev_tx);

    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        ReconstructionModel::FullRefresh,
        RecoveryAction::Resubscribe,
        metrics.clone(),
        DeclaredSet::all(),
    );
    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    assert!(matches!(outcome, RuntimeOutcome::Finished));

    let mut forwarded = 0;
    while out_rx.try_recv().is_ok() {
        forwarded += 1;
    }
    assert_eq!(forwarded, 5, "every print forwarded, duplicate included");

    let m = metrics.snapshot();
    assert_eq!(m.trade_gaps, 1);
    assert_eq!(m.trades_lost, 3);
    assert_eq!(m.gaps, 0, "trade losses must not count as book gaps");
    assert_eq!(m.resyncs, 0, "trade losses must never escalate");
}

#[tokio::test(start_paused = true)]
async fn quiet_stream_recovers_via_the_seed_retry_ladder() {
    let (ev_tx, ev_rx) = mpsc::channel::<DomainEvent>(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();

    let seeder: Arc<dyn RestSnapshot> = Arc::new(FlakySeeder {
        fails: std::sync::Mutex::new(2),
        snapshot: nd(
            "BTC/USDT",
            vec![("100", "2")],
            vec![("101", "2")],
            100,
            100,
            true,
        ),
    });
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        metrics.clone(),
        DeclaredSet::all(),
    );
    let handle = tokio::spawn(runtime.run(ev_rx, Some(seeder), out_tx, sd_rx));

    // No deltas ever arrive — the retry ladder alone must seed the book.
    let emitted = tokio::time::timeout(std::time::Duration::from_secs(30), out_rx.recv())
        .await
        .expect("retry ladder must seed a quiet stream")
        .expect("book emit");
    assert!(matches!(emitted, ReconstructedEvent::Book { .. }));

    drop(ev_tx);
    let outcome = handle.await.unwrap();
    assert!(matches!(outcome, RuntimeOutcome::Finished));
    assert_eq!(metrics.snapshot().resyncs, 2, "one bump per failed fetch");
}

#[tokio::test(start_paused = true)]
async fn seed_retry_exhaustion_escalates_to_reconnect() {
    let (ev_tx, ev_rx) = mpsc::channel::<DomainEvent>(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let (_sd_tx, sd_rx) = watch::channel(false);

    let seeder: Arc<dyn RestSnapshot> = Arc::new(FlakySeeder {
        fails: std::sync::Mutex::new(u32::MAX),
        snapshot: nd("BTC/USDT", vec![], vec![], 1, 1, true),
    });
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    let handle = tokio::spawn(runtime.run(ev_rx, Some(seeder), out_tx, sd_rx));
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(60), handle)
        .await
        .expect("exhaustion must escalate, not strand the book")
        .unwrap();
    assert!(matches!(outcome, RuntimeOutcome::ResyncRequired));
    assert!(
        out_rx.try_recv().is_err(),
        "nothing emitted from an unseeded book"
    );
    drop(ev_tx);
}

#[tokio::test(start_paused = true)]
async fn gapped_book_pins_the_feed_in_resubscribing_when_reseed_fails() {
    let pair = TradingPair::new("BTC", "USDT");
    let feeds = FeedSet::new(vec![Feed::new(
        Exchange::Binance,
        pair.clone(),
        FeedDatatype::Orders,
    )])
    .into_shared();
    if let Ok(mut fs) = feeds.lock() {
        fs.mark_all_subscribing();
    }

    let (ev_tx, ev_rx) = mpsc::channel(64);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (_sd_tx, sd_rx) = watch::channel(false);

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            101,
            101,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "3")],
            vec![("101", "3")],
            151,
            150,
            false,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let seeder: Arc<dyn RestSnapshot> =
        Arc::new(OnceSeeder(std::sync::Mutex::new(VecDeque::from([nd(
            "BTC/USDT",
            vec![("100", "2")],
            vec![("101", "2")],
            100,
            100,
            true,
        )]))));
    let runtime = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    )
    .with_feeds(feeds.clone());
    runtime.run(ev_rx, Some(seeder), out_tx, sd_rx).await;
    while out_rx.try_recv().is_ok() {}

    let snap = feeds.lock().unwrap().snapshot();
    assert_eq!(snap[0].state, FeedState::Resubscribing);
}

fn htx_model() -> ReconstructionModel {
    ReconstructionModel::SeqDelta {
        predicate: SeqPredicate::ExactPrev,
        source: SnapshotSource::ReqOnSocket,
    }
}

fn htx_runtime(metrics: SourceMetrics) -> SourceRuntime {
    SourceRuntime::new(
        "htx",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        htx_model(),
        RecoveryAction::Resubscribe,
        metrics,
        DeclaredSet::all(),
    )
}

#[tokio::test]
async fn req_on_socket_seed_lands_mid_stream_and_reconciles() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = htx_runtime(metrics.clone());

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            100,
            99,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "2")],
            vec![("101", "2")],
            106,
            105,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("99", "5")],
            vec![("102", "5")],
            105,
            0,
            true,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("99", "6")],
            vec![("102", "6")],
            107,
            106,
            false,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    let mut books = 0;
    while let Some(ev) = out_rx.recv().await {
        if matches!(ev, ReconstructedEvent::Book { .. }) {
            books += 1;
        }
    }

    assert!(
        matches!(outcome, RuntimeOutcome::Finished),
        "deltas racing the in-band seed must not force a reconnect"
    );
    assert_eq!(books, 3, "seed emit + straddling replay + live delta");
    let m = metrics.snapshot();
    assert_eq!(m.gaps, 0, "the race is not a gap");
    assert_eq!(m.resyncs, 0, "the race is not a resync");
}

#[tokio::test]
async fn req_on_socket_replay_gap_reconnects() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = htx_runtime(metrics.clone());

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "2")],
            vec![("101", "2")],
            106,
            105,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "3")],
            vec![("101", "3")],
            120,
            119,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("99", "5")],
            vec![("102", "5")],
            105,
            0,
            true,
        )))
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    while out_rx.recv().await.is_some() {}

    assert!(
        matches!(outcome, RuntimeOutcome::ResyncRequired),
        "a broken chain in the buffered tail must reconnect (reconnect re-sends the req)"
    );
    let m = metrics.snapshot();
    assert!(m.gaps >= 1);
    assert!(m.resyncs >= 1);
}

#[tokio::test(start_paused = true)]
async fn req_on_socket_seed_deadline_escalates_to_resync() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let runtime = htx_runtime(metrics.clone());

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            100,
            99,
            false,
        )))
        .await
        .unwrap();

    let outcome = tokio::time::timeout(
        Duration::from_secs(60),
        runtime.run(ev_rx, None, out_tx, sd_rx),
    )
    .await
    .expect("deadline must end the runtime while the event stream stays open");
    assert!(
        matches!(outcome, RuntimeOutcome::ResyncRequired),
        "a seed that never arrives must reconnect, not stall buffering forever"
    );
    assert!(
        out_rx.try_recv().is_err(),
        "nothing emitted from an unseeded book"
    );
    let m = metrics.snapshot();
    assert!(m.resyncs >= 1);
    drop(ev_tx);
}

#[tokio::test(start_paused = true)]
async fn trades_only_collector_never_arms_the_seed_machinery() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let mut section =
        aetelier_types::config::markets::market_config::DataTypesSection::default();
    section.trades.enabled = true;
    let runtime = SourceRuntime::new(
        "htx",
        SymbolCodec::Concat { upper: false },
        vec!["btcusdt".to_string()],
        htx_model(),
        RecoveryAction::Resubscribe,
        metrics.clone(),
        section.declared_set(),
    );

    ev_tx
        .send(DomainEvent::Book(nd(
            "btcusdt",
            vec![("100", "1")],
            vec![("101", "1")],
            100,
            99,
            false,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Trade {
            trade: Trade {
                source_trade_ts_us: 1,
                local_trade_ts_us: 0,
                source_trade_rtt_us: 0,
                pair: TradingPair::new("BTC", "USDT"),
                side: TradeSide::Buy,
                amount: aetelier_types::orderbooks::f64_to_decimal(1.0),
                price: aetelier_types::orderbooks::f64_to_decimal(100.0),
                exchange: "htx".into(),
                id: "t1".into(),
                origin: Default::default(),
            },
            sequence: None,
        })
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = tokio::time::timeout(
        Duration::from_secs(60),
        runtime.run(ev_rx, None, out_tx, sd_rx),
    )
    .await
    .expect("must finish without the in-band seed deadline ever arming");
    let mut books = 0;
    let mut trades = 0;
    while let Some(ev) = out_rx.recv().await {
        match ev {
            ReconstructedEvent::Book { .. } => books += 1,
            ReconstructedEvent::Trade(_) => trades += 1,
            _ => {}
        }
    }
    assert!(
        matches!(outcome, RuntimeOutcome::Finished),
        "a trades-only collector on an out-of-band-seed venue must not resync-loop"
    );
    assert_eq!(books, 0);
    assert_eq!(trades, 1);
    let m = metrics.snapshot();
    assert_eq!(
        m.undeclared_dropped, 1,
        "the filtered book delta is counted"
    );
    assert_eq!(m.resyncs, 0, "no deadline, no seed churn");
}

#[tokio::test]
async fn undeclared_trades_are_dropped_and_counted_books_pass() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let metrics = SourceMetrics::default();
    let mut section =
        aetelier_types::config::markets::market_config::DataTypesSection::default();
    section.orderbook.enabled = true;
    let only_books = section.declared_set();
    let model = ReconstructionModel::SeqDelta {
        predicate: SeqPredicate::RangeInclusive,
        source: SnapshotSource::WssSelfSeed,
    };
    let runtime = SourceRuntime::new(
        "bybit",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        model,
        RecoveryAction::Resubscribe,
        metrics.clone(),
        only_books,
    );

    ev_tx
        .send(DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            100,
            100,
            true,
        )))
        .await
        .unwrap();
    ev_tx
        .send(DomainEvent::Trade {
            trade: Trade {
                source_trade_ts_us: 1,
                local_trade_ts_us: 0,
                source_trade_rtt_us: 0,
                pair: TradingPair::new("BTC", "USDT"),
                side: TradeSide::Buy,
                amount: aetelier_types::orderbooks::f64_to_decimal(1.0),
                price: aetelier_types::orderbooks::f64_to_decimal(100.0),
                exchange: "bybit".into(),
                id: "t1".into(),
                origin: Default::default(),
            },
            sequence: None,
        })
        .await
        .unwrap();
    drop(ev_tx);

    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    let mut books = 0;
    let mut trades = 0;
    while let Some(ev) = out_rx.recv().await {
        match ev {
            ReconstructedEvent::Book { .. } => books += 1,
            ReconstructedEvent::Trade(_) => trades += 1,
            _ => {}
        }
    }
    assert!(matches!(outcome, RuntimeOutcome::Finished));
    assert_eq!(books, 1, "declared orderbook passes");
    assert_eq!(trades, 0, "undeclared trade must not emit");
    let m = metrics.snapshot();
    assert_eq!(m.undeclared_dropped, 1, "the drop is counted, not silent");
}

#[tokio::test]
async fn wss_self_seed_venues_stay_passthrough_snapshot_first() {
    for (venue, predicate) in [
        ("bybit", SeqPredicate::RangeInclusive),
        ("bitget", SeqPredicate::ExactPrev),
        ("poloniex", SeqPredicate::ExactPrev),
    ] {
        let model = ReconstructionModel::SeqDelta {
            predicate,
            source: SnapshotSource::WssSelfSeed,
        };
        let (ev_tx, ev_rx) = mpsc::channel(16);
        let (out_tx, mut out_rx) = mpsc::channel(16);
        let (_sd_tx, sd_rx) = watch::channel(false);
        let metrics = SourceMetrics::default();
        let runtime = SourceRuntime::new(
            venue,
            SymbolCodec::Concat { upper: true },
            vec!["BTCUSDT".to_string()],
            model,
            RecoveryAction::Resubscribe,
            metrics.clone(),
            DeclaredSet::all(),
        );

        ev_tx
            .send(DomainEvent::Book(nd(
                "BTCUSDT",
                vec![("100", "1")],
                vec![("101", "1")],
                100,
                100,
                true,
            )))
            .await
            .unwrap();
        ev_tx
            .send(DomainEvent::Book(nd(
                "BTCUSDT",
                vec![("100", "2")],
                vec![("101", "2")],
                101,
                100,
                false,
            )))
            .await
            .unwrap();
        drop(ev_tx);

        let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
        let mut books = 0;
        while let Some(ev) = out_rx.recv().await {
            if matches!(ev, ReconstructedEvent::Book { .. }) {
                books += 1;
            }
        }
        assert!(
            matches!(outcome, RuntimeOutcome::Finished),
            "{venue}: snapshot-first self-seed must stream unchanged"
        );
        assert_eq!(books, 2, "{venue}: snapshot + delta both emit");
        let m = metrics.snapshot();
        assert_eq!(m.gaps, 0, "{venue}");
        assert_eq!(m.resyncs, 0, "{venue}");
    }
}

#[tokio::test(start_paused = true)]
async fn bare_coin_feeds_go_live_and_stale_under_the_decoded_instrument() {
    let codec = SymbolCodec::BareCoin { quote: "USDC" };
    let pair = codec.decode("BTC").expect("a bare coin decodes to a pair");
    assert_eq!(pair, TradingPair::new("BTC", "USDC"));
    let mut set = FeedSet::new(vec![
        Feed::new(
            Exchange::Hyperliquid,
            pair.clone(),
            FeedDatatype::FundingRates,
        ),
        Feed::new(
            Exchange::Hyperliquid,
            pair.clone(),
            FeedDatatype::OpenInterest,
        ),
    ]);
    set.mark_all_subscribing();
    let feeds = set.into_shared();
    let mut runtime = SourceRuntime::new(
        "hyperliquid",
        codec,
        vec!["BTC".to_string()],
        ReconstructionModel::FullRefresh,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        DeclaredSet::all(),
    )
    .with_feeds(feeds.clone())
    .with_datatype_cadence([
        (FeedDatatype::FundingRates, Duration::from_millis(20)),
        (FeedDatatype::OpenInterest, Duration::from_millis(20)),
    ]);
    assert_eq!(runtime.len(), 1);

    let (out_tx, mut out_rx) = mpsc::channel(8);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let (seed_tx, _seed_rx) = mpsc::channel::<SeedResult>(1);
    let mut in_flight = 0usize;
    let seeder: Option<Arc<dyn RestSnapshot>> = None;

    for ev in [funding_event(&pair), oi_event(&pair)] {
        runtime
            .handle_event(ev, &out_tx, &seeder, &seed_tx, &mut in_flight)
            .await
            .unwrap();
    }
    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::FundingRates),
        FeedState::Live
    );
    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::OpenInterest),
        FeedState::Live
    );

    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime
        .handle_event(oi_event(&pair), &out_tx, &seeder, &seed_tx, &mut in_flight)
        .await
        .unwrap();
    runtime.sweep_stale_datatypes();

    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::FundingRates),
        FeedState::Stale
    );
    assert_eq!(
        feed_state(&feeds, &pair, FeedDatatype::OpenInterest),
        FeedState::Live
    );
    let snapshot = feeds.lock().unwrap().snapshot();
    assert!(snapshot.iter().all(|f| f.instrument == "BTC/USDC"));
}

#[tokio::test]
async fn untracked_pair_on_a_shared_socket_never_touches_a_feed() {
    let btc = TradingPair::new("BTC", "USDT");
    let eth = TradingPair::new("ETH", "USDT");
    let feeds = FeedSet::new(vec![
        Feed::new(Exchange::Bybit, btc.clone(), FeedDatatype::Orders),
        Feed::new(Exchange::Bybit, btc.clone(), FeedDatatype::Trades),
        Feed::new(Exchange::Bybit, eth.clone(), FeedDatatype::Orders),
        Feed::new(Exchange::Bybit, eth.clone(), FeedDatatype::Trades),
    ])
    .into_shared();
    feeds.lock().unwrap().mark_all_subscribing();

    let (ev_tx, ev_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    for symbol in ["ETHUSDT", "BTCUSDT"] {
        ev_tx
            .send(DomainEvent::Book(nd(
                symbol,
                vec![("100", "1")],
                vec![("101", "1")],
                100,
                100,
                true,
            )))
            .await
            .unwrap();
    }
    ev_tx
        .send(DomainEvent::Trade {
            trade: Trade {
                source_trade_ts_us: 1,
                local_trade_ts_us: 0,
                source_trade_rtt_us: 0,
                pair: eth.clone(),
                side: TradeSide::Buy,
                amount: f64_to_decimal(1.0),
                price: f64_to_decimal(100.0),
                exchange: "bybit".into(),
                id: "t1".into(),
                origin: Default::default(),
            },
            sequence: None,
        })
        .await
        .unwrap();
    drop(ev_tx);

    let runtime = SourceRuntime::new(
        "bybit",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string()],
        ReconstructionModel::SeqDelta {
            predicate: SeqPredicate::RangeInclusive,
            source: SnapshotSource::WssSelfSeed,
        },
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        DeclaredSet::all(),
    )
    .with_feeds(feeds.clone());
    let outcome = runtime.run(ev_rx, None, out_tx, sd_rx).await;
    assert!(matches!(outcome, RuntimeOutcome::Finished));

    let mut emitted = Vec::new();
    while let Some(ev) = out_rx.recv().await {
        if let ReconstructedEvent::Book { pair, .. } = ev {
            emitted.push(pair);
        }
    }
    assert_eq!(emitted, std::slice::from_ref(&btc));
    assert_eq!(
        feed_state(&feeds, &btc, FeedDatatype::Orders),
        FeedState::Live
    );
    assert_eq!(
        feed_state(&feeds, &btc, FeedDatatype::Trades),
        FeedState::Subscribing
    );
    assert_eq!(
        feed_state(&feeds, &eth, FeedDatatype::Orders),
        FeedState::Subscribing
    );
    assert_eq!(
        feed_state(&feeds, &eth, FeedDatatype::Trades),
        FeedState::Subscribing
    );
}

const JUPITER_V6: &str = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4";
const WHIRLPOOL: &str = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";

#[tokio::test(start_paused = true)]
async fn transactions_liveness_is_tracked_per_instrument() {
    use aetelier_types::onchain::{Chain, ChainAddress};
    let jupiter = Instrument::from(ChainAddress::solana(JUPITER_V6).unwrap());
    let whirlpool = Instrument::from(ChainAddress::solana(WHIRLPOOL).unwrap());
    let mut set = FeedSet::new(vec![
        Feed::new(
            Exchange::Solana,
            jupiter.clone(),
            FeedDatatype::Transactions,
        ),
        Feed::new(
            Exchange::Solana,
            whirlpool.clone(),
            FeedDatatype::Transactions,
        ),
    ]);
    set.mark_all_subscribing();
    let feeds = set.into_shared();
    let state = |address: &str| {
        feeds
            .lock()
            .unwrap()
            .snapshot()
            .into_iter()
            .find(|f| f.instrument == address)
            .expect("feed present")
            .state
    };
    let mut runtime = SourceRuntime::new(
        "solana",
        SymbolCodec::ChainAddress {
            chain: Chain::Solana,
        },
        vec![JUPITER_V6.to_string(), WHIRLPOOL.to_string()],
        ReconstructionModel::FullRefresh,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        DeclaredSet::only(DeclaredDatatype::Transactions),
    )
    .with_feeds(feeds.clone())
    .with_datatype_cadence([(FeedDatatype::Transactions, Duration::from_millis(20))]);

    runtime.note_live(&jupiter, FeedDatatype::Transactions);
    assert_eq!(state(JUPITER_V6), FeedState::Live);
    assert_eq!(state(WHIRLPOOL), FeedState::Subscribing);

    runtime.note_live(&whirlpool, FeedDatatype::Transactions);
    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime.note_live(&whirlpool, FeedDatatype::Transactions);
    runtime.sweep_stale_datatypes();
    assert_eq!(state(JUPITER_V6), FeedState::Stale);
    assert_eq!(state(WHIRLPOOL), FeedState::Live);

    runtime.note_live(&jupiter, FeedDatatype::Transactions);
    assert_eq!(state(JUPITER_V6), FeedState::Live);
    assert_eq!(
        runtime.live_transactions,
        HashSet::from([jupiter.clone(), whirlpool.clone()])
    );
    assert!(runtime.live_orders.is_empty() && runtime.live_trades.is_empty());
}

use crate::framework::onchain::decoded::fixtures::{decoded, key};
use crate::framework::onchain::{RowContext, WatchedAddress, transaction_rows};
use crate::framework::slotbook::BlockContext;
use aetelier_types::config::markets::market_config::TransactionsConfig;
use aetelier_types::onchain::{ChainAddress, Commitment};

const SLOT: u64 = 380_000_000;
const HEIGHT_OFFSET: u64 = 22_000_000;
const CHAIN_T0_US: u64 = 1_791_321_067_000_000;
const BLOCKHASH: &str = "4sGjMW1sUnHzSxGspuhpqLDx6wiyjNtZAMdL4VZHirAn";

fn watched(address: ChainAddress) -> WatchedAddress {
    WatchedAddress::new(address, &TransactionsConfig::default())
}

fn row_context() -> RowContext<'static> {
    RowContext {
        exchange: "solana",
        commitment: Commitment::Finalized,
    }
}

fn chain_tick(slot: u64) -> SlotTick {
    SlotTick {
        slot,
        block_height: slot - HEIGHT_OFFSET,
        block_time_us: CHAIN_T0_US + (slot - SLOT) * 400_000,
    }
}

fn chain_row(address: ChainAddress, slot: u64, tx_index: u64) -> DomainEvent {
    let tick = chain_tick(slot);
    let block = BlockContext {
        slot,
        block_height: tick.block_height,
        block_time_us: tick.block_time_us,
        blockhash: BLOCKHASH,
    };
    let row = transaction_rows(
        block,
        &decoded(tx_index),
        [&watched(address)],
        row_context(),
    )
    .pop()
    .expect("the fixture transaction touches the address");
    DomainEvent::Transaction(Box::new(row))
}

fn stream_runtime(
    addresses: &[ChainAddress],
    declared: DeclaredSet,
    metrics: SourceMetrics,
) -> SourceRuntime {
    SourceRuntime::new(
        "solana",
        SymbolCodec::ChainAddress {
            chain: aetelier_types::onchain::Chain::Solana,
        },
        addresses.iter().map(ChainAddress::to_base58).collect(),
        ReconstructionModel::Stream,
        ReconstructionModel::Stream.recovery_action(),
        metrics,
        declared,
    )
}

fn address_feeds(addresses: &[ChainAddress]) -> SharedFeedSet {
    let mut set = FeedSet::new(
        addresses
            .iter()
            .map(|a| Feed::new(Exchange::Solana, *a, FeedDatatype::Transactions))
            .collect(),
    );
    set.mark_all_subscribing();
    set.into_shared()
}

fn address_state(feeds: &SharedFeedSet, address: &ChainAddress) -> FeedState {
    let canonical = address.to_base58();
    feeds
        .lock()
        .unwrap()
        .snapshot()
        .into_iter()
        .find(|f| f.instrument == canonical && f.datatype == FeedDatatype::Transactions)
        .expect("transactions feed present")
        .state
}

fn only_transactions() -> DeclaredSet {
    DeclaredSet::only(DeclaredDatatype::Transactions)
}

fn release_label(ev: &ReconstructedEvent) -> String {
    match ev {
        ReconstructedEvent::Transaction(tx) => {
            format!("row {}:{} {}", tx.slot, tx.tx_index, tx.address)
        }
        ReconstructedEvent::SlotTick(tick) => format!("tick {}", tick.slot),
        ReconstructedEvent::SlotGap(gap) => {
            format!(
                "gap {}->{} lost {}",
                gap.prev_slot,
                gap.next_slot,
                gap.blocks_lost()
            )
        }
        other => reconstructed_kind(other).to_string(),
    }
}

struct Handler {
    out: mpsc::Sender<ReconstructedEvent>,
    seed_tx: mpsc::Sender<SeedResult>,
    _seed_rx: mpsc::Receiver<SeedResult>,
    seeder: Option<Arc<dyn RestSnapshot>>,
    in_flight: usize,
}

impl Handler {
    fn new(out: mpsc::Sender<ReconstructedEvent>) -> Self {
        let (seed_tx, seed_rx) = mpsc::channel::<SeedResult>(1);
        Self {
            out,
            seed_tx,
            _seed_rx: seed_rx,
            seeder: None,
            in_flight: 0,
        }
    }

    async fn feed(&mut self, runtime: &mut SourceRuntime, ev: DomainEvent) -> bool {
        runtime
            .handle_event(
                ev,
                &self.out,
                &self.seeder,
                &self.seed_tx,
                &mut self.in_flight,
            )
            .await
            .expect("the output stays open")
    }
}

async fn drained(mut out_rx: mpsc::Receiver<ReconstructedEvent>) -> Vec<String> {
    let mut labels = Vec::new();
    while let Some(ev) = out_rx.recv().await {
        labels.push(release_label(&ev));
    }
    labels
}

#[test]
fn a_stream_runtime_tracks_its_address_and_builds_no_book() {
    let address = key(3);
    for declared in [only_transactions(), DeclaredSet::all()] {
        let runtime =
            stream_runtime(&[address, address], declared, SourceMetrics::default());
        assert_eq!(runtime.len(), 1);
        assert!(!runtime.is_empty());
        assert!(runtime.books.is_empty(), "a stream model builds no book");
        assert_eq!(
            runtime.tracked,
            HashSet::from([Instrument::Address(address)])
        );
        assert!(!runtime.needs_rest && !runtime.seeds_out_of_band);
    }

    let cex = SourceRuntime::new(
        "binance",
        SymbolCodec::Concat { upper: true },
        vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()],
        binance_model(),
        RecoveryAction::RestSnapshot,
        SourceMetrics::default(),
        DeclaredSet::all(),
    );
    assert_eq!(cex.len(), 2);
    assert_eq!(cex.books.len(), 2);
    assert!(
        cex.tracked.is_empty(),
        "a book model tracks through its books"
    );
}

#[test]
fn an_undecodable_stream_symbol_is_skipped() {
    let address = key(3);
    let wire = vec![
        "BTC/USDC".to_string(),
        String::new(),
        "0OIl".to_string(),
        "11111111".to_string(),
        address.to_base58(),
    ];
    let runtime = SourceRuntime::new(
        "solana",
        SymbolCodec::ChainAddress {
            chain: aetelier_types::onchain::Chain::Solana,
        },
        wire,
        ReconstructionModel::Stream,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        only_transactions(),
    );
    assert_eq!(runtime.len(), 1);
    assert_eq!(
        runtime.tracked,
        HashSet::from([Instrument::Address(address)])
    );

    let none = SourceRuntime::new(
        "solana",
        SymbolCodec::ChainAddress {
            chain: aetelier_types::onchain::Chain::Solana,
        },
        vec!["BTC/USDC".to_string(), "SOLUSDC".to_string()],
        ReconstructionModel::Stream,
        RecoveryAction::Resubscribe,
        SourceMetrics::default(),
        only_transactions(),
    );
    assert!(none.is_empty());
    assert_eq!(none.len(), 0);
    assert!(none.books.is_empty());
}

#[tokio::test]
async fn a_stream_feed_goes_live_on_the_first_slot_tick_not_on_rows() {
    let address = key(3);
    let feeds = address_feeds(&[address]);
    let mut runtime =
        stream_runtime(&[address], only_transactions(), SourceMetrics::default())
            .with_feeds(feeds.clone());
    let (out_tx, out_rx) = mpsc::channel(16);
    let mut handler = Handler::new(out_tx);

    for tx_index in 0..3 {
        let resync = handler
            .feed(&mut runtime, chain_row(address, SLOT, tx_index))
            .await;
        assert!(!resync);
    }
    assert_eq!(address_state(&feeds, &address), FeedState::Subscribing);
    assert!(
        runtime.live_transactions.is_empty(),
        "rows never mark liveness"
    );

    assert!(
        !handler
            .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT)))
            .await
    );
    assert_eq!(address_state(&feeds, &address), FeedState::Live);
    assert_eq!(
        runtime.live_transactions,
        HashSet::from([Instrument::Address(address)])
    );
    assert!(
        !handler
            .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT + 1)))
            .await
    );
    assert_eq!(address_state(&feeds, &address), FeedState::Live);

    drop(handler);
    let labels = drained(out_rx).await;
    assert_eq!(
        labels,
        [
            format!("row {SLOT}:0 {address}"),
            format!("row {SLOT}:1 {address}"),
            format!("row {SLOT}:2 {address}"),
            format!("tick {SLOT}"),
            format!("tick {}", SLOT + 1),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_quiet_address_stays_live_on_slot_ticks_and_goes_stale_without_them() {
    let busy = key(2);
    let quiet = key(3);
    let feeds = address_feeds(&[busy, quiet]);
    let mut runtime = stream_runtime(
        &[busy, quiet],
        only_transactions(),
        SourceMetrics::default(),
    )
    .with_feeds(feeds.clone())
    .with_datatype_cadence([(FeedDatatype::Transactions, Duration::from_millis(20))]);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let mut handler = Handler::new(out_tx);

    for step in 0..6 {
        handler
            .feed(&mut runtime, chain_row(busy, SLOT + step, step))
            .await;
        handler
            .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT + step)))
            .await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        runtime.sweep_stale_datatypes();
        assert_eq!(address_state(&feeds, &busy), FeedState::Live, "step {step}");
        assert_eq!(
            address_state(&feeds, &quiet),
            FeedState::Live,
            "step {step}"
        );
    }

    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime.sweep_stale_datatypes();
    assert_eq!(address_state(&feeds, &busy), FeedState::Stale);
    assert_eq!(address_state(&feeds, &quiet), FeedState::Stale);

    handler
        .feed(&mut runtime, chain_row(busy, SLOT + 9, 9))
        .await;
    assert_eq!(
        address_state(&feeds, &busy),
        FeedState::Stale,
        "a row is not a liveness signal"
    );
    handler
        .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT + 9)))
        .await;
    assert_eq!(address_state(&feeds, &busy), FeedState::Live);
    assert_eq!(address_state(&feeds, &quiet), FeedState::Live);
}

#[tokio::test]
async fn a_slot_gap_is_counted_and_forwarded_never_resynced() {
    let address = key(3);
    let metrics = SourceMetrics::default();
    let feeds = address_feeds(&[address]);
    let position = |slot: u64| {
        let tick = chain_tick(slot);
        crate::framework::slotbook::SlotPosition {
            slot: tick.slot,
            block_height: tick.block_height,
            block_time_us: tick.block_time_us,
        }
    };
    let first = SlotGap::between(position(SLOT), position(SLOT + 8));
    assert_eq!(first.blocks_lost(), 7);
    let second = SlotGap {
        prev_slot: SLOT + 8,
        prev_height: SLOT + 8 - HEIGHT_OFFSET,
        prev_block_time_us: chain_tick(SLOT + 8).block_time_us,
        next_slot: SLOT + 11,
        next_height: SLOT + 10 - HEIGHT_OFFSET,
        next_block_time_us: chain_tick(SLOT + 11).block_time_us,
    };
    assert_eq!(second.blocks_lost(), 1);

    let (ev_tx, ev_rx) = mpsc::channel(16);
    for ev in [
        DomainEvent::SlotTick(chain_tick(SLOT)),
        DomainEvent::SlotGap(first),
        chain_row(address, SLOT + 8, 0),
        DomainEvent::SlotTick(chain_tick(SLOT + 8)),
        DomainEvent::SlotGap(second),
        DomainEvent::SlotTick(chain_tick(SLOT + 11)),
    ] {
        ev_tx.send(ev).await.unwrap();
    }
    drop(ev_tx);
    let (out_tx, out_rx) = mpsc::channel(16);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let outcome = stream_runtime(&[address], only_transactions(), metrics.clone())
        .with_feeds(feeds.clone())
        .run(ev_rx, None, out_tx, sd_rx)
        .await;

    assert!(
        matches!(outcome, RuntimeOutcome::Finished),
        "a slot gap never asks for a resync"
    );
    assert_eq!(address_state(&feeds, &address), FeedState::Live);
    let m = metrics.snapshot();
    assert_eq!((m.slot_gaps, m.blocks_lost), (2, 8));
    assert_eq!((m.gaps, m.resyncs, m.reconnects), (0, 0, 0));
    assert_eq!(
        drained(out_rx).await,
        [
            format!("tick {SLOT}"),
            format!("gap {SLOT}->{} lost 7", SLOT + 8),
            format!("row {}:0 {address}", SLOT + 8),
            format!("tick {}", SLOT + 8),
            format!("gap {}->{} lost 1", SLOT + 8, SLOT + 11),
            format!("tick {}", SLOT + 11),
        ]
    );
}

#[tokio::test]
async fn rows_and_ticks_reach_the_worker_in_release_order() {
    use crate::framework::onchain::DecodedTransaction;
    use crate::framework::slotbook::{
        BlockMeta, CoverageStart, SlotBookConfig, SourcedSlotbook,
    };
    let address = key(3);
    let meta = |slot: u64, parent_slot: u64, height: u64, secs: i64| BlockMeta {
        slot,
        bank_id: 0,
        parent_slot,
        block_height: Some(height),
        block_time_secs: Some(secs),
        blockhash: BLOCKHASH.to_string(),
    };
    let mut book: SourcedSlotbook<DecodedTransaction> =
        SourcedSlotbook::new(SlotBookConfig::default());
    book.open_coverage(CoverageStart::AtSlot(SLOT));
    let h0 = SLOT - HEIGHT_OFFSET;
    let mut released = Vec::new();
    book.on_transaction(SLOT + 1, 0, 3, decoded(3));
    book.on_transaction(SLOT + 1, 0, 1, decoded(1));
    book.on_transaction(SLOT, 0, 2, decoded(2));
    released.extend(
        book.on_block_meta(meta(SLOT + 1, SLOT, h0 + 1, 1_791_321_068))
            .released,
    );
    assert!(released.is_empty(), "the child waits for its parent");
    released.extend(
        book.on_block_meta(meta(SLOT, SLOT - 1, h0, 1_791_321_067))
            .released,
    );
    book.on_transaction(SLOT + 4, 0, 0, decoded(0));
    released.extend(
        book.on_block_meta(meta(SLOT + 4, SLOT + 3, h0 + 3, 1_791_321_069))
            .released,
    );
    released.extend(book.close_coverage());
    assert_eq!(released.len(), 3);

    let mut sent = Vec::new();
    for bank in &released {
        if let Some(gap) = bank.gap {
            sent.push(DomainEvent::SlotGap(gap));
        }
        for tx in &bank.txs {
            for row in
                transaction_rows(bank.block(), tx, [&watched(address)], row_context())
            {
                sent.push(DomainEvent::Transaction(Box::new(row)));
            }
        }
        sent.push(DomainEvent::SlotTick(bank.tick()));
    }

    let metrics = SourceMetrics::default();
    let feeds = address_feeds(&[address]);
    let (ev_tx, ev_rx) = mpsc::channel(sent.len() + 1);
    for ev in sent {
        ev_tx.send(ev).await.unwrap();
    }
    drop(ev_tx);
    let (out_tx, out_rx) = mpsc::channel(64);
    let (_sd_tx, sd_rx) = watch::channel(false);
    let outcome = stream_runtime(&[address], only_transactions(), metrics.clone())
        .with_feeds(feeds.clone())
        .run(ev_rx, None, out_tx, sd_rx)
        .await;
    assert!(matches!(outcome, RuntimeOutcome::Finished));

    assert_eq!(
        drained(out_rx).await,
        [
            format!("row {SLOT}:2 {address}"),
            format!("tick {SLOT}"),
            format!("row {}:1 {address}", SLOT + 1),
            format!("row {}:3 {address}", SLOT + 1),
            format!("tick {}", SLOT + 1),
            format!("gap {}->{} lost 1", SLOT + 1, SLOT + 4),
            format!("row {}:0 {address}", SLOT + 4),
            format!("tick {}", SLOT + 4),
        ]
    );
    let m = metrics.snapshot();
    assert_eq!((m.slot_gaps, m.blocks_lost, m.resyncs), (1, 1, 0));
    assert_eq!(book.counters().slot_gaps, m.slot_gaps);
    assert_eq!(book.counters().blocks_lost, m.blocks_lost);
    assert_eq!(address_state(&feeds, &address), FeedState::Live);
}

#[tokio::test]
async fn transactions_for_untracked_addresses_are_dropped() {
    let tracked = key(3);
    let untracked = key(4);
    let metrics = SourceMetrics::default();
    let feeds = address_feeds(&[tracked]);
    let mut runtime = stream_runtime(&[tracked], only_transactions(), metrics.clone())
        .with_feeds(feeds.clone());
    let (out_tx, out_rx) = mpsc::channel(16);
    let mut handler = Handler::new(out_tx);

    for ev in [
        chain_row(untracked, SLOT, 0),
        chain_row(tracked, SLOT, 1),
        chain_row(untracked, SLOT, 2),
        DomainEvent::Book(nd(
            "BTCUSDT",
            vec![("100", "1")],
            vec![("101", "1")],
            1,
            1,
            true,
        )),
    ] {
        assert!(!handler.feed(&mut runtime, ev).await);
    }
    assert_eq!(address_state(&feeds, &tracked), FeedState::Subscribing);
    let m = metrics.snapshot();
    assert_eq!(m.undeclared_dropped, 1, "only the undeclared book counts");
    assert_eq!((m.gaps, m.resyncs), (0, 0));

    drop(handler);
    assert_eq!(drained(out_rx).await, [format!("row {SLOT}:1 {tracked}")]);
}

#[tokio::test]
async fn undeclared_transactions_are_dropped_and_counted() {
    let address = key(3);
    let metrics = SourceMetrics::default();
    let feeds = address_feeds(&[address]);
    let mut runtime = stream_runtime(
        &[address],
        DeclaredSet::only(DeclaredDatatype::Trades),
        metrics.clone(),
    )
    .with_feeds(feeds.clone());
    let (out_tx, out_rx) = mpsc::channel(16);
    let mut handler = Handler::new(out_tx);

    for tx_index in 0..3 {
        assert!(
            !handler
                .feed(&mut runtime, chain_row(address, SLOT, tx_index))
                .await
        );
    }
    assert!(
        !handler
            .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT)))
            .await
    );

    assert_eq!(metrics.snapshot().undeclared_dropped, 3);
    assert!(
        runtime
            .undeclared_warned
            .contains(&DeclaredDatatype::Transactions)
    );
    assert_eq!(
        address_state(&feeds, &address),
        FeedState::Subscribing,
        "an undeclared datatype never goes live"
    );
    drop(handler);
    assert_eq!(drained(out_rx).await, [format!("tick {SLOT}")]);
}

#[tokio::test]
async fn connection_loss_walks_reconnecting_subscribing_live_without_resubscribing() {
    let address = key(3);
    let metrics = SourceMetrics::default();
    let feeds = address_feeds(&[address]);
    let mut runtime = stream_runtime(&[address], only_transactions(), metrics.clone())
        .with_feeds(feeds.clone());
    let (out_tx, out_rx) = mpsc::channel(32);
    let mut handler = Handler::new(out_tx);
    let mut walk = vec![address_state(&feeds, &address)];
    let lost = || DomainEvent::ConnectionLost {
        reason: "stream reset by peer".to_string(),
    };

    for ev in [
        DomainEvent::SlotTick(chain_tick(SLOT)),
        lost(),
        lost(),
        chain_row(address, SLOT + 1, 0),
        DomainEvent::SlotTick(chain_tick(SLOT + 1)),
        DomainEvent::ConnectionResumed,
        DomainEvent::ConnectionResumed,
        DomainEvent::SlotTick(chain_tick(SLOT + 2)),
    ] {
        assert!(
            !handler.feed(&mut runtime, ev).await,
            "a reconnect is never a resync"
        );
        walk.push(address_state(&feeds, &address));
    }

    assert_eq!(
        walk,
        [
            FeedState::Subscribing,
            FeedState::Live,
            FeedState::Reconnecting,
            FeedState::Reconnecting,
            FeedState::Reconnecting,
            FeedState::Reconnecting,
            FeedState::Subscribing,
            FeedState::Subscribing,
            FeedState::Live,
        ]
    );
    assert!(!runtime.reconnecting);
    let m = metrics.snapshot();
    assert_eq!((m.gaps, m.resyncs, m.reconnects), (0, 0, 0));

    drop(handler);
    assert_eq!(
        drained(out_rx).await,
        [
            format!("tick {SLOT}"),
            "ConnectionLost".to_string(),
            "ConnectionLost".to_string(),
            format!("row {}:0 {address}", SLOT + 1),
            format!("tick {}", SLOT + 1),
            "ConnectionResumed".to_string(),
            "ConnectionResumed".to_string(),
            format!("tick {}", SLOT + 2),
        ]
    );

    let mut fs = feeds.lock().unwrap();
    fs.mark_all_reconnecting();
    fs.mark_all_reconnecting();
    fs.mark_all_subscribing();
    drop(fs);
    assert_eq!(address_state(&feeds, &address), FeedState::Subscribing);
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_not_reported_as_silence() {
    let address = key(3);
    let feeds = address_feeds(&[address]);
    let mut runtime =
        stream_runtime(&[address], only_transactions(), SourceMetrics::default())
            .with_feeds(feeds.clone())
            .with_datatype_cadence([(
                FeedDatatype::Transactions,
                Duration::from_millis(20),
            )]);
    let (out_tx, mut out_rx) = mpsc::channel(32);
    tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    let mut handler = Handler::new(out_tx);

    handler
        .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT)))
        .await;
    assert_eq!(address_state(&feeds, &address), FeedState::Live);
    handler
        .feed(
            &mut runtime,
            DomainEvent::ConnectionLost {
                reason: "transport error".to_string(),
            },
        )
        .await;
    assert!(runtime.last_seen.is_empty());
    assert!(runtime.live_transactions.is_empty());

    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(60)).await;
        runtime.sweep_stale_datatypes();
        assert_eq!(address_state(&feeds, &address), FeedState::Reconnecting);
    }
    handler
        .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT + 1)))
        .await;
    assert!(
        runtime.last_seen.is_empty(),
        "no liveness while reconnecting"
    );

    handler
        .feed(&mut runtime, DomainEvent::ConnectionResumed)
        .await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime.sweep_stale_datatypes();
    assert_eq!(address_state(&feeds, &address), FeedState::Subscribing);

    handler
        .feed(&mut runtime, DomainEvent::SlotTick(chain_tick(SLOT + 2)))
        .await;
    assert_eq!(address_state(&feeds, &address), FeedState::Live);
    tokio::time::sleep(Duration::from_millis(60)).await;
    runtime.sweep_stale_datatypes();
    assert_eq!(
        address_state(&feeds, &address),
        FeedState::Stale,
        "silence after resumed data is still reported"
    );
}
