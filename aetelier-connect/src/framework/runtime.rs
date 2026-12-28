//! Reconstruction runtime: drives per-`(venue, symbol)` `SourcedOrderbook` +
//! `SourcedTradebook` from an adapter's multiplexed `DomainEvent` stream and
//! emits synchronizer-ready events.
//!
//! One adapter socket can carry many symbols; each book seeds, gaps, and
//! re-seeds independently. For REST-seeded venues a book buffers its deltas
//! until its snapshot arrives, discards deltas at or below the snapshot id,
//! applies the rest in order, then streams; trades pass straight through. A
//! continuity gap re-fetches that book's seed and reconciles.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use tokio::sync::{mpsc, watch};

use crate::errors::ExchangeError;
use aetelier_types::Instrument;
use aetelier_types::orderbooks::{NormalizedDelta, Orderbook};
use aetelier_types::trades::Trade;
use aetelier_types::trading_pair::TradingPair;

use super::budget::SourceMetrics;
use super::feed::{FeedDatatype, SharedFeedSet};
use super::model::{
    DomainEvent, ReconstructionModel, RecoveryAction, SourcedOrderbook, SourcedTradebook,
    TradeApply,
};
use super::rest::RestSnapshot;
use super::slotbook::{SlotGap, SlotTick};
use super::symbol::{ConfiguredPairs, SymbolCodec};
use crate::synchronizers::capture_levels;
use aetelier_types::config::markets::market_config::{DeclaredDatatype, DeclaredSet};

/// A reconstructed event ready to feed a `MarketSynchronizer`.
pub enum ReconstructedEvent {
    /// Full reconstructed book after applying an update.
    Book {
        pair: TradingPair,
        ts_us: u64,
        book: Orderbook,
    },
    /// A public trade print.
    Trade(Trade),
    FundingRate(aetelier_types::funding::FundingRate),
    OpenInterest(aetelier_types::open_interest::OpenInterest),
    FundingSettlement(aetelier_types::funding::FundingSettlement),
    Transaction(Box<aetelier_types::onchain::Transaction>),
    SlotTick(SlotTick),
    SlotGap(SlotGap),
    ConnectionLost {
        reason: String,
    },
    ConnectionResumed,
}

/// Why the runtime loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeOutcome {
    /// The event stream closed or shutdown fired — normal teardown.
    Finished,
    /// A self-seeded book lost continuity and can only recover by resubscribing.
    /// The caller should reconnect the socket (a fresh subscribe re-seeds).
    ResyncRequired,
}

/// Result of a per-pair seed fetch, tagged by the pair it seeds.
type SeedResult = (TradingPair, Result<NormalizedDelta, ExchangeError>);

/// Cap on a pair's buffered deltas while awaiting a seed. Beyond this the
/// oldest are dropped (they would be discarded at the next seed anyway), so a
/// slow/failing seed cannot grow memory without bound.
const MAX_BUFFERED_DELTAS: usize = 100_000;

/// Cap on consecutive re-seed attempts for one pair before giving up (prevents
/// a re-seed storm against a persistently lagging snapshot).
const MAX_RESEEDS: u32 = 8;

/// Linear backoff base for retrying a FAILED seed fetch (attempt n waits
/// n * base, capped) — venue-friendly against transient REST 429s/timeouts
/// while the reseed budget still bounds the total attempts.
const SEED_RETRY_BASE: Duration = Duration::from_millis(250);
/// Cap on the seed-retry backoff.
const SEED_RETRY_CAP: Duration = Duration::from_secs(2);

const IN_BAND_SEED_DEADLINE: Duration = Duration::from_secs(10);
const SEED_DEADLINE_TICK: Duration = Duration::from_secs(1);

const HEARTBEAT_TICK: Duration = Duration::from_secs(60);

/// A datatype is judged silent only after this many of its venue-declared
/// publication intervals pass with no event. Stated as a multiple so the
/// deadline stays anchored to the venue's own guarantee rather than a minted
/// number; two intervals means one whole publication may be missed before the
/// feed is called stale.
const STALE_CADENCE_MULTIPLE: u32 = 2;

/// How often the cadence envelopes are swept. Bounded above by the shortest
/// declared cadence in practice; a sweep is a map scan over live pairs.
const CADENCE_SWEEP_TICK: Duration = Duration::from_secs(1);

/// Routing mode for a pair's incoming book deltas. This is NOT the book's
/// truth — sync state lives in `OrderBookState` on the book itself.
enum Phase {
    /// Awaiting the seed snapshot; book deltas accumulate here.
    Buffering(VecDeque<NormalizedDelta>),
    /// Deltas route directly to `book.apply` (seeded, or deliberately
    /// best-effort when no seeder exists).
    Passthrough,
}

/// Per-pair reconstruction state.
struct PairBook {
    /// Venue wire symbol passed to the REST seeder (e.g. `"BTCUSDT"`).
    wire: String,
    book: SourcedOrderbook,
    trades: SourcedTradebook,
    phase: Phase,
    buffering_since: Option<Instant>,
    buffer_overflowed: bool,
    /// A seed fetch is in flight for this pair.
    seeding: bool,
    /// Consecutive re-seed attempts since the last clean reconcile.
    reseeds: u32,
    /// Exchange event time (UTC epoch µs) of the last applied update; 0 if unknown.
    last_ts: u64,
    /// Local receipt time (UTC epoch µs) of the last applied update.
    last_local_ts: u64,
    /// Connection ping/pong round-trip (µs) at the last applied update.
    last_rtt: u64,
}

/// Drives reconstruction for one adapter socket across one or more symbols.
pub struct SourceRuntime {
    exchange: String,
    codec: SymbolCodec,
    pairs: ConfiguredPairs,
    needs_rest: bool,
    seeds_out_of_band: bool,
    declared: DeclaredSet,
    undeclared_warned: std::collections::BTreeSet<DeclaredDatatype>,
    books: HashMap<TradingPair, PairBook>,
    /// Shared worker counter handle: gaps/resyncs/checksum failures bump here.
    metrics: SourceMetrics,
    /// Worker's shared feed set; when attached, the runtime drives the
    /// per-(instrument, datatype) Live/Resubscribing transitions.
    feeds: Option<SharedFeedSet>,
    /// Instruments already marked Live this runtime, so the hot path takes
    /// the feeds lock only on an actual transition.
    live_orders: HashSet<Instrument>,
    live_trades: HashSet<Instrument>,
    live_funding: HashSet<Instrument>,
    live_oi: HashSet<Instrument>,
    live_transactions: HashSet<Instrument>,
    tracked: HashSet<Instrument>,
    reconnecting: bool,
    /// Worker-owned cross-reconnect trade-sequence carry (see
    /// [`Self::with_trade_seq_carry`]).
    trade_seq_carry: Option<Arc<std::sync::Mutex<HashMap<TradingPair, u64>>>>,
    /// Venue-guaranteed publication cadence per datatype. Absent datatypes are
    /// never judged silent.
    datatype_cadence: HashMap<FeedDatatype, Duration>,
    /// Last event instant per `(instrument, datatype)`, for the cadence sweep.
    last_seen: HashMap<(Instrument, FeedDatatype), tokio::time::Instant>,
}

impl SourceRuntime {
    /// Build a runtime for `wire_symbols` (decoded via `codec` to pairs, or to
    /// instruments for a stream model). Symbols that fail to decode are skipped.
    /// `metrics` is the worker's shared counter handle.
    pub fn new(
        exchange: impl Into<String>,
        codec: SymbolCodec,
        wire_symbols: Vec<String>,
        model: ReconstructionModel,
        recovery: RecoveryAction,
        metrics: SourceMetrics,
        declared: DeclaredSet,
    ) -> Self {
        Self::with_pairs(
            exchange,
            codec,
            ConfiguredPairs::default(),
            wire_symbols,
            model,
            recovery,
            metrics,
            declared,
        )
    }

    pub fn with_pairs(
        exchange: impl Into<String>,
        codec: SymbolCodec,
        pairs: ConfiguredPairs,
        wire_symbols: Vec<String>,
        model: ReconstructionModel,
        recovery: RecoveryAction,
        metrics: SourceMetrics,
        declared: DeclaredSet,
    ) -> Self {
        let book_active = declared.contains(DeclaredDatatype::Orderbook);
        let needs_rest = model.needs_rest() && book_active;
        let seeds_out_of_band = model.seeds_out_of_band() && book_active;
        let requested = wire_symbols.len();
        let mut books = HashMap::new();
        let mut tracked = HashSet::new();
        for wire in wire_symbols {
            if !model.reconstructs_books() {
                match pairs.decode_instrument(&codec, &wire) {
                    Some(instrument) => {
                        tracked.insert(instrument);
                    }
                    None => {
                        tracing::warn!(symbol = %wire, "runtime.symbol_undecodable_skipped");
                    }
                }
                continue;
            }
            let Some(pair) = pairs.decode(&codec, &wire) else {
                tracing::warn!(symbol = %wire, "runtime.symbol_undecodable_skipped");
                continue;
            };
            let phase = if seeds_out_of_band {
                Phase::Buffering(VecDeque::new())
            } else {
                Phase::Passthrough
            };
            books.insert(
                pair.clone(),
                PairBook {
                    wire,
                    book: SourcedOrderbook::new(pair.clone(), model.clone(), recovery),
                    trades: SourcedTradebook::new(pair),
                    phase,
                    buffering_since: seeds_out_of_band.then(Instant::now),
                    buffer_overflowed: false,
                    seeding: false,
                    reseeds: 0,
                    last_ts: 0,
                    last_local_ts: 0,
                    last_rtt: 0,
                },
            );
        }
        if books.is_empty() && tracked.is_empty() && requested > 0 {
            tracing::error!(requested, "runtime.no_decodable_symbols");
        }
        Self {
            exchange: exchange.into(),
            codec,
            pairs,
            needs_rest,
            seeds_out_of_band,
            declared,
            undeclared_warned: std::collections::BTreeSet::new(),
            books,
            metrics,
            feeds: None,
            live_orders: HashSet::new(),
            live_trades: HashSet::new(),
            live_funding: HashSet::new(),
            live_oi: HashSet::new(),
            live_transactions: HashSet::new(),
            tracked,
            reconnecting: false,
            trade_seq_carry: None,
            datatype_cadence: HashMap::new(),
            last_seen: HashMap::new(),
        }
    }

    /// Attach the worker's shared `FeedSet`; the runtime then records
    /// per-feed Live/Resubscribing as books seed, gap, and reconcile.
    /// Declare the venue-guaranteed cadence for a datatype. Only declared
    /// datatypes can be marked stale; everything else is behaviourally
    /// unchanged no matter how long it stays quiet.
    pub fn with_datatype_cadence(
        mut self,
        cadences: impl IntoIterator<Item = (FeedDatatype, Duration)>,
    ) -> Self {
        self.datatype_cadence.extend(cadences);
        self
    }

    pub fn with_feeds(mut self, feeds: SharedFeedSet) -> Self {
        self.feeds = Some(feeds);
        self
    }

    /// Attach the worker's cross-reconnect trade-sequence carry. Each pair's
    /// tradebook seeds its continuity pointer from the map (so the first
    /// trade after a reconnect is checked against the pre-disconnect
    /// position — an outage's lost prints get counted by the same exact
    /// arithmetic), and writes its position back as trades apply.
    pub fn with_trade_seq_carry(
        mut self,
        carry: Arc<std::sync::Mutex<HashMap<TradingPair, u64>>>,
    ) -> Self {
        if let Ok(map) = carry.lock() {
            for (pair, b) in self.books.iter_mut() {
                let seed = map.get(pair).copied();
                let fresh = SourcedTradebook::new(pair.clone()).with_last_seq(seed);
                b.trades = fresh;
            }
        }
        self.trade_seq_carry = Some(carry);
        self
    }

    /// Arm the configured order-book depth (TOML `datatypes.orderbook.depth`)
    /// on every reconstructed book. This auto-wires the framework / persistence
    /// path so a standalone `OrderbookDelta` prunes to the subscribed depth
    /// without a manual `with_max_depth`. Checksum venues keep their recipe
    /// depth (see [`SourcedOrderbook::arm_config_depth`]); `None` keeps the
    /// full book.
    pub fn with_max_depth(mut self, max_depth: Option<usize>) -> Self {
        for pair_book in self.books.values_mut() {
            pair_book.book.arm_config_depth(max_depth);
        }
        self
    }

    /// Number of tracked instruments.
    pub fn len(&self) -> usize {
        self.books.len() + self.tracked.len()
    }

    pub fn is_empty(&self) -> bool {
        self.books.is_empty() && self.tracked.is_empty()
    }

    /// Consume `events` (an adapter's `DomainEvent` output), reconstruct each
    /// pair's book, and emit `ReconstructedEvent`s on `out` until the stream
    /// ends or `shutdown` fires. `seeder` is required when the model needs a
    /// REST seed; a continuity gap re-fetches that pair's seed and reconciles.
    pub async fn run(
        mut self,
        mut events: mpsc::Receiver<DomainEvent>,
        seeder: Option<Arc<dyn RestSnapshot>>,
        out: mpsc::Sender<ReconstructedEvent>,
        mut shutdown: watch::Receiver<bool>,
    ) -> RuntimeOutcome {
        let (seed_tx, mut seed_rx) =
            mpsc::channel::<SeedResult>(self.books.len() * 2 + 1);
        let mut in_flight = 0usize;

        // Kick off the initial seed for every pair.
        if self.needs_rest {
            match seeder.as_ref() {
                Some(s) => {
                    let to_seed: Vec<(TradingPair, String)> = self
                        .books
                        .iter()
                        .map(|(p, b)| (p.clone(), b.wire.clone()))
                        .collect();
                    for (pair, wire) in to_seed {
                        spawn_seed(pair.clone(), wire, s, &seed_tx, Duration::ZERO);
                        if let Some(b) = self.books.get_mut(&pair) {
                            b.seeding = true;
                        }
                        in_flight += 1;
                    }
                }
                None => {
                    // Cannot reconstruct without a seed; don't buffer forever.
                    tracing::error!(
                        exchange = %self.exchange,
                        "runtime.needs_rest_without_seeder"
                    );
                    for b in self.books.values_mut() {
                        b.phase = Phase::Passthrough;
                    }
                }
            }
        }

        let mut events_done = false;
        let mut resync = false;
        let awaits_in_band_seed = self.seeds_out_of_band && !self.needs_rest;
        let mut seed_deadline = tokio::time::interval(SEED_DEADLINE_TICK);
        seed_deadline.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut heartbeat = tokio::time::interval(HEARTBEAT_TICK);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut cadence_sweep = tokio::time::interval(CADENCE_SWEEP_TICK);
        cadence_sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if events_done && in_flight == 0 {
                break;
            }
            tokio::select! {
                biased;

                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }

                _ = cadence_sweep.tick() => {
                    self.sweep_stale_datatypes();
                }

                _ = heartbeat.tick() => {
                    let s = self.metrics.snapshot();
                    tracing::info!(
                        exchange = %self.exchange,
                        msgs = s.msgs,
                        reconnects = s.reconnects,
                        gaps = s.gaps,
                        resyncs = s.resyncs,
                        decode_err = s.decode_err,
                        trade_gaps = s.trade_gaps,
                        "framework.heartbeat"
                    );
                }

                maybe = events.recv(), if !events_done => match maybe {
                    Some(ev) => match self
                        .handle_event(ev, &out, &seeder, &seed_tx, &mut in_flight)
                        .await
                    {
                        Ok(true) => {
                            resync = true; // self-seed gap → caller reconnects
                            break;
                        }
                        Ok(false) => {}
                        Err(()) => return RuntimeOutcome::Finished,
                    },
                    None => events_done = true,
                },

                Some((pair, result)) = seed_rx.recv() => {
                    in_flight -= 1;
                    if let Some(b) = self.books.get_mut(&pair) {
                        b.seeding = false;
                    }
                    match result {
                        Ok(snapshot) => {
                            match self
                                .apply_seed(&pair, snapshot, &out, &seeder, &seed_tx, &mut in_flight)
                                .await
                            {
                                Ok(true) => {
                                    resync = true; // reseed budget exhausted → reconnect
                                    break;
                                }
                                Ok(false) => {}
                                Err(()) => return RuntimeOutcome::Finished,
                            }
                        }
                        Err(e) => {
                            // The buffer is RETAINED: recovery is policy-driven
                            // (retry ladder below), never delta-driven — a quiet
                            // stream must not strand an unseeded book.
                            self.metrics.bump_resyncs();
                            let attempts = self
                                .books
                                .get(&pair)
                                .map(|b| b.reseeds)
                                .unwrap_or(MAX_RESEEDS);
                            if attempts < MAX_RESEEDS {
                                let delay =
                                    SEED_RETRY_BASE.saturating_mul(attempts + 1).min(SEED_RETRY_CAP);
                                tracing::warn!(
                                    error = %e,
                                    pair = %pair,
                                    attempt = attempts + 1,
                                    delay_ms = delay.as_millis() as u64,
                                    "runtime.seed_fetch_failed_retrying"
                                );
                                self.request_reseed(&pair, &seeder, &seed_tx, &mut in_flight, delay);
                            } else {
                                // Retry budget exhausted against a failing
                                // seeder: reconnect for a fresh runtime (the
                                // cap resets) instead of stranding the book.
                                tracing::error!(
                                    error = %e,
                                    pair = %pair,
                                    "runtime.seed_fetch_exhausted_reconnecting"
                                );
                                self.metrics.bump_reseed_exhausted();
                                resync = true;
                                break;
                            }
                        }
                    }
                }

                _ = seed_deadline.tick(), if awaits_in_band_seed => {
                    if self.in_band_seed_expired() {
                        resync = true;
                        break;
                    }
                }
            }
        }
        if in_flight > 0 {
            // Shutdown/resync exit with seed fetches still in flight: they
            // are abandoned, never applied. Counted so a "seed requested but
            // no book appeared" window is attributable.
            self.metrics.add_seeds_abandoned(in_flight as u64);
            tracing::warn!(
                exchange = %self.exchange,
                abandoned = in_flight,
                "runtime.seeds_abandoned_on_exit"
            );
        }
        if resync {
            RuntimeOutcome::ResyncRequired
        } else {
            RuntimeOutcome::Finished
        }
    }

    /// Route one decoded event to its pair's book. `Ok(true)` = a self-seeded
    /// book gapped and the socket must be reconnected; `Err(())` = output closed.
    async fn handle_event(
        &mut self,
        ev: DomainEvent,
        out: &mpsc::Sender<ReconstructedEvent>,
        seeder: &Option<Arc<dyn RestSnapshot>>,
        seed_tx: &mpsc::Sender<SeedResult>,
        in_flight: &mut usize,
    ) -> Result<bool, ()> {
        let needs_rest = self.needs_rest;
        match ev {
            DomainEvent::Book(mut delta) => {
                if !self.declared.contains(DeclaredDatatype::Orderbook) {
                    self.metrics.bump_undeclared_dropped();
                    if self.undeclared_warned.insert(DeclaredDatatype::Orderbook) {
                        tracing::warn!(
                            exchange = %self.exchange,
                            datatype = "orderbook",
                            "runtime.undeclared_event_dropped"
                        );
                    }
                    return Ok(false);
                }
                let Some(pair) = self.pairs.decode(&self.codec, &delta.symbol) else {
                    return Ok(false);
                };
                // Stamp the canonical pair symbol so the book's symbol check
                // (`OrderbookDelta::process`) matches regardless of the venue
                // wire form — e.g. Gate.io's `BTC_USDT` parses to a non-canonical
                // pair, while `BTCUSDT` (Bitget) doesn't parse at all.
                delta.symbol = pair.to_canonical();
                if delta.is_snapshot
                    && self
                        .books
                        .get(&pair)
                        .is_some_and(|b| matches!(b.phase, Phase::Buffering(_)))
                {
                    return self
                        .apply_seed(&pair, delta, out, seeder, seed_tx, in_flight)
                        .await;
                }
                let can_reseed = seeder.is_some();
                let mut reseed = false;
                let mut resync = false;
                let mut applied = false;
                {
                    let Some(b) = self.books.get_mut(&pair) else {
                        return Ok(false); // untracked symbol on a shared socket
                    };
                    match &mut b.phase {
                        Phase::Buffering(buf) => {
                            if buf.len() >= MAX_BUFFERED_DELTAS {
                                if !b.buffer_overflowed {
                                    b.buffer_overflowed = true;
                                    tracing::warn!(
                                        pair = %pair,
                                        cap = MAX_BUFFERED_DELTAS,
                                        "runtime.seed_buffer_overflow_dropping_oldest"
                                    );
                                }
                                buf.pop_front(); // drop oldest; discarded at seed anyway
                            }
                            buf.push_back(delta);
                        }
                        Phase::Passthrough => match b.book.apply(delta.clone()) {
                            Ok(_) => {
                                if delta.source_orderbook_ts_us > 0 {
                                    b.last_ts = delta.source_orderbook_ts_us;
                                }
                                b.last_local_ts = delta.local_orderbook_ts_us;
                                b.last_rtt = delta.source_orderbook_rtt_us;
                                emit_book(
                                    &self.exchange,
                                    &pair,
                                    &b.book,
                                    book_ts(b),
                                    b.last_ts,
                                    b.last_local_ts,
                                    b.last_rtt,
                                    out,
                                )
                                .await
                                .map_err(|_| ())?;
                                applied = true;
                            }
                            Err(resync_e) if can_reseed && b.reseeds < MAX_RESEEDS => {
                                tracing::warn!(reason = %resync_e.reason, pair = %pair, "runtime.book_gapped_reseeding");
                                self.metrics.bump_gaps();
                                if resync_e.reason.is_checksum() {
                                    self.metrics.bump_checksum_fail();
                                }
                                self.metrics.bump_resyncs();
                                let mut q = VecDeque::new();
                                q.push_back(delta);
                                b.phase = Phase::Buffering(q);
                                b.buffering_since = Some(Instant::now());
                                reseed = true;
                            }
                            Err(resync_e) if !needs_rest => {
                                // Self-seeded book: the only re-seed is a fresh
                                // subscribe, so ask the caller to reconnect.
                                tracing::warn!(reason = %resync_e.reason, pair = %pair, "runtime.book_gapped_resync");
                                self.metrics.bump_gaps();
                                if resync_e.reason.is_checksum() {
                                    self.metrics.bump_checksum_fail();
                                }
                                self.metrics.bump_resyncs();
                                resync = true;
                            }
                            Err(resync_e) => {
                                // REST venue past the reseed cap (or with no
                                // seeder): a known-bad book never keeps
                                // applying deltas — reconnect. The fresh
                                // runtime re-seeds and resets the cap; the
                                // worker's jittered backoff paces retries.
                                tracing::warn!(reason = %resync_e.reason, pair = %pair, "runtime.book_gapped_reseed_exhausted_reconnecting");
                                self.metrics.bump_gaps();
                                if resync_e.reason.is_checksum() {
                                    self.metrics.bump_checksum_fail();
                                }
                                self.metrics.bump_resyncs();
                                resync = true;
                            }
                        },
                    }
                }
                if applied {
                    self.note_live(&Instrument::Pair(pair.clone()), FeedDatatype::Orders);
                }
                if reseed {
                    self.note_resubscribing(&pair);
                    self.request_reseed(
                        &pair,
                        seeder,
                        seed_tx,
                        in_flight,
                        Duration::ZERO,
                    );
                }
                Ok(resync)
            }
            DomainEvent::ConnectionGap { dropped } => {
                // The adapter proved messages left this socket undelivered
                // (Coinbase's connection-wide counter — no per-book predicate
                // can see it). Every book on the source is suspect: gap them
                // and clear eagerly (nothing large is held across the
                // reconnect), drop any seed buffers, and hand the caller the
                // resync. Once per connection by construction — the resync
                // tears the socket down — so the worker's jittered reconnect
                // backoff is what paces retries under a chronically lossy
                // link (no storm).
                tracing::warn!(
                    exchange = %self.exchange,
                    dropped,
                    "runtime.connection_gap_resync"
                );
                self.metrics.bump_gaps();
                self.metrics.bump_resyncs();
                // The tracker's count is exact (dense per-book or reconciled
                // connection counter) — feed the coverage ledger.
                self.metrics.add_deltas_missed(dropped);
                for b in self.books.values_mut() {
                    b.book.force_gap();
                    b.phase = Phase::Passthrough;
                    b.buffering_since = None;
                }
                Ok(true)
            }
            DomainEvent::Trade { trade, sequence } => {
                if !self.declared.contains(DeclaredDatatype::Trades) {
                    self.metrics.bump_undeclared_dropped();
                    if self.undeclared_warned.insert(DeclaredDatatype::Trades) {
                        tracing::warn!(
                            exchange = %self.exchange,
                            datatype = "trades",
                            "runtime.undeclared_event_dropped"
                        );
                    }
                    return Ok(false);
                }
                // The runtime's tracked set is authoritative for this socket.
                let Some(b) = self.books.get_mut(&trade.pair) else {
                    return Ok(false); // untracked pair — drop
                };
                let pair = trade.pair.clone();
                // A sequenced trade proves this source's loss accounting is
                // EXACT (dense id armed at the adapter); unarmed venues stay
                // at the Estimated default set at spawn.
                if sequence.is_some() {
                    self.metrics.set_trade_loss_confidence(
                        crate::framework::budget::TradeLossConfidence::Exact,
                    );
                }
                match b.trades.apply(trade.clone(), sequence) {
                    TradeApply::GappedApplied { missed } => {
                        // A trade gap is a permanent, countable loss — no
                        // re-seed path exists for historical prints, so it
                        // is accounted, never escalated to a reconnect.
                        self.metrics.bump_trade_gaps();
                        self.metrics.add_trades_lost(missed);
                        tracing::warn!(
                            pair = %pair,
                            missed,
                            "runtime.trade_gap_prints_lost"
                        );
                    }
                    TradeApply::Applied | TradeApply::Duplicate => {}
                }
                // Persist the continuity position so the NEXT connection's
                // tradebook seeds from it (cross-reconnect exact accounting).
                if let Some(carry) = &self.trade_seq_carry
                    && let Some(last) = b.trades.last_seq()
                    && let Ok(mut map) = carry.lock()
                {
                    map.insert(pair.clone(), last);
                }
                out.send(ReconstructedEvent::Trade(trade))
                    .await
                    .map_err(|_| ())?;
                self.note_live(&Instrument::Pair(pair), FeedDatatype::Trades);
                Ok(false)
            }
            DomainEvent::FundingRate(fr) => {
                if !self.declared.contains(DeclaredDatatype::FundingRates) {
                    self.metrics.bump_undeclared_dropped();
                    if self
                        .undeclared_warned
                        .insert(DeclaredDatatype::FundingRates)
                    {
                        tracing::warn!(
                            exchange = %self.exchange,
                            datatype = "funding_rates",
                            "runtime.undeclared_event_dropped"
                        );
                    }
                    return Ok(false);
                }
                let pair = fr.pair.clone();
                out.send(ReconstructedEvent::FundingRate(fr))
                    .await
                    .map_err(|_| ())?;
                self.note_live(&Instrument::Pair(pair), FeedDatatype::FundingRates);
                Ok(false)
            }
            DomainEvent::OpenInterest(oi) => {
                if !self.declared.contains(DeclaredDatatype::OpenInterest) {
                    self.metrics.bump_undeclared_dropped();
                    if self
                        .undeclared_warned
                        .insert(DeclaredDatatype::OpenInterest)
                    {
                        tracing::warn!(
                            exchange = %self.exchange,
                            datatype = "open_interest",
                            "runtime.undeclared_event_dropped"
                        );
                    }
                    return Ok(false);
                }
                let pair = oi.pair.clone();
                out.send(ReconstructedEvent::OpenInterest(oi))
                    .await
                    .map_err(|_| ())?;
                self.note_live(&Instrument::Pair(pair), FeedDatatype::OpenInterest);
                Ok(false)
            }
            DomainEvent::FundingSettlement(fs) => {
                if !self.declared.contains(DeclaredDatatype::FundingRates) {
                    self.metrics.bump_undeclared_dropped();
                    return Ok(false);
                }
                out.send(ReconstructedEvent::FundingSettlement(fs))
                    .await
                    .map_err(|_| ())?;
                Ok(false)
            }
            DomainEvent::Transaction(tx) => {
                if !self.declared.contains(DeclaredDatatype::Transactions) {
                    self.metrics.bump_undeclared_dropped();
                    if self
                        .undeclared_warned
                        .insert(DeclaredDatatype::Transactions)
                    {
                        tracing::warn!(
                            exchange = %self.exchange,
                            datatype = "transactions",
                            "runtime.undeclared_event_dropped"
                        );
                    }
                    return Ok(false);
                }
                if !self.tracked.contains(&Instrument::Address(tx.address)) {
                    return Ok(false);
                }
                out.send(ReconstructedEvent::Transaction(tx))
                    .await
                    .map_err(|_| ())?;
                Ok(false)
            }
            DomainEvent::SlotTick(tick) => {
                out.send(ReconstructedEvent::SlotTick(tick))
                    .await
                    .map_err(|_| ())?;
                if self.declared.contains(DeclaredDatatype::Transactions) {
                    let tracked = std::mem::take(&mut self.tracked);
                    for instrument in &tracked {
                        self.note_live(instrument, FeedDatatype::Transactions);
                    }
                    self.tracked = tracked;
                }
                Ok(false)
            }
            DomainEvent::SlotGap(gap) => {
                self.metrics.bump_slot_gaps();
                self.metrics.add_blocks_lost(gap.blocks_lost());
                tracing::warn!(
                    exchange = %self.exchange,
                    prev_slot = gap.prev_slot,
                    next_slot = gap.next_slot,
                    blocks_lost = gap.blocks_lost(),
                    "runtime.slot_gap_blocks_lost"
                );
                out.send(ReconstructedEvent::SlotGap(gap))
                    .await
                    .map_err(|_| ())?;
                Ok(false)
            }
            DomainEvent::ConnectionLost { reason } => {
                if !self.reconnecting {
                    self.reconnecting = true;
                    self.live_orders.clear();
                    self.live_trades.clear();
                    self.live_funding.clear();
                    self.live_oi.clear();
                    self.live_transactions.clear();
                    self.last_seen.clear();
                    if let Some(feeds) = &self.feeds
                        && let Ok(mut fs) = feeds.lock()
                    {
                        fs.mark_all_reconnecting();
                    }
                }
                out.send(ReconstructedEvent::ConnectionLost { reason })
                    .await
                    .map_err(|_| ())?;
                Ok(false)
            }
            DomainEvent::ConnectionResumed => {
                if self.reconnecting {
                    self.reconnecting = false;
                    if let Some(feeds) = &self.feeds
                        && let Ok(mut fs) = feeds.lock()
                    {
                        fs.mark_all_subscribing();
                    }
                }
                out.send(ReconstructedEvent::ConnectionResumed)
                    .await
                    .map_err(|_| ())?;
                Ok(false)
            }
        }
    }

    /// Seed one pair's book, then reconcile + replay its buffer. Re-seeds again
    /// if a replayed delta still gaps.
    async fn apply_seed(
        &mut self,
        pair: &TradingPair,
        mut snapshot: NormalizedDelta,
        out: &mpsc::Sender<ReconstructedEvent>,
        seeder: &Option<Arc<dyn RestSnapshot>>,
        seed_tx: &mpsc::Sender<SeedResult>,
        in_flight: &mut usize,
    ) -> Result<bool, ()> {
        // Canonicalize the seed symbol so the book's symbol check passes for
        // venues whose REST/wire form is non-canonical (e.g. Bitso `btc_usdt`,
        // Gate.io `BTC_USDT`). Mirrors the live-diff path (`delta.symbol =
        // pair.to_canonical()`). Without this the seed is rejected with a symbol
        // mismatch and the book never initializes — every diff gap-dropped.
        snapshot.symbol = pair.to_canonical();
        let snap_id = snapshot.update_id;
        let snap_ts = snapshot.source_orderbook_ts_us;
        let snap_local = snapshot.local_orderbook_ts_us;
        let snap_rtt = snapshot.source_orderbook_rtt_us;
        let can_reseed = seeder.is_some();
        let mut reseed = false;
        let mut resync = false;
        let mut applied = false;
        {
            let Some(b) = self.books.get_mut(pair) else {
                return Ok(false);
            };
            if let Err(e) = b.book.apply(snapshot) {
                tracing::warn!(reason = %e.reason, pair = %pair, "runtime.seed_apply_failed");
                if can_reseed && b.reseeds < MAX_RESEEDS {
                    self.metrics.bump_resyncs();
                    reseed = true; // keep the buffer; try a fresh seed
                } else {
                    // Reseed budget exhausted: reconnect for a fresh runtime
                    // (cap resets) instead of running an unseeded book.
                    self.metrics.bump_resyncs();
                    self.metrics.bump_reseed_exhausted();
                    resync = true;
                }
            } else {
                if snap_ts > 0 {
                    b.last_ts = snap_ts;
                }
                b.last_local_ts = snap_local;
                b.last_rtt = snap_rtt;
                emit_book(
                    &self.exchange,
                    pair,
                    &b.book,
                    book_ts(b),
                    b.last_ts,
                    b.last_local_ts,
                    b.last_rtt,
                    out,
                )
                .await?;
                applied = true;

                let buffered = match std::mem::replace(&mut b.phase, Phase::Passthrough) {
                    Phase::Buffering(buf) => buf,
                    Phase::Passthrough => VecDeque::new(),
                };
                b.buffering_since = None;
                b.buffer_overflowed = false;
                let mut it = buffered.into_iter();
                let mut gapped = false;
                while let Some(delta) = it.next() {
                    if delta.update_id <= snap_id {
                        continue; // covered by the snapshot
                    }
                    match b.book.apply(delta.clone()) {
                        Ok(_) => {
                            if delta.source_orderbook_ts_us > 0 {
                                b.last_ts = delta.source_orderbook_ts_us;
                            }
                            b.last_local_ts = delta.local_orderbook_ts_us;
                            b.last_rtt = delta.source_orderbook_rtt_us;
                            emit_book(
                                &self.exchange,
                                pair,
                                &b.book,
                                book_ts(b),
                                b.last_ts,
                                b.last_local_ts,
                                b.last_rtt,
                                out,
                            )
                            .await?;
                        }
                        Err(resync_e) => {
                            gapped = true;
                            self.metrics.bump_gaps();
                            if resync_e.reason.is_checksum() {
                                self.metrics.bump_checksum_fail();
                            }
                            if can_reseed && b.reseeds < MAX_RESEEDS {
                                tracing::warn!(reason = %resync_e.reason, pair = %pair, "runtime.book_gapped_reseeding");
                                self.metrics.bump_resyncs();
                                let mut q: VecDeque<NormalizedDelta> = VecDeque::new();
                                q.push_back(delta);
                                q.extend(it); // keep the un-replayed tail
                                while q.len() > MAX_BUFFERED_DELTAS {
                                    q.pop_front();
                                }
                                b.phase = Phase::Buffering(q);
                                b.buffering_since = Some(Instant::now());
                                reseed = true;
                            } else {
                                // Replay gapped past the reseed budget:
                                // reconnect rather than keep a known-bad book.
                                tracing::warn!(reason = %resync_e.reason, pair = %pair, "runtime.book_gapped_reseed_exhausted_reconnecting");
                                self.metrics.bump_resyncs();
                                self.metrics.bump_reseed_exhausted();
                                resync = true;
                            }
                            break;
                        }
                    }
                }
                if !gapped {
                    b.reseeds = 0; // clean reconcile — recovered
                }
            }
        }
        if applied {
            self.note_live(&Instrument::Pair(pair.clone()), FeedDatatype::Orders);
        }
        if reseed {
            self.note_resubscribing(pair);
            self.request_reseed(pair, seeder, seed_tx, in_flight, Duration::ZERO);
        }
        Ok(resync)
    }

    /// Mark every `(instrument, datatype)` whose declared cadence envelope has
    /// elapsed without an event. Datatype-scoped: the socket and its sibling
    /// feeds are untouched.
    fn sweep_stale_datatypes(&mut self) {
        if self.feeds.is_none() || self.datatype_cadence.is_empty() {
            return;
        }
        let now = tokio::time::Instant::now();
        let overdue: Vec<(Instrument, FeedDatatype)> = self
            .last_seen
            .iter()
            .filter(|((_, datatype), seen)| {
                self.datatype_cadence.get(datatype).is_some_and(|cadence| {
                    now.duration_since(**seen) > *cadence * STALE_CADENCE_MULTIPLE
                })
            })
            .map(|((instrument, datatype), _)| (instrument.clone(), *datatype))
            .collect();
        if overdue.is_empty() {
            return;
        }
        if let Some(feeds) = &self.feeds
            && let Ok(mut fs) = feeds.lock()
        {
            for (instrument, datatype) in overdue {
                tracing::warn!(
                    exchange = %self.exchange,
                    pair = %instrument,
                    ?datatype,
                    "runtime.datatype_silent_past_declared_cadence"
                );
                fs.mark_stale(&instrument, datatype);
            }
        }
    }

    /// Record the first data for `(instrument, datatype)` on the shared feed set.
    fn note_live(&mut self, instrument: &Instrument, datatype: FeedDatatype) {
        if self.reconnecting {
            return;
        }
        if self.datatype_cadence.contains_key(&datatype) {
            self.last_seen
                .insert((instrument.clone(), datatype), tokio::time::Instant::now());
        }
        if self.feeds.is_none() {
            return;
        }
        let set = match datatype {
            FeedDatatype::Orders => &mut self.live_orders,
            FeedDatatype::Trades => &mut self.live_trades,
            FeedDatatype::FundingRates => &mut self.live_funding,
            FeedDatatype::OpenInterest => &mut self.live_oi,
            FeedDatatype::Transactions => &mut self.live_transactions,
        };
        let first_data = !set.contains(instrument);
        if first_data {
            set.insert(instrument.clone());
        }
        let cadence_watched = self.datatype_cadence.contains_key(&datatype);
        if !first_data && !cadence_watched {
            return;
        }
        if let Some(feeds) = &self.feeds
            && let Ok(mut fs) = feeds.lock()
        {
            fs.mark_live(instrument, datatype);
        }
    }

    /// Record a book gap entering recovery on the shared feed set.
    fn note_resubscribing(&mut self, pair: &TradingPair) {
        if self.feeds.is_none() {
            return;
        }
        let instrument = Instrument::Pair(pair.clone());
        self.live_orders.remove(&instrument);
        if let Some(feeds) = &self.feeds
            && let Ok(mut fs) = feeds.lock()
        {
            fs.mark_resubscribing(&instrument, FeedDatatype::Orders);
        }
    }

    fn in_band_seed_expired(&mut self) -> bool {
        let mut expired = false;
        for (pair, b) in self.books.iter() {
            if let Some(since) = b.buffering_since
                && matches!(b.phase, Phase::Buffering(_))
                && since.elapsed() > IN_BAND_SEED_DEADLINE
            {
                tracing::warn!(
                    pair = %pair,
                    waited_ms = since.elapsed().as_millis() as u64,
                    "runtime.in_band_seed_deadline_resync"
                );
                expired = true;
            }
        }
        if expired {
            self.metrics.bump_resyncs();
        }
        expired
    }

    /// Start a fresh seed fetch for `pair` (unless one is already in flight).
    /// `delay` paces the fetch (used by the failed-fetch retry ladder).
    fn request_reseed(
        &mut self,
        pair: &TradingPair,
        seeder: &Option<Arc<dyn RestSnapshot>>,
        seed_tx: &mpsc::Sender<SeedResult>,
        in_flight: &mut usize,
        delay: Duration,
    ) {
        let Some(s) = seeder.as_ref() else {
            return;
        };
        if let Some(b) = self.books.get_mut(pair)
            && !b.seeding
            && b.reseeds < MAX_RESEEDS
        {
            b.seeding = true;
            b.reseeds += 1;
            spawn_seed(pair.clone(), b.wire.clone(), s, seed_tx, delay);
            *in_flight += 1;
        }
    }
}

/// Spawn a detached REST seed fetch that reports its result tagged by `pair`.
/// `delay` paces retries after a failed fetch (zero for first attempts).
fn spawn_seed(
    pair: TradingPair,
    wire: String,
    seeder: &Arc<dyn RestSnapshot>,
    seed_tx: &mpsc::Sender<SeedResult>,
    delay: Duration,
) {
    let s = seeder.clone();
    let tx = seed_tx.clone();
    tokio::spawn(async move {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        // The REST snapshot-seed frame carries no exchange event time, so its
        // local_orderbook_ts_us is defined (per the timestamp model) as the local
        // instant just BEFORE the GET — captured here, right before fetch.
        let pre_get_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0);
        let mut result = s.fetch_snapshot(&wire).await;
        if let Ok(nd) = result.as_mut() {
            nd.local_orderbook_ts_us = pre_get_us;
        }
        let _ = tx.send((pair, result)).await;
    });
}

/// Capture the current book and emit it as a `ReconstructedEvent::Book`.
/// `ts_us` is the exchange event time of the last applied update (the caller
/// passes the pair's `last_ts`, falling back to wall-clock when unknown).
async fn emit_book(
    exchange: &str,
    pair: &TradingPair,
    book: &SourcedOrderbook,
    ts_us: u64,
    source_ts: u64,
    local_us: u64,
    rtt_us: u64,
    out: &mpsc::Sender<ReconstructedEvent>,
) -> Result<(), ()> {
    let (bids, asks) = capture_levels(book.book());
    let mut ob =
        Orderbook::from_levels(0, ts_us, pair.clone(), exchange.to_string(), bids, asks);
    ob.source_orderbook_ts_us = source_ts;
    ob.local_orderbook_ts_us = local_us;
    ob.source_orderbook_rtt_us = rtt_us;
    out.send(ReconstructedEvent::Book {
        pair: pair.clone(),
        ts_us,
        book: ob,
    })
    .await
    .map_err(|_| ())
}

fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// The book timestamp to stamp on emission: the pair's last exchange event
/// time, falling back to wall-clock when the venue gives no event time.
fn book_ts(b: &PairBook) -> u64 {
    if b.last_ts > 0 { b.last_ts } else { now_us() }
}

#[cfg(test)]
mod tests;
