use std::collections::BTreeMap;
use std::str::FromStr;

use aetelier_types::TradingPair;
use aetelier_types::errors::OrderbookError;
use aetelier_types::orderbooks::delta::{NormalizedDelta, OrderbookDelta};
use proptest::prelude::*;
use rust_decimal::Decimal;

const SYMBOL: &str = "BTCUSDT";

type Level = (String, String);

fn level() -> impl Strategy<Value = Level> {
    (0u32..400, 0u32..6).prop_map(|(tick, half_lots)| {
        (
            format!("{}.{:02}", 100 + tick / 100, tick % 100),
            format!("{}.{}", half_lots / 2, (half_lots % 2) * 5),
        )
    })
}

fn levels() -> impl Strategy<Value = Vec<Level>> {
    prop::collection::vec(level(), 0..8)
}

fn frame(
    bids: &[Level],
    asks: &[Level],
    update_id: u64,
    is_snapshot: bool,
) -> NormalizedDelta {
    NormalizedDelta {
        symbol: SYMBOL.to_string(),
        bids: bids.to_vec(),
        asks: asks.to_vec(),
        update_id,
        sequence: 0,
        source_orderbook_ts_us: 0,
        local_orderbook_ts_us: 0,
        source_orderbook_rtt_us: 0,
        checksum: None,
        orders: Vec::new(),
        is_snapshot,
    }
}

fn parsed(level: &Level) -> (Decimal, Decimal) {
    (
        Decimal::from_str(&level.0).expect("generated price parses"),
        Decimal::from_str(&level.1).expect("generated size parses"),
    )
}

#[derive(Default)]
struct Reference {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl Reference {
    fn reset(&mut self, bids: &[Level], asks: &[Level]) {
        self.bids.clear();
        self.asks.clear();
        for (price, size) in bids.iter().map(parsed) {
            if size > Decimal::ZERO {
                self.bids.insert(price, size);
            }
        }
        for (price, size) in asks.iter().map(parsed) {
            if size > Decimal::ZERO {
                self.asks.insert(price, size);
            }
        }
    }

    fn update(&mut self, bids: &[Level], asks: &[Level]) {
        for (price, size) in bids.iter().map(parsed) {
            if size.is_zero() {
                self.bids.remove(&price);
            } else {
                self.bids.insert(price, size);
            }
        }
        for (price, size) in asks.iter().map(parsed) {
            if size.is_zero() {
                self.asks.remove(&price);
            } else {
                self.asks.insert(price, size);
            }
        }
    }

    fn prune(&mut self, max_depth: Option<usize>) {
        let Some(max) = max_depth else { return };
        while self.bids.len() > max {
            self.bids.pop_first();
        }
        while self.asks.len() > max {
            self.asks.pop_last();
        }
    }

    fn bids_from_best(&self) -> Vec<(Decimal, Decimal)> {
        self.bids.iter().rev().map(|(p, s)| (*p, *s)).collect()
    }

    fn asks_from_best(&self) -> Vec<(Decimal, Decimal)> {
        self.asks.iter().map(|(p, s)| (*p, *s)).collect()
    }
}

fn assert_same(
    book: &OrderbookDelta,
    reference: &Reference,
) -> Result<(), TestCaseError> {
    let bids = reference.bids_from_best();
    let asks = reference.asks_from_best();
    prop_assert_eq!(book.top_bids(usize::MAX), bids.clone());
    prop_assert_eq!(book.top_asks(usize::MAX), asks.clone());
    prop_assert_eq!(book.bid_depth(), bids.len());
    prop_assert_eq!(book.ask_depth(), asks.len());
    prop_assert_eq!(book.best_bid(), bids.first().copied());
    prop_assert_eq!(book.best_ask(), asks.first().copied());
    prop_assert!(bids.windows(2).all(|pair| pair[0].0 > pair[1].0));
    prop_assert!(asks.windows(2).all(|pair| pair[0].0 < pair[1].0));
    prop_assert!(
        bids.iter()
            .chain(&asks)
            .all(|(_, size)| *size > Decimal::ZERO)
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn the_orderbook_matches_a_reference_after_every_frame(
        max_depth in prop::option::of(1usize..12),
        seed_bids in levels(),
        seed_asks in levels(),
        frames in prop::collection::vec(
            (levels(), levels(), prop::bool::weighted(0.1)),
            0..24,
        ),
    ) {
        let mut book =
            OrderbookDelta::new(TradingPair::new("BTC", "USDT")).with_max_depth(max_depth);
        let mut reference = Reference::default();

        let seeded = book.process(&frame(&seed_bids, &seed_asks, 1, true));
        prop_assert!(seeded.is_ok());
        reference.reset(&seed_bids, &seed_asks);
        reference.prune(max_depth);
        assert_same(&book, &reference)?;

        for (index, (bids, asks, is_snapshot)) in frames.iter().enumerate() {
            let update_id = index as u64 + 2;
            let applied = book.process(&frame(bids, asks, update_id, *is_snapshot));
            prop_assert!(applied.is_ok());
            if *is_snapshot {
                reference.reset(bids, asks);
            } else {
                reference.update(bids, asks);
            }
            reference.prune(max_depth);
            assert_same(&book, &reference)?;
        }
    }

    #[test]
    fn a_delta_before_any_snapshot_is_refused(bids in levels(), asks in levels()) {
        let mut book = OrderbookDelta::new(TradingPair::new("BTC", "USDT"));
        let refused = book.process(&frame(&bids, &asks, 1, false));
        prop_assert!(matches!(refused, Err(OrderbookError::NotInitialized)));
        prop_assert_eq!(book.bid_depth(), 0);
        prop_assert_eq!(book.ask_depth(), 0);
    }
}
