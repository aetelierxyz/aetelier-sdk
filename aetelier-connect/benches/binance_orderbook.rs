use std::hint::black_box;

use aetelier_connect::clients::wss::WssDecoder;
use aetelier_connect::sources::binance::decoder::BinanceDecoder;
use aetelier_connect::sources::binance::events::BinanceWssEvent;
use aetelier_connect::sources::binance::responses::orderbooks::BinanceDepthSnapshot;
use aetelier_types::orderbooks::{NormalizedDelta, OrderbookDelta};
use aetelier_types::trading_pair::TradingPair;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};

const WS_FRAMES: &str = include_str!("../datasets/binance/btcusdt_depth_trade.jsonl");
const REST_SNAPSHOT: &str =
    include_str!("../datasets/binance/btcusdt_rest_snapshot.json");
const SYMBOL: &str = "BTCUSDT";

fn fixture() -> (NormalizedDelta, Vec<NormalizedDelta>) {
    let snapshot: BinanceDepthSnapshot =
        serde_json::from_str(REST_SNAPSHOT).expect("fixture snapshot parses");
    let snapshot_id = snapshot.last_update_id;
    let seed = snapshot.to_normalized(SYMBOL);
    let deltas = WS_FRAMES
        .lines()
        .map(str::trim)
        .filter(|frame| !frame.is_empty())
        .filter_map(|frame| {
            match BinanceDecoder::decode(frame).expect("fixture frame decodes") {
                Some(BinanceWssEvent::DepthUpdate(update))
                    if update.last_update_id > snapshot_id =>
                {
                    Some(update.to_normalized())
                }
                _ => None,
            }
        })
        .collect();
    (seed, deltas)
}

fn seeded(seed: &NormalizedDelta) -> OrderbookDelta {
    let mut book = OrderbookDelta::new(TradingPair::new("BTC", "USDT"));
    book.process(seed)
        .expect("fixture snapshot seeds the orderbook");
    book
}

fn orderbook(c: &mut Criterion) {
    let (seed, deltas) = fixture();
    assert!(
        !deltas.is_empty(),
        "the fixture holds deltas past the snapshot"
    );
    let mut group = c.benchmark_group("binance_spot_orderbook");
    group.throughput(Throughput::Elements(1));
    group.bench_function("seed_from_snapshot", |b| {
        b.iter(|| black_box(seeded(black_box(&seed))))
    });
    group.throughput(Throughput::Elements(deltas.len() as u64));
    group.bench_function("apply_deltas", |b| {
        b.iter_batched(
            || seeded(&seed),
            |mut book| {
                for delta in &deltas {
                    black_box(
                        book.process(black_box(delta))
                            .expect("fixture delta applies"),
                    );
                }
                book
            },
            BatchSize::LargeInput,
        )
    });
    group.finish();
}

criterion_group!(benches, orderbook);
criterion_main!(benches);
