use std::hint::black_box;

use aetelier_connect::clients::wss::WssDecoder;
use aetelier_connect::framework::Normalizer;
use aetelier_connect::framework::adapters::binance::BinanceNormalizer;
use aetelier_connect::sources::binance::decoder::BinanceDecoder;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

const WS_FRAMES: &str = include_str!("../datasets/binance/btcusdt_depth_trade.jsonl");

fn frames_of(kind: &str) -> Vec<&'static str> {
    let marker = format!("\"e\":\"{kind}\"");
    WS_FRAMES
        .lines()
        .map(str::trim)
        .filter(|frame| frame.contains(&marker))
        .collect()
}

fn bench_kind(c: &mut Criterion, kind: &str) {
    let frames = frames_of(kind);
    assert!(!frames.is_empty(), "the fixture holds {kind} frames");
    let normalizer = BinanceNormalizer::default();
    let mut group = c.benchmark_group(format!("binance_spot_{kind}"));
    group.throughput(Throughput::Elements(frames.len() as u64));
    group.bench_function("decode", |b| {
        b.iter(|| {
            for frame in &frames {
                black_box(
                    BinanceDecoder::decode(black_box(frame))
                        .expect("fixture frame decodes"),
                );
            }
        })
    });
    group.bench_function("decode_normalize", |b| {
        b.iter(|| {
            for frame in &frames {
                let event = BinanceDecoder::decode(black_box(frame))
                    .expect("fixture frame decodes");
                if let Some(event) = event {
                    black_box(normalizer.normalize(event));
                }
            }
        })
    });
    group.finish();
}

fn decode(c: &mut Criterion) {
    bench_kind(c, "trade");
    bench_kind(c, "depthUpdate");
}

criterion_group!(benches, decode);
criterion_main!(benches);
