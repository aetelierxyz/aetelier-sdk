use aetelier_connect::framework::registry::{ExchangeAdapter, registry};
use proptest::prelude::*;
use serde_json::Value;

const BINANCE_FRAMES: &str =
    include_str!("../datasets/binance/btcusdt_depth_trade.jsonl");

fn adapters() -> Vec<&'static dyn ExchangeAdapter> {
    registry().values().copied().collect()
}

fn json_key() -> impl Strategy<Value = String> + Clone {
    prop::sample::select(vec![
        "e",
        "E",
        "s",
        "p",
        "q",
        "b",
        "a",
        "U",
        "u",
        "data",
        "channel",
        "type",
        "event",
        "result",
        "id",
        "arg",
        "topic",
        "ts",
        "action",
        "op",
        "ch",
        "tick",
        "symbol",
        "bids",
        "asks",
        "code",
        "msg",
        "method",
        "params",
        "stream",
        "product_id",
        "events",
    ])
    .prop_map(str::to_string)
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        "[0-9]{1,12}(\\.[0-9]{1,10})?".prop_map(Value::from),
        "[a-zA-Z_./:@-]{0,16}".prop_map(Value::from),
    ];
    leaf.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(Value::from),
            prop::collection::vec((json_key(), inner), 0..6)
                .prop_map(|pairs| Value::Object(pairs.into_iter().collect())),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn no_adapter_panics_on_arbitrary_text(raw in ".{0,400}") {
        for adapter in adapters() {
            let _ = adapter.replay_frame(&raw);
        }
    }

    #[test]
    fn no_adapter_panics_on_arbitrary_json(value in json_value()) {
        let raw = value.to_string();
        for adapter in adapters() {
            let _ = adapter.replay_frame(&raw);
        }
    }

    #[test]
    fn the_binance_adapter_survives_a_cut_or_altered_fixture_frame(
        pick in any::<prop::sample::Index>(),
        cut in any::<prop::sample::Index>(),
        replacement in any::<char>(),
    ) {
        let frames: Vec<&str> = BINANCE_FRAMES.lines().collect();
        let frame = frames[pick.index(frames.len())];
        let at = cut.index(frame.len().max(1));
        let binance = registry()["binance"];
        if let Some(head) = frame.get(..at) {
            let _ = binance.replay_frame(head);
            let mut altered = String::with_capacity(frame.len() + 4);
            altered.push_str(head);
            altered.push(replacement);
            if let Some(tail) = frame.get(at + 1..) {
                altered.push_str(tail);
            }
            let _ = binance.replay_frame(&altered);
        }
    }
}
