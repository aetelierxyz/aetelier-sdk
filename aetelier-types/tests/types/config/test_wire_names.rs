use aetelier_types::config::markets::WorkerManifest;
use aetelier_types::config::markets::market_config::{
    GridFrequency, MarketSnapshotConfig, SyncMode, TimeUnit, UpdateFrequency,
    ZeroGridFrequency,
};

const SYNC_MODES: [(SyncMode, &str); 5] = [
    (SyncMode::OnOrderbook, "on_orderbook"),
    (SyncMode::OnTrade, "on_trade"),
    (SyncMode::OnLiquidation, "on_liquidation"),
    (SyncMode::OnTime, "on_time"),
    (SyncMode::OnSlot, "on_slot"),
];

const TIME_UNITS: [(TimeUnit, &str); 4] = [
    (TimeUnit::Nanos, "Nanos"),
    (TimeUnit::Micros, "Micros"),
    (TimeUnit::Millis, "Millis"),
    (TimeUnit::Secs, "Secs"),
];

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Wrap<T> {
    v: T,
}

fn snapshot_config(value: u64, unit: &str) -> String {
    format!(
        "[exchange]\nname = \"bybit\"\n\n[symbol]\nname = \"BTCUSDT\"\nsync_mode = \"on_trade\"\n\n[update_frequency]\nvalue = {value}\nunit = \"{unit}\"\n\n[pipeline]\nflush_threshold = 300\n\n[output]\ndir = \"out\"\n"
    )
}

#[test]
fn time_unit_accepts_common_aliases() {
    for (raw, want) in [
        ("Secs", TimeUnit::Secs),
        ("secs", TimeUnit::Secs),
        ("s", TimeUnit::Secs),
        ("seconds", TimeUnit::Secs),
        ("Seconds", TimeUnit::Secs),
        ("Millis", TimeUnit::Millis),
        ("millis", TimeUnit::Millis),
        ("ms", TimeUnit::Millis),
        ("milliseconds", TimeUnit::Millis),
        ("Micros", TimeUnit::Micros),
        ("us", TimeUnit::Micros),
        ("Nanos", TimeUnit::Nanos),
        ("ns", TimeUnit::Nanos),
    ] {
        let f: Wrap<TimeUnit> = toml::from_str(&format!("v = \"{raw}\"")).unwrap();
        assert_eq!(f.v, want, "{raw}");
    }
    assert!(toml::from_str::<Wrap<TimeUnit>>("v = \"fortnights\"").is_err());
}

#[test]
fn sync_mode_round_trips_json_and_toml() {
    for (mode, wire) in SYNC_MODES {
        let json = serde_json::to_string(&mode).unwrap();
        assert_eq!(json, format!("\"{wire}\""));
        assert_eq!(serde_json::from_str::<SyncMode>(&json).unwrap(), mode);
        let toml_text = toml::to_string(&Wrap { v: mode }).unwrap();
        assert_eq!(toml_text.trim(), format!("v = \"{wire}\""));
        assert_eq!(
            toml::from_str::<Wrap<SyncMode>>(&toml_text).unwrap().v,
            mode
        );
    }
}

#[test]
fn time_unit_round_trips_json_and_toml() {
    for (unit, wire) in TIME_UNITS {
        let json = serde_json::to_string(&unit).unwrap();
        assert_eq!(json, format!("\"{wire}\""));
        assert_eq!(serde_json::from_str::<TimeUnit>(&json).unwrap(), unit);
        let toml_text = toml::to_string(&Wrap { v: unit }).unwrap();
        assert_eq!(toml_text.trim(), format!("v = \"{wire}\""));
        assert_eq!(
            toml::from_str::<Wrap<TimeUnit>>(&toml_text).unwrap().v,
            unit
        );
    }
}

#[test]
fn time_unit_display_parses_back() {
    for (unit, _) in TIME_UNITS {
        let shown = unit.to_string();
        let json = serde_json::to_string(&shown).unwrap();
        assert_eq!(
            serde_json::from_str::<TimeUnit>(&json).unwrap(),
            unit,
            "{shown}"
        );
        let toml_text = format!("v = \"{shown}\"");
        assert_eq!(
            toml::from_str::<Wrap<TimeUnit>>(&toml_text).unwrap().v,
            unit,
            "{shown}"
        );
    }
}

#[test]
fn update_frequency_value_zero_is_accepted() {
    for (unit, wire) in TIME_UNITS {
        let json = format!("{{\"value\": 0, \"unit\": \"{wire}\"}}");
        let f = serde_json::from_str::<UpdateFrequency>(&json).unwrap();
        assert_eq!((f.value, f.unit, f.as_micros()), (0, unit, 0));
        let toml_text = format!("value = 0\nunit = \"{wire}\"");
        let f = toml::from_str::<UpdateFrequency>(&toml_text).unwrap();
        assert_eq!((f.value, f.unit, f.as_micros()), (0, unit, 0));
    }
}

#[test]
fn grid_frequency_value_zero_is_refused() {
    for (_, wire) in TIME_UNITS {
        let json = format!("{{\"value\": 0, \"unit\": \"{wire}\"}}");
        let err = serde_json::from_str::<GridFrequency>(&json).unwrap_err();
        assert!(err.to_string().contains("at least 1"), "{err}");
        let toml_text = format!("value = 0\nunit = \"{wire}\"");
        let err = toml::from_str::<GridFrequency>(&toml_text).unwrap_err();
        assert!(err.to_string().contains("at least 1"), "{err}");
    }
    let one: GridFrequency =
        serde_json::from_str(r#"{"value": 1, "unit": "Nanos"}"#).unwrap();
    assert_eq!((one.value, one.as_micros()), (1, 1));
}

#[test]
fn market_snapshot_config_refuses_a_zero_grid() {
    for (_, wire) in TIME_UNITS {
        let err =
            MarketSnapshotConfig::from_toml_str(&snapshot_config(0, wire)).unwrap_err();
        assert!(err.to_string().contains("at least 1"), "{err}");
        assert!(MarketSnapshotConfig::from_toml_str(&snapshot_config(1, wire)).is_ok());
    }
}

#[test]
fn worker_manifest_defaults_refuse_a_zero_grid() {
    let manifest = |value: u64| {
        format!(
            "[defaults]\nsync_mode = \"on_trade\"\nflush_threshold = 300\n\n[defaults.update_frequency]\nvalue = {value}\nunit = \"Millis\"\n\n[defaults.datatypes.orderbook]\nenabled = true\n\n[defaults.logs]\n\n[output]\nbase_dir = \"out\"\n\n[[workers]]\nexchange = \"bybit\"\nsymbol = \"BTCUSDT\"\n"
        )
    };
    assert!(WorkerManifest::from_toml_str(&manifest(100)).is_ok());
    let err = WorkerManifest::from_toml_str(&manifest(0)).unwrap_err();
    assert!(err.to_string().contains("at least 1"), "{err}");
}

#[test]
fn grid_and_update_frequency_convert_both_ways() {
    for (unit, _) in TIME_UNITS {
        let grid = GridFrequency { value: 250, unit };
        let update = UpdateFrequency::from(grid);
        assert_eq!((update.value, update.unit), (250, unit));
        assert_eq!(update.as_micros(), grid.as_micros());
        assert_eq!(GridFrequency::try_from(update).unwrap(), grid);
        let zero = UpdateFrequency { value: 0, unit };
        assert_eq!(
            GridFrequency::try_from(zero).unwrap_err(),
            ZeroGridFrequency { unit }
        );
    }
    let message = ZeroGridFrequency {
        unit: TimeUnit::Millis,
    }
    .to_string();
    assert!(message.contains("0 ms"), "{message}");
}

#[test]
fn sub_microsecond_nanos_round_up_to_one_micro() {
    for value in 1..=999 {
        let f = UpdateFrequency {
            value,
            unit: TimeUnit::Nanos,
        };
        assert_eq!(f.as_micros(), 1, "{value} ns");
    }
    for (value, want) in [(1_000, 1), (1_001, 2), (2_000, 2)] {
        let f = UpdateFrequency {
            value,
            unit: TimeUnit::Nanos,
        };
        assert_eq!(f.as_micros(), want, "{value} ns");
    }
}

#[test]
fn period_us_matches_as_micros_for_every_unit() {
    for (unit, wire) in TIME_UNITS {
        for value in [1, 999, 1_000, 1_500, 100] {
            let config =
                MarketSnapshotConfig::from_toml_str(&snapshot_config(value, wire))
                    .unwrap();
            assert_eq!(
                config.period_us(),
                config.update_frequency.as_micros(),
                "{value} {wire}"
            );
            assert_eq!(config.update_frequency.unit, unit);
        }
    }
}

#[cfg(feature = "schemars")]
fn collect_names(value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::String(s)) = map.get("const") {
                out.push(s.clone());
            }
            if let Some(serde_json::Value::Array(items)) = map.get("enum") {
                out.extend(items.iter().filter_map(|i| i.as_str().map(str::to_owned)));
            }
            for (key, child) in map {
                if key != "const" && key != "enum" {
                    collect_names(child, out);
                }
            }
        }
        serde_json::Value::Array(items) => {
            items.iter().for_each(|i| collect_names(i, out))
        }
        _ => {}
    }
}

#[cfg(feature = "schemars")]
#[test]
fn sync_mode_schema_lists_exactly_the_wire_names() {
    let schema = schemars::schema_for!(SyncMode);
    let mut names = Vec::new();
    collect_names(schema.as_value(), &mut names);
    names.sort();
    let mut want: Vec<String> = SYNC_MODES.iter().map(|(_, w)| (*w).to_owned()).collect();
    want.sort();
    assert_eq!(names, want);
}

#[cfg(feature = "schemars")]
#[test]
fn only_the_grid_frequency_schema_requires_a_value_of_at_least_one() {
    let grid = schemars::schema_for!(GridFrequency);
    let value = &grid.as_value()["properties"]["value"];
    assert_eq!(value["minimum"], serde_json::json!(1), "{value}");
    let update = schemars::schema_for!(UpdateFrequency);
    let value = &update.as_value()["properties"]["value"];
    assert_ne!(value["minimum"], serde_json::json!(1), "{value}");
}
