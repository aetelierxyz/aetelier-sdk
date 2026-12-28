//! Shared configuration types for all worker variants.
//!
//! [`CommonWorkerFields`] captures the configuration knobs that every worker
//! needs regardless of whether it synchronises events or not.

use std::time::Duration;

use serde::Deserialize;

use crate::clients::connection_manager::ConnectionManagerConfig;
use aetelier_types::Instrument;
use aetelier_types::config::markets::WorkerSymbol;
use aetelier_types::config::markets::market_config::DataTypesSection;
use aetelier_types::config::markets::market_config::MarketSnapshotConfig;
use aetelier_types::exchanges::{Exchange, MarketType, VenueEnvironment};

use crate::errors::ConnectError;
use crate::framework::registry::admit_registered;
use crate::framework::symbol::SymbolCodec;

// ─────────────────────────────────────────────────────────────────────────────
// CommonWorkerFields
// ─────────────────────────────────────────────────────────────────────────────

/// Configuration fields shared by both [`DataWorker`](crate::workers::DataWorker) and [`MarketWorker`](crate::workers::MarketWorker).
///
/// These are the *only* fields needed to stand up an ingestion pipeline:
/// which exchange, which symbol, which datatypes, and tuning knobs for
/// reconnection / health monitoring.
#[derive(Debug, Clone, Deserialize)]
pub struct CommonWorkerFields {
    /// Exchange identifier (e.g. `"bybit"`, `"coinbase"`, `"kraken"`).
    pub exchange: String,
    /// Trading pair (e.g. `"BTCUSDT"`, `"BTC-USD"`).
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub quote: Option<String>,
    /// Instrument market type (spot, perpetual, inverse).
    /// Defaults to `Spot` when not specified.
    #[serde(default)]
    pub market_type: MarketType,
    #[serde(default)]
    pub environment: VenueEnvironment,
    /// Which data feeds to subscribe to.
    pub datatypes: DataTypesSection,
    /// Broadcast channel capacity per topic (default: 8192).
    #[serde(default)]
    pub channel_capacity: Option<usize>,
    /// Staleness timeout in seconds (default: 60).
    #[serde(default)]
    pub staleness_timeout_secs: Option<u64>,
    /// Gap detection silence threshold in seconds (default: 5).
    #[serde(default)]
    pub gap_threshold_secs: Option<u64>,
    /// Reconnection tuning knobs.
    #[serde(default)]
    pub reconnect: Option<ReconnectSection>,
}

/// TOML-exposed reconnection knobs.
///
/// Maps directly to [`ConnectionManagerConfig`] on the legacy path
/// (defaults 100 ms / 10 s). The framework ingest path resolves unset
/// fields to its own defaults (1 s / 30 s / infinite / 0.5) — see
/// `MarketWorker::run_framework`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ReconnectSection {
    /// Base delay before the first retry (ms). Default: 100.
    #[serde(default)]
    pub initial_delay_ms: Option<u64>,
    /// Upper bound on exponential backoff (ms). Default: 10_000.
    #[serde(default)]
    pub max_delay_ms: Option<u64>,
    /// Maximum consecutive failures before circuit breaker opens.
    /// `None` = infinite retries.
    #[serde(default)]
    pub max_attempts: Option<u32>,
    /// Fraction of the base delay added as uniform random jitter.
    /// Default: 0.5.
    #[serde(default)]
    pub jitter_factor: Option<f64>,
}

impl ReconnectSection {
    /// Convert to a [`ConnectionManagerConfig`], filling defaults for
    /// any unset fields.
    pub fn to_connection_manager_config(&self) -> ConnectionManagerConfig {
        let defaults = ConnectionManagerConfig::default();
        ConnectionManagerConfig {
            initial_delay: self
                .initial_delay_ms
                .map(Duration::from_millis)
                .unwrap_or(defaults.initial_delay),
            max_delay: self
                .max_delay_ms
                .map(Duration::from_millis)
                .unwrap_or(defaults.max_delay),
            max_attempts: self.max_attempts.or(defaults.max_attempts),
            jitter_factor: self.jitter_factor.unwrap_or(defaults.jitter_factor),
        }
    }
}

impl CommonWorkerFields {
    pub fn instrument(&self) -> Result<Instrument, ConnectError> {
        self.decode_instrument().map(|(instrument, _)| instrument)
    }

    pub(crate) fn startup_instrument(&self) -> Result<Instrument, ConnectError> {
        let (instrument, guessed) = self.decode_instrument()?;
        if guessed {
            tracing::warn!(
                exchange = %self.exchange,
                symbol = %self.symbol,
                pair = %instrument,
                "worker.pair_guessed_from_symbol: set base and quote"
            );
        }
        Ok(instrument)
    }

    fn decode_instrument(&self) -> Result<(Instrument, bool), ConnectError> {
        let resolved = WorkerSymbol::resolve(
            &self.exchange,
            Some(&self.symbol),
            self.base.as_deref(),
            self.quote.as_deref(),
        )
        .map_err(|e| ConnectError::Build(e.to_string()))?;
        if let Some(pair) = resolved.pair {
            return Ok((Instrument::Pair(pair), false));
        }
        let exchange: Exchange = self.exchange.parse().map_err(ConnectError::Exchange)?;
        decode_symbol(exchange, &self.symbol)
    }

    /// Resolved channel capacity with fallback to the library default.
    pub fn channel_capacity(&self) -> usize {
        self.channel_capacity
            .unwrap_or(crate::workers::topic_publisher::DEFAULT_CHANNEL_CAPACITY)
    }

    /// Resolved staleness timeout with fallback to 60 s.
    pub fn staleness_timeout(&self) -> Duration {
        Duration::from_secs(self.staleness_timeout_secs.unwrap_or(60))
    }

    /// Resolved gap detection threshold with fallback to 5 s.
    pub fn gap_threshold(&self) -> Duration {
        Duration::from_secs(self.gap_threshold_secs.unwrap_or(5))
    }

    /// Resolved reconnection config with fallback to library defaults.
    pub fn reconnect_config(&self) -> ConnectionManagerConfig {
        self.reconnect
            .as_ref()
            .map(|r| r.to_connection_manager_config())
            .unwrap_or_default()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// From<MarketSnapshotConfig>
// ─────────────────────────────────────────────────────────────────────────────

fn decode_symbol(
    exchange: Exchange,
    symbol: &str,
) -> Result<(Instrument, bool), ConnectError> {
    if exchange.chain().is_some() {
        return Instrument::from_exchange_symbol(symbol, exchange)
            .map(|instrument| (instrument, false))
            .ok_or_else(|| {
                ConnectError::Build(format!(
                    "cannot decode symbol {symbol} for {exchange}"
                ))
            });
    }
    let codec = &admit_registered(exchange)
        .map_err(ConnectError::Build)?
        .profile()
        .symbol_codec;
    codec
        .decode_instrument(symbol)
        .map(|instrument| (instrument, matches!(codec, SymbolCodec::Concat { .. })))
        .ok_or_else(|| {
            ConnectError::Build(format!(
                "cannot decode symbol {symbol} for {exchange}: set `base` and `quote` \
                 beside it"
            ))
        })
}

pub(crate) fn wire_symbol(
    exchange: &str,
    symbol: Option<&str>,
    base: Option<&str>,
    quote: Option<&str>,
) -> String {
    WorkerSymbol::resolve(exchange, symbol, base, quote).map_or_else(
        |_| symbol.unwrap_or_default().to_string(),
        |resolved| resolved.wire,
    )
}

impl From<&MarketSnapshotConfig> for CommonWorkerFields {
    /// Convert a legacy [`MarketSnapshotConfig`] into shared worker fields.
    ///
    /// All optional tuning knobs default to `None` (= library defaults).
    fn from(cfg: &MarketSnapshotConfig) -> Self {
        Self {
            exchange: cfg.exchange.name.clone(),
            symbol: cfg
                .symbol
                .resolve(&cfg.exchange.name)
                .map_or_else(|_| cfg.symbol.name.clone(), |resolved| resolved.wire),
            base: cfg.symbol.base.clone(),
            quote: cfg.symbol.quote.clone(),
            market_type: MarketType::default(),
            environment: VenueEnvironment::default(),
            datatypes: cfg.datatypes.clone(),
            channel_capacity: None,
            staleness_timeout_secs: None,
            gap_threshold_secs: None,
            reconnect: None,
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// ManifestMetadata — wire-received manifest identity
// ─────────────────────────────────────────────────────────────────────────────

/// Identity metadata injected into a manifest received over the wire.
///
/// These fields are **not** part of the user-authored TOML — they are
/// added by an orchestrating harness so a worker knows which binding,
/// service, and manifest it is operating under.  They are optional so
/// that locally-loaded manifests (from disk) still parse correctly.
///
/// # TOML example (as delivered by the control plane)
///
/// ```toml
/// [metadata]
/// manifest_id = "mfst_init_bnd_001"
/// binding_id  = "bnd_001"
/// service_id  = "svc_bybit_btc"
/// ```
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ManifestMetadata {
    /// The platform-assigned manifest identifier.
    #[serde(default)]
    pub manifest_id: Option<String>,
    /// The binding that this agent was assigned to.
    #[serde(default)]
    pub binding_id: Option<String>,
    /// The service definition that originated this binding.
    #[serde(default)]
    pub service_id: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// OutputSinkConfig
// ─────────────────────────────────────────────────────────────────────────────

/// Describes a single output sink, deserializable from TOML.
///
/// Multiple sinks can be active simultaneously — events are fanned out
/// to every configured sink.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum OutputSinkConfig {
    /// Publish to in-memory broadcast channels (existing `TopicRegistry`).
    Channel,
    /// Print events to the terminal via `tracing::debug!`.
    Terminal,
    /// Write events to local Parquet files.
    Parquet {
        /// Base directory for Parquet output. Accept `path` (the key every
        /// platform manifest producers actually emit) as
        /// well as `dir`; previously only `dir` was accepted, so a real
        /// `type = "parquet"\npath = "…"` block failed with "missing field
        /// `dir`" and crashed the agent at manifest parse.
        #[serde(alias = "path")]
        dir: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::registry::registry;
    use aetelier_types::trading_pair::TradingPair;

    const JUPITER_V6: &str = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4";

    fn fields(
        exchange: &str,
        symbol: &str,
        base: Option<&str>,
        quote: Option<&str>,
    ) -> CommonWorkerFields {
        CommonWorkerFields {
            exchange: exchange.to_string(),
            symbol: symbol.to_string(),
            base: base.map(str::to_string),
            quote: quote.map(str::to_string),
            market_type: MarketType::default(),
            environment: VenueEnvironment::default(),
            datatypes: DataTypesSection::default(),
            channel_capacity: None,
            staleness_timeout_secs: None,
            gap_threshold_secs: None,
            reconnect: None,
        }
    }

    fn refusal(fields: &CommonWorkerFields) -> String {
        match fields.instrument() {
            Err(ConnectError::Build(reason)) => reason,
            other => panic!("expected a Build refusal, got {other:?}"),
        }
    }

    #[test]
    fn a_symbol_alone_decodes_on_every_registered_cex_venue() {
        let cases = [
            ("binance", "BTCUSDT", "BTC/USDT"),
            ("okx", "BTC-USDT", "BTC/USDT"),
            ("kraken", "BTC/USD", "BTC/USD"),
            ("coinbase", "BTC-USD", "BTC/USD"),
            ("bybit", "BTCUSDT", "BTC/USDT"),
            ("gateio", "BTC_USDT", "BTC/USDT"),
            ("bitget", "BTCUSDT", "BTC/USDT"),
            ("poloniex", "BTC_USDT", "BTC/USDT"),
            ("upbit", "KRW-BTC", "BTC/KRW"),
            ("htx", "btcusdt", "BTC/USDT"),
            ("bitso", "btc_mxn", "BTC/MXN"),
            ("kucoin", "BTC-USDT", "BTC/USDT"),
            ("hyperliquid", "BTC", "BTC/USDC"),
        ];
        for (id, adapter) in registry() {
            if id.parse::<Exchange>().unwrap().chain().is_some() {
                continue;
            }
            let (_, symbol, canonical) = cases
                .iter()
                .find(|(venue, ..)| venue == id)
                .unwrap_or_else(|| panic!("no wire symbol listed for {id}"));
            let instrument = fields(id, symbol, None, None).instrument().unwrap();
            let codec = &adapter.profile().symbol_codec;
            assert_eq!(instrument.canonical(), *canonical, "{id}");
            assert_eq!(instrument.as_pair(), codec.decode(symbol).as_ref(), "{id}");
        }
        for (venue, ..) in cases {
            assert!(registry().contains_key(venue), "{venue} is not registered");
        }
    }

    #[test]
    fn a_configured_pair_wins_over_the_suffix_guess() {
        let guessed = fields("binance", "BNBUSD", None, None);
        assert_eq!(guessed.instrument().unwrap().canonical(), "BN/BUSD");
        assert!(guessed.decode_instrument().unwrap().1);
        let configured = fields("binance", "BNBUSD", Some("BNB"), Some("USD"));
        assert_eq!(configured.instrument().unwrap().canonical(), "BNB/USD");
        assert!(!configured.decode_instrument().unwrap().1);
        assert!(
            !fields("okx", "BTC-USDT", None, None)
                .decode_instrument()
                .unwrap()
                .1
        );
    }

    #[test]
    fn an_undecodable_symbol_asks_for_base_and_quote() {
        for (venue, symbol) in [
            ("binance", "USDTBRL"),
            ("bybit", "USDTBRL"),
            ("coinbase", "BTCUSD"),
        ] {
            assert_eq!(
                refusal(&fields(venue, symbol, None, None)),
                format!(
                    "cannot decode symbol {symbol} for {venue}: set `base` and `quote` \
                     beside it"
                )
            );
        }
        for symbol in [JUPITER_V6.to_lowercase().as_str(), "BTCUSDT", "BTC/USDT"] {
            assert_eq!(
                refusal(&fields("solana", symbol, None, None)),
                format!("cannot decode symbol {symbol} for solana")
            );
        }
        let address = fields("solana", JUPITER_V6, None, None)
            .instrument()
            .unwrap();
        assert_eq!(address.canonical(), JUPITER_V6);
        assert!(address.as_pair().is_none());
    }

    #[test]
    fn a_half_pair_an_empty_worker_and_a_chain_pair_are_refused() {
        for (worker, expected) in [
            (
                fields("okx", "", None, None),
                "no instrument: set `base` and `quote`",
            ),
            (
                fields("okx", "USDT-BRL", Some("USDT"), None),
                "`base` is set without `quote`",
            ),
            (
                fields("solana", JUPITER_V6, Some("SOL"), Some("USDC")),
                "takes an address in `symbol`",
            ),
        ] {
            let reason = refusal(&worker);
            assert!(reason.contains(expected), "{reason}");
        }
    }

    #[test]
    fn the_configured_spelling_is_the_codec_spelling_and_round_trips_on_every_cex() {
        for (id, adapter) in registry() {
            let exchange: Exchange = id.parse().unwrap();
            if exchange.chain().is_some() {
                continue;
            }
            let codec = &adapter.profile().symbol_codec;
            let quote = match codec {
                SymbolCodec::BareCoin { quote } => quote,
                _ => "BRL",
            };
            for base in ["USDT", "BTC", "1INCH"] {
                let pair = TradingPair::new(base, quote);
                let wire = codec.encode(&pair);
                assert_eq!(pair.to_wire_symbol(exchange), wire, "{id}");
                let pairs = crate::framework::symbol::ConfiguredPairs::for_instrument(
                    &wire,
                    &Instrument::Pair(pair.clone()),
                );
                for raw in [wire.clone(), wire.to_uppercase(), wire.to_lowercase()] {
                    assert_eq!(pairs.decode(codec, &raw), Some(pair.clone()), "{id}");
                }
                let from_keys = wire_symbol(id, None, Some(base), Some(quote));
                assert_eq!(from_keys, wire, "{id}");
            }
        }
    }

    fn trade_pairs(
        exchange: &str,
        common: &CommonWorkerFields,
        raw: &str,
    ) -> Vec<String> {
        let pairs = crate::framework::symbol::ConfiguredPairs::for_instrument(
            &common.symbol,
            &common.instrument().unwrap(),
        );
        registry()[exchange]
            .replay_frame_with(raw, &pairs)
            .unwrap()
            .into_iter()
            .filter_map(|event| match event {
                crate::framework::DomainEvent::Trade { trade, .. } => {
                    Some(trade.pair.to_canonical())
                }
                _ => None,
            })
            .collect()
    }

    fn captured_trade(exchange: &str, captured: &str, wanted: &str) -> String {
        let path = format!(
            "{}/datasets/{exchange}/btcusdt_{}.jsonl",
            env!("CARGO_MANIFEST_DIR"),
            if exchange == "binance" {
                "depth_trade"
            } else {
                "book_trade"
            }
        );
        let btc = fields(exchange, captured, Some("BTC"), Some("USDT"));
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .find(|line| !trade_pairs(exchange, &btc, line).is_empty())
            .unwrap()
            .replace(captured, wanted)
    }

    #[test]
    fn a_worker_on_base_and_quote_starts_and_labels_a_trade_frame() {
        for (exchange, captured, wire) in [
            ("binance", "BTCUSDT", "USDTBRL"),
            ("bybit", "BTCUSDT", "USDTBRL"),
            ("bitget", "BTCUSDT", "USDTBRL"),
            ("okx", "BTC-USDT", "USDT-BRL"),
        ] {
            let toml = format!(
                r#"
[collect]
exchange = "{exchange}"
framework_ingest = true

[collect.datatypes.trades]
enabled = true

[[collect.output]]
type = "channel"

[[workers]]
base = "usdt"
quote = "brl"
"#
            );
            let config = crate::config::workers::DataWorkerManifest::from_str(&toml)
                .unwrap()
                .resolve_all()
                .pop()
                .unwrap();
            assert_eq!(config.common.symbol, wire, "{exchange}");
            let frame = captured_trade(exchange, captured, wire);
            let labels = trade_pairs(exchange, &config.common, &frame);
            assert!(!labels.is_empty(), "{exchange}");
            assert!(labels.iter().all(|pair| pair == "USDT/BRL"), "{labels:?}");
            crate::workers::data_worker::DataWorker::from_config(config).unwrap();
        }
    }

    #[test]
    fn a_bnbusd_frame_carries_the_configured_pair_not_the_suffix_guess() {
        let frame = captured_trade("binance", "BTCUSDT", "BNBUSD");
        let configured = fields("binance", "BNBUSD", Some("BNB"), Some("USD"));
        let labels = trade_pairs("binance", &configured, &frame);
        assert!(!labels.is_empty());
        assert!(labels.iter().all(|pair| pair == "BNB/USD"), "{labels:?}");
        let guessed = fields("binance", "BNBUSD", None, None);
        let labels = trade_pairs("binance", &guessed, &frame);
        assert!(labels.iter().all(|pair| pair == "BN/BUSD"), "{labels:?}");
    }
}
