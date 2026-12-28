use crate::exchanges::Exchange;
use crate::trading_pair::TradingPair;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkerSymbolError {
    #[error("no instrument: set `base` and `quote`, or `symbol` in the venue's spelling")]
    Missing,
    #[error(
        "`{given}` is set without `{absent}`: set both `base` and `quote`, or neither"
    )]
    HalfPair {
        given: &'static str,
        absent: &'static str,
    },
    #[error("`{key}` = {value:?} is not an asset code")]
    InvalidAsset { key: &'static str, value: String },
    #[error(
        "exchange = \"{exchange}\" takes an address in `symbol`: remove `base` and `quote`"
    )]
    ChainVenue { exchange: Exchange },
    #[error(
        "exchange = \"{exchange}\" is not a known venue: set `symbol` in the venue's spelling"
    )]
    UnknownVenue { exchange: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSymbol {
    pub wire: String,
    pub pair: Option<TradingPair>,
}

impl WorkerSymbol {
    pub fn resolve(
        exchange: &str,
        symbol: Option<&str>,
        base: Option<&str>,
        quote: Option<&str>,
    ) -> Result<Self, WorkerSymbolError> {
        let symbol = symbol.filter(|s| !s.trim().is_empty());
        let venue = exchange.parse::<Exchange>().ok();
        let pair = match (base, quote) {
            (None, None) => None,
            (Some(_), None) => {
                return Err(WorkerSymbolError::HalfPair {
                    given: "base",
                    absent: "quote",
                });
            }
            (None, Some(_)) => {
                return Err(WorkerSymbolError::HalfPair {
                    given: "quote",
                    absent: "base",
                });
            }
            (Some(base), Some(quote)) => {
                if let Some(exchange) = venue.filter(|v| v.chain().is_some()) {
                    return Err(WorkerSymbolError::ChainVenue { exchange });
                }
                admit_asset("base", base)?;
                admit_asset("quote", quote)?;
                Some(TradingPair::new(base, quote))
            }
        };
        let wire = match (symbol, &pair) {
            (Some(symbol), _) => symbol.to_string(),
            (None, Some(pair)) => pair.to_wire_symbol(venue.ok_or_else(|| {
                WorkerSymbolError::UnknownVenue {
                    exchange: exchange.to_string(),
                }
            })?),
            (None, None) => return Err(WorkerSymbolError::Missing),
        };
        Ok(Self { wire, pair })
    }
}

fn admit_asset(key: &'static str, value: &str) -> Result<(), WorkerSymbolError> {
    let asset = value.trim();
    if asset.is_empty() || asset.contains(|c: char| c == '/' || c.is_whitespace()) {
        return Err(WorkerSymbolError::InvalidAsset {
            key,
            value: value.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(
        exchange: &str,
        symbol: Option<&str>,
        base: Option<&str>,
        quote: Option<&str>,
    ) -> Result<WorkerSymbol, WorkerSymbolError> {
        WorkerSymbol::resolve(exchange, symbol, base, quote)
    }

    #[test]
    fn a_pair_without_a_symbol_takes_the_venue_spelling() {
        for (exchange, wire) in [
            ("binance", "USDTBRL"),
            ("bybit", "USDTBRL"),
            ("bitget", "USDTBRL"),
            ("okx", "USDT-BRL"),
            ("htx", "usdtbrl"),
            ("bitso", "usdt_brl"),
            ("upbit", "BRL-USDT"),
            ("kraken", "USDT/BRL"),
        ] {
            let resolved = resolve(exchange, None, Some("usdt"), Some("brl")).unwrap();
            assert_eq!(resolved.wire, wire, "{exchange}");
            assert_eq!(resolved.pair, Some(TradingPair::new("USDT", "BRL")));
        }
    }

    #[test]
    fn a_symbol_beside_a_pair_is_kept_exactly() {
        let resolved =
            resolve("hyperliquid", Some("kPEPE"), Some("KPEPE"), Some("USDC")).unwrap();
        assert_eq!(resolved.wire, "kPEPE");
        assert_eq!(resolved.pair.unwrap().to_canonical(), "KPEPE/USDC");
    }

    #[test]
    fn a_symbol_alone_carries_no_pair() {
        let resolved = resolve("binance", Some("BTCUSDT"), None, None).unwrap();
        assert_eq!(resolved.wire, "BTCUSDT");
        assert_eq!(resolved.pair, None);
        assert!(resolve("somewhere", Some("BTCUSDT"), None, None).is_ok());
    }

    #[test]
    fn every_refusal_names_the_keys_to_change() {
        let cases = [
            (
                resolve("binance", None, None, None),
                "set `base` and `quote`",
            ),
            (
                resolve("binance", Some(" "), None, None),
                "set `base` and `quote`",
            ),
            (
                resolve("binance", Some("USDTBRL"), Some("USDT"), None),
                "`base` is set without `quote`",
            ),
            (
                resolve("binance", None, None, Some("BRL")),
                "`quote` is set without `base`",
            ),
            (
                resolve("binance", None, Some(""), Some("BRL")),
                "`base` = \"\" is not an asset code",
            ),
            (
                resolve("binance", None, Some("USDT/BRL"), Some("BRL")),
                "is not an asset code",
            ),
            (
                resolve("solana", Some("address"), Some("SOL"), Some("USDC")),
                "takes an address in `symbol`",
            ),
            (
                resolve("somewhere", None, Some("USDT"), Some("BRL")),
                "is not a known venue",
            ),
        ];
        for (outcome, expected) in cases {
            let message = outcome.unwrap_err().to_string();
            assert!(message.contains(expected), "{message}");
        }
    }
}
