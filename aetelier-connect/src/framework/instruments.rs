use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

use aetelier_types::exchanges::{Exchange, MarketType};
use aetelier_types::trading_pair::TradingPair;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::venue_http::{RetryClass, VenueHttpError, send_gated, transport_error};
use crate::errors::ExchangeError;

const TIMEOUT: Duration = Duration::from_secs(30);
const REASON_CAP: usize = 200;
const LISTED: &str = "listed";
const DELISTED: &str = "delisted";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueInstrument {
    pub symbol: String,
    pub pair: TradingPair,
    pub market_type: MarketType,
    pub status: String,
    pub trading: bool,
}

pub fn lists_instruments(exchange: Exchange) -> bool {
    lister(exchange).is_some()
}

pub async fn list_instruments(
    exchange: Exchange,
) -> Result<Vec<VenueInstrument>, ExchangeError> {
    let lister = lister(exchange).ok_or_else(|| {
        ExchangeError::Unsupported(format!("{exchange} lists no instruments"))
    })?;
    let venue = exchange.to_string();
    let mut bodies = Vec::with_capacity(lister.requests.len());
    for request in lister.requests {
        bodies.push(fetch(&venue, request).await?);
    }
    (lister.parse)(&venue, &bodies)
}

type Parse = fn(&str, &[String]) -> Result<Vec<VenueInstrument>, ExchangeError>;

struct Lister {
    requests: &'static [Request],
    parse: Parse,
}

enum Request {
    Get(&'static str),
    Post(&'static str, &'static str),
}

fn lister(exchange: Exchange) -> Option<Lister> {
    let (requests, parse): (&'static [Request], Parse) = match exchange {
        Exchange::Binance => (
            &[Request::Get(
                "https://api.binance.com/api/v3/exchangeInfo?showPermissionSets=false",
            )],
            binance,
        ),
        Exchange::Bybit => (
            &[Request::Get(
                "https://api.bybit.com/v5/market/instruments-info?category=spot",
            )],
            bybit,
        ),
        Exchange::Bitget => (
            &[Request::Get(
                "https://api.bitget.com/api/v2/spot/public/symbols",
            )],
            bitget,
        ),
        Exchange::Okx => (
            &[Request::Get(
                "https://www.okx.com/api/v5/public/instruments?instType=SPOT",
            )],
            okx,
        ),
        Exchange::Coinbase => (
            &[Request::Get(
                "https://api.coinbase.com/api/v3/brokerage/market/products?product_type=SPOT",
            )],
            coinbase,
        ),
        Exchange::Kraken => (
            &[Request::Get("https://api.kraken.com/0/public/AssetPairs")],
            kraken,
        ),
        Exchange::Kucoin => (
            &[Request::Get("https://api.kucoin.com/api/v2/symbols")],
            kucoin,
        ),
        Exchange::Gateio => (
            &[Request::Get(
                "https://api.gateio.ws/api/v4/spot/currency_pairs",
            )],
            gateio,
        ),
        Exchange::Htx => (
            &[Request::Get(
                "https://api.huobi.pro/v2/settings/common/symbols",
            )],
            htx,
        ),
        Exchange::Poloniex => (
            &[Request::Get("https://api.poloniex.com/markets")],
            poloniex,
        ),
        Exchange::Bitso => (
            &[Request::Get("https://api.bitso.com/v3/available_books/")],
            bitso,
        ),
        Exchange::Upbit => (
            &[Request::Get("https://api.upbit.com/v1/market/all")],
            upbit,
        ),
        Exchange::Hyperliquid => (
            &[
                Request::Post(
                    "https://api.hyperliquid.xyz/info",
                    r#"{"type":"allPerpMetas"}"#,
                ),
                Request::Post(
                    "https://api.hyperliquid.xyz/info",
                    r#"{"type":"spotMeta"}"#,
                ),
            ],
            hyperliquid,
        ),
        _ => return None,
    };
    Some(Lister { requests, parse })
}

async fn fetch(venue: &str, request: &Request) -> Result<String, ExchangeError> {
    static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        reqwest::Client::builder()
            .timeout(TIMEOUT)
            .build()
            .expect("reqwest client builds with a timeout")
    });
    let request = match request {
        Request::Get(url) => CLIENT.get(*url),
        Request::Post(url, body) => CLIENT
            .post(*url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(*body),
    };
    send_gated(venue, request)
        .await?
        .text()
        .await
        .map_err(|e| transport_error(venue, e))
}

fn refused(venue: &str, reason: impl AsRef<str>) -> ExchangeError {
    ExchangeError::VenueHttp(VenueHttpError {
        venue: venue.to_string(),
        status: 200,
        code: None,
        message: format!(
            "instrument list refused: {}",
            reason.as_ref().chars().take(REASON_CAP).collect::<String>()
        ),
        retry_after: None,
        class: RetryClass::Invalid,
    })
}

fn rows<T: DeserializeOwned>(
    venue: &str,
    bodies: &[String],
    pointer: &str,
) -> Result<Vec<T>, ExchangeError> {
    let body = bodies.first().map_or("", String::as_str);
    let mut document: Value = serde_json::from_str(body)?;
    let list = document
        .pointer_mut(pointer)
        .filter(|list| list.is_array())
        .map(Value::take)
        .ok_or_else(|| refused(venue, body))?;
    Ok(serde_json::from_value(list)?)
}

fn spot(
    symbol: String,
    base: &str,
    quote: &str,
    status: String,
    trading: bool,
) -> VenueInstrument {
    VenueInstrument {
        symbol,
        pair: TradingPair::new(base, quote),
        market_type: MarketType::Spot,
        status,
        trading,
    }
}

fn binance(
    venue: &str,
    bodies: &[String],
) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        symbol: String,
        base_asset: String,
        quote_asset: String,
        status: String,
    }
    Ok(rows::<Row>(venue, bodies, "/symbols")?
        .into_iter()
        .map(|r| {
            let trading = r.status == "TRADING";
            spot(r.symbol, &r.base_asset, &r.quote_asset, r.status, trading)
        })
        .collect())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CoinRow {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    status: String,
}

fn coin_rows(rows: Vec<CoinRow>, live: &str) -> Vec<VenueInstrument> {
    rows.into_iter()
        .map(|r| {
            let trading = r.status == live;
            spot(r.symbol, &r.base_coin, &r.quote_coin, r.status, trading)
        })
        .collect()
}

fn bybit(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    Ok(coin_rows(rows(venue, bodies, "/result/list")?, "Trading"))
}

fn bitget(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    Ok(coin_rows(rows(venue, bodies, "/data")?, "online"))
}

fn okx(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        inst_id: String,
        base_ccy: String,
        quote_ccy: String,
        state: String,
    }
    Ok(rows::<Row>(venue, bodies, "/data")?
        .into_iter()
        .map(|r| {
            let trading = r.state == "live";
            spot(r.inst_id, &r.base_ccy, &r.quote_ccy, r.state, trading)
        })
        .collect())
}

fn coinbase(
    venue: &str,
    bodies: &[String],
) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Page {
        #[serde(default)]
        has_next: bool,
    }
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(default)]
        pagination: Option<Page>,
    }
    #[derive(Deserialize)]
    struct Row {
        product_id: String,
        base_currency_id: String,
        quote_currency_id: String,
        status: String,
        #[serde(default)]
        trading_disabled: bool,
        #[serde(default)]
        is_disabled: bool,
        #[serde(default)]
        view_only: bool,
        #[serde(default)]
        cancel_only: bool,
    }
    let list = rows::<Row>(venue, bodies, "/products")?;
    let envelope: Envelope = serde_json::from_str(&bodies[0])?;
    if envelope.pagination.is_some_and(|page| page.has_next) {
        return Err(refused(venue, "the list has a further page"));
    }
    Ok(list
        .into_iter()
        .map(|r| {
            let trading = r.status == "online"
                && !(r.trading_disabled || r.is_disabled || r.view_only || r.cancel_only);
            spot(
                r.product_id,
                &r.base_currency_id,
                &r.quote_currency_id,
                r.status,
                trading,
            )
        })
        .collect())
}

fn kraken_asset(code: &str) -> &str {
    match code {
        "XBT" => "BTC",
        "XDG" => "DOGE",
        other => other,
    }
}

fn kraken(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Row {
        wsname: String,
        status: String,
    }
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(default)]
        result: HashMap<String, Row>,
    }
    let body = bodies.first().map_or("", String::as_str);
    let envelope: Envelope = serde_json::from_str(body)?;
    if envelope.result.is_empty() {
        return Err(refused(venue, body));
    }
    let mut list = envelope
        .result
        .into_values()
        .map(|r| {
            let (base, quote) = r.wsname.split_once('/').ok_or_else(|| {
                refused(venue, format!("wsname {} has no pair", r.wsname))
            })?;
            let (base, quote) = (kraken_asset(base), kraken_asset(quote));
            let trading =
                matches!(r.status.as_str(), "online" | "limit_only" | "reduce_only");
            Ok(spot(
                format!("{base}/{quote}"),
                base,
                quote,
                r.status,
                trading,
            ))
        })
        .collect::<Result<Vec<_>, ExchangeError>>()?;
    list.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    Ok(list)
}

fn kucoin(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        symbol: String,
        base_currency: String,
        quote_currency: String,
        enable_trading: bool,
    }
    Ok(rows::<Row>(venue, bodies, "/data")?
        .into_iter()
        .map(|r| {
            let status = if r.enable_trading {
                "enabled"
            } else {
                "disabled"
            };
            spot(
                r.symbol,
                &r.base_currency,
                &r.quote_currency,
                status.to_string(),
                r.enable_trading,
            )
        })
        .collect())
}

fn gateio(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Row {
        id: String,
        base: String,
        quote: String,
        trade_status: String,
    }
    Ok(rows::<Row>(venue, bodies, "")?
        .into_iter()
        .map(|r| {
            let trading = r.trade_status != "untradable";
            spot(r.id, &r.base, &r.quote, r.trade_status, trading)
        })
        .collect())
}

fn htx(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Row {
        sc: String,
        bc: String,
        qc: String,
        state: String,
        te: bool,
    }
    Ok(rows::<Row>(venue, bodies, "/data")?
        .into_iter()
        .map(|r| {
            let trading = r.te && r.state == "online";
            spot(r.sc, &r.bc, &r.qc, r.state, trading)
        })
        .collect())
}

fn poloniex(
    venue: &str,
    bodies: &[String],
) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        symbol: String,
        base_currency_name: String,
        quote_currency_name: String,
        state: String,
    }
    Ok(rows::<Row>(venue, bodies, "")?
        .into_iter()
        .map(|r| {
            let trading = r.state == "NORMAL";
            spot(
                r.symbol,
                &r.base_currency_name,
                &r.quote_currency_name,
                r.state,
                trading,
            )
        })
        .collect())
}

fn bitso(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Row {
        book: String,
    }
    rows::<Row>(venue, bodies, "/payload")?
        .into_iter()
        .map(|r| {
            let pair = r
                .book
                .split_once('_')
                .map(|(base, quote)| (base.to_string(), quote.to_string()))
                .ok_or_else(|| refused(venue, format!("book {} has no pair", r.book)))?;
            Ok(spot(r.book, &pair.0, &pair.1, LISTED.to_string(), true))
        })
        .collect()
}

fn upbit(venue: &str, bodies: &[String]) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    struct Row {
        market: String,
    }
    rows::<Row>(venue, bodies, "")?
        .into_iter()
        .map(|r| {
            let pair = r
                .market
                .split_once('-')
                .map(|(quote, base)| (base.to_string(), quote.to_string()))
                .ok_or_else(|| {
                    refused(venue, format!("market {} has no pair", r.market))
                })?;
            Ok(spot(r.market, &pair.0, &pair.1, LISTED.to_string(), true))
        })
        .collect()
}

fn hyperliquid(
    venue: &str,
    bodies: &[String],
) -> Result<Vec<VenueInstrument>, ExchangeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Coin {
        name: String,
        #[serde(default)]
        is_delisted: bool,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Dex {
        universe: Vec<Coin>,
        collateral_token: u32,
    }
    #[derive(Deserialize)]
    struct Token {
        name: String,
        index: u32,
    }
    let dexes = rows::<Dex>(venue, bodies, "")?;
    let tokens: HashMap<u32, String> =
        rows::<Token>(venue, bodies.get(1..).unwrap_or_default(), "/tokens")?
            .into_iter()
            .map(|token| (token.index, token.name))
            .collect();
    let mut list = Vec::new();
    for dex in dexes {
        let quote = tokens.get(&dex.collateral_token).ok_or_else(|| {
            refused(
                venue,
                format!("collateral token {} is not listed", dex.collateral_token),
            )
        })?;
        list.extend(dex.universe.into_iter().map(|coin| {
            let status = if coin.is_delisted { DELISTED } else { LISTED };
            VenueInstrument {
                pair: TradingPair::new(&coin.name, quote),
                symbol: coin.name,
                market_type: MarketType::Perpetual,
                status: status.to_string(),
                trading: !coin.is_delisted,
            }
        }));
    }
    Ok(list)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::registry::registry;
    use crate::framework::symbol::ConfiguredPairs;
    use aetelier_types::Instrument;

    type Expected = (&'static str, &'static str, &'static str, bool);

    fn bodies(venue: &str) -> Vec<String> {
        let files: &[&str] = if venue == "hyperliquid" {
            &["perp_metas", "spot_meta"]
        } else {
            &["instruments"]
        };
        files
            .iter()
            .map(|file| {
                let path = format!(
                    "{}/datasets/{venue}/{file}.json",
                    env!("CARGO_MANIFEST_DIR")
                );
                std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
            })
            .collect()
    }

    fn listed(venue: &str) -> Vec<VenueInstrument> {
        let lister = lister(venue.parse().unwrap()).unwrap();
        (lister.parse)(venue, &bodies(venue)).unwrap()
    }

    fn cex_venues() -> impl Iterator<Item = &'static str> {
        registry().keys().copied().filter(|id| {
            id.parse::<Exchange>()
                .is_ok_and(|exchange| exchange.chain().is_none())
        })
    }

    #[test]
    fn every_cex_venue_has_a_lister_and_a_chain_has_none() {
        assert_eq!(cex_venues().count(), 13);
        for venue in cex_venues() {
            assert!(lists_instruments(venue.parse().unwrap()), "{venue}");
        }
        assert!(!lists_instruments(Exchange::Solana));
    }

    #[test]
    fn each_venue_row_yields_its_symbol_pair_status_and_trading_flag() {
        let cases: &[(&str, &[Expected])] = &[
            (
                "binance",
                &[
                    ("BTCUSDT", "BTC/USDT", "TRADING", true),
                    ("BNBBUSD", "BNB/BUSD", "BREAK", false),
                    ("USDTBRL", "USDT/BRL", "TRADING", true),
                    ("BNBBRL", "BNB/BRL", "TRADING", true),
                    ("BNBUSD", "BNB/USD", "TRADING", true),
                ],
            ),
            (
                "bybit",
                &[
                    ("BTCUSDT", "BTC/USDT", "Trading", true),
                    ("USDTEUR", "USDT/EUR", "Trading", true),
                    ("ETHBTC", "ETH/BTC", "Trading", true),
                ],
            ),
            (
                "bitget",
                &[
                    ("RCVCOUSDT", "RCVCO/USDT", "online", true),
                    ("USDTBRL", "USDT/BRL", "online", true),
                    ("WEETHUSDT", "WEETH/USDT", "halt", false),
                ],
            ),
            (
                "okx",
                &[
                    ("USDT-BRL", "USDT/BRL", "live", true),
                    ("BRL1-BRL", "BRL1/BRL", "live", true),
                ],
            ),
            (
                "coinbase",
                &[
                    ("BTC-USD", "BTC/USD", "online", true),
                    ("BTC-USDC", "BTC/USDC", "online", true),
                    ("USDC-BRL", "USDC/BRL", "online", true),
                    ("DAI-USD", "DAI/USD", "delisted", false),
                ],
            ),
            (
                "kraken",
                &[
                    ("BTC/USD", "BTC/USD", "online", true),
                    ("DOGE/USD", "DOGE/USD", "online", true),
                    ("ETH/BTC", "ETH/BTC", "online", true),
                    ("AIXBT/USD", "AIXBT/USD", "online", true),
                    ("ACA/EUR", "ACA/EUR", "cancel_only", false),
                ],
            ),
            (
                "kucoin",
                &[
                    ("BTC-USDT", "BTC/USDT", "enabled", true),
                    ("BNRENSHENG-USDT", "BNRENSHENG/USDT", "enabled", true),
                ],
            ),
            (
                "gateio",
                &[
                    ("BTC_USDT", "BTC/USDT", "tradable", true),
                    ("USDT_USD", "USDT/USD", "untradable", false),
                ],
            ),
            (
                "htx",
                &[
                    ("btcusdt", "BTC/USDT", "online", true),
                    ("lunaust", "LUNC/USTC", "offline", false),
                    ("usdtbrl", "USDT/BRL", "offline", false),
                ],
            ),
            (
                "poloniex",
                &[
                    ("DASH_BTC", "DASH/BTC", "NORMAL", true),
                    ("XRPBULL_USDT", "XRPBULL/USDT", "PAUSE", false),
                ],
            ),
            (
                "bitso",
                &[
                    ("btc_mxn", "BTC/MXN", "listed", true),
                    ("usdt_mxn", "USDT/MXN", "listed", true),
                ],
            ),
            (
                "upbit",
                &[
                    ("KRW-BTC", "BTC/KRW", "listed", true),
                    ("BTC-BERA", "BERA/BTC", "listed", true),
                ],
            ),
            (
                "hyperliquid",
                &[
                    ("BTC", "BTC/USDC", "listed", true),
                    ("kPEPE", "KPEPE/USDC", "listed", true),
                    ("MATIC", "MATIC/USDC", "delisted", false),
                    ("xyz:XYZ100", "xyz:XYZ100/USDC", "listed", true),
                    ("flx:TSLA", "flx:TSLA/USDH", "delisted", false),
                    ("hyna:BTC", "hyna:BTC/USDE", "delisted", false),
                    ("cash:USA500", "cash:USA500/USDT0", "delisted", false),
                ],
            ),
        ];
        assert_eq!(cases.len(), cex_venues().count());
        for (venue, expected) in cases {
            let list = listed(venue);
            for (symbol, pair, status, trading) in *expected {
                let row = list
                    .iter()
                    .find(|row| row.symbol == *symbol)
                    .unwrap_or_else(|| panic!("{venue} {symbol} is missing"));
                assert_eq!(row.pair.to_canonical(), *pair, "{venue}");
                assert_eq!(row.status, *status, "{venue} {symbol}");
                assert_eq!(row.trading, *trading, "{venue} {symbol}");
                let perpetual = row.market_type == MarketType::Perpetual;
                assert_eq!(perpetual, *venue == "hyperliquid");
            }
        }
    }

    #[test]
    fn a_configured_frame_symbol_yields_the_listed_pair_on_every_venue() {
        for venue in cex_venues() {
            let codec = &registry()[venue].profile().symbol_codec;
            for row in listed(venue) {
                let pairs = ConfiguredPairs::for_instrument(
                    &row.symbol,
                    &Instrument::Pair(row.pair.clone()),
                );
                assert_eq!(pairs.decode(codec, &row.symbol), Some(row.pair));
            }
        }
    }

    #[test]
    fn an_error_body_is_a_refusal_naming_the_venue() {
        for (venue, body) in [
            ("okx", r#"{"code":"50011","data":null,"msg":"Too Many"}"#),
            (
                "bybit",
                r#"{"retCode":10006,"retMsg":"Too Many","result":{}}"#,
            ),
            ("kraken", r#"{"error":["EAPI:Too Many"]}"#),
            ("gateio", r#"{"label":"BUSY","message":"Too Many"}"#),
        ] {
            let lister = lister(venue.parse().unwrap()).unwrap();
            let err = (lister.parse)(venue, &[body.to_string()]).unwrap_err();
            let text = err.to_string();
            assert!(text.starts_with(&format!("{venue} http 200")), "{text}");
            assert!(text.contains("Too Many"), "{text}");
        }
        let lister = lister(Exchange::Coinbase).unwrap();
        let paged = r#"{"products":[],"pagination":{"has_next":true}}"#;
        let err = (lister.parse)("coinbase", &[paged.to_string()]).unwrap_err();
        assert!(err.to_string().contains("further page"));
    }
}
