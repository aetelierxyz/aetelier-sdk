use rust_decimal::Decimal;
use serde_json::Value;

use super::request::{
    OrderKind, ParseError, SymbolFilters, count, dec, flag, required, text,
};

pub const TRADING: &str = "TRADING";

fn strings(value: &Value, key: &str) -> Vec<String> {
    value
        .get(key)
        .and_then(|list| list.as_array())
        .map(|list| {
            list.iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn list<T>(
    value: &Value,
    parse: fn(&Value) -> Result<T, ParseError>,
) -> Result<Vec<T>, ParseError> {
    required(value.as_array(), "array")?
        .iter()
        .map(parse)
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolInfo {
    pub symbol: String,
    pub status: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub base_asset_precision: u32,
    pub quote_asset_precision: u32,
    pub order_types: Vec<String>,
    pub iceberg_allowed: bool,
    pub oco_allowed: bool,
    pub oto_allowed: bool,
    pub quote_order_qty_market_allowed: bool,
    pub trailing_stop_allowed: bool,
    pub cancel_replace_allowed: bool,
    pub amend_allowed: bool,
    pub spot_trading_allowed: bool,
    pub default_stp_mode: Option<String>,
    pub allowed_stp_modes: Vec<String>,
    pub filters: SymbolFilters,
}

impl SymbolInfo {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            status: required(text(v, "status"), "status")?,
            base_asset: required(text(v, "baseAsset"), "baseAsset")?,
            quote_asset: required(text(v, "quoteAsset"), "quoteAsset")?,
            base_asset_precision: required(
                count(v, "baseAssetPrecision"),
                "baseAssetPrecision",
            )?,
            quote_asset_precision: required(
                count(v, "quoteAssetPrecision"),
                "quoteAssetPrecision",
            )?,
            order_types: strings(v, "orderTypes"),
            iceberg_allowed: flag(v, "icebergAllowed"),
            oco_allowed: flag(v, "ocoAllowed"),
            oto_allowed: flag(v, "otoAllowed"),
            quote_order_qty_market_allowed: flag(v, "quoteOrderQtyMarketAllowed"),
            trailing_stop_allowed: flag(v, "allowTrailingStop"),
            cancel_replace_allowed: flag(v, "cancelReplaceAllowed"),
            amend_allowed: flag(v, "amendAllowed"),
            spot_trading_allowed: flag(v, "isSpotTradingAllowed"),
            default_stp_mode: text(v, "defaultSelfTradePreventionMode"),
            allowed_stp_modes: strings(v, "allowedSelfTradePreventionModes"),
            filters: SymbolFilters::from_exchange_info(v),
        })
    }

    pub fn parse_exchange_info(info: &Value) -> Result<Vec<Self>, ParseError> {
        list(required(info.get("symbols"), "symbols")?, Self::parse)
    }

    pub fn is_trading(&self) -> bool {
        self.status == TRADING
    }

    pub fn takes(&self, kind: &OrderKind) -> bool {
        self.order_types.iter().any(|name| name == kind.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceTicker {
    pub symbol: String,
    pub price: Decimal,
}

impl PriceTicker {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            price: required(dec(v.get("price")), "price")?,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookTicker {
    pub symbol: String,
    pub bid_price: Decimal,
    pub bid_qty: Decimal,
    pub ask_price: Decimal,
    pub ask_qty: Decimal,
}

impl BookTicker {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            bid_price: required(dec(v.get("bidPrice")), "bidPrice")?,
            bid_qty: required(dec(v.get("bidQty")), "bidQty")?,
            ask_price: required(dec(v.get("askPrice")), "askPrice")?,
            ask_qty: required(dec(v.get("askQty")), "askQty")?,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }

    pub fn mid(&self) -> Decimal {
        (self.bid_price + self.ask_price) / Decimal::from(2u8)
    }

    pub fn spread(&self) -> Decimal {
        self.ask_price - self.bid_price
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommissionRates {
    pub maker: Decimal,
    pub taker: Decimal,
    pub buyer: Decimal,
    pub seller: Decimal,
}

impl CommissionRates {
    fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            maker: required(dec(v.get("maker")), "maker")?,
            taker: required(dec(v.get("taker")), "taker")?,
            buyer: required(dec(v.get("buyer")), "buyer")?,
            seller: required(dec(v.get("seller")), "seller")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommissionDiscount {
    pub enabled_for_account: bool,
    pub enabled_for_symbol: bool,
    pub discount_asset: Option<String>,
    pub discount: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolCommission {
    pub symbol: String,
    pub standard: CommissionRates,
    pub special: Option<CommissionRates>,
    pub tax: Option<CommissionRates>,
    pub discount: Option<CommissionDiscount>,
}

impl SymbolCommission {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let section = |key: &str| v.get(key).map(CommissionRates::parse).transpose();
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            standard: CommissionRates::parse(required(
                v.get("standardCommission"),
                "standardCommission",
            )?)?,
            special: section("specialCommission")?,
            tax: section("taxCommission")?,
            discount: v.get("discount").map(|d| CommissionDiscount {
                enabled_for_account: flag(d, "enabledForAccount"),
                enabled_for_symbol: flag(d, "enabledForSymbol"),
                discount_asset: text(d, "discountAsset"),
                discount: dec(d.get("discount")),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use serde_json::json;

    use crate::framework::private::request::TimeInForce;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn exchange_info() -> Value {
        json!({
            "timezone": "UTC",
            "symbols": [{
                "symbol": "BNBBTC",
                "status": "TRADING",
                "baseAsset": "BNB",
                "baseAssetPrecision": 8,
                "quoteAsset": "BTC",
                "quotePrecision": 8,
                "quoteAssetPrecision": 8,
                "orderTypes": ["LIMIT", "LIMIT_MAKER", "MARKET", "STOP_LOSS_LIMIT", "TAKE_PROFIT_LIMIT"],
                "icebergAllowed": true,
                "ocoAllowed": true,
                "otoAllowed": true,
                "quoteOrderQtyMarketAllowed": true,
                "allowTrailingStop": true,
                "cancelReplaceAllowed": true,
                "amendAllowed": false,
                "isSpotTradingAllowed": true,
                "filters": [
                    {"filterType": "PRICE_FILTER", "minPrice": "0.00000100", "maxPrice": "100000.00000000", "tickSize": "0.00000100"},
                    {"filterType": "LOT_SIZE", "minQty": "0.00100000", "maxQty": "100000.00000000", "stepSize": "0.00100000"},
                    {"filterType": "MAX_NUM_ORDERS", "maxNumOrders": 200},
                    {"filterType": "MAX_NUM_ALGO_ORDERS", "maxNumAlgoOrders": 5},
                    {"filterType": "TRAILING_DELTA", "minTrailingAboveDelta": 10, "maxTrailingAboveDelta": 2000, "minTrailingBelowDelta": 10, "maxTrailingBelowDelta": 2000}
                ],
                "permissions": ["SPOT"],
                "defaultSelfTradePreventionMode": "NONE",
                "allowedSelfTradePreventionModes": ["NONE"]
            }]
        })
    }

    #[test]
    fn a_symbol_parses_with_its_assets_flags_and_filters() {
        let symbols = SymbolInfo::parse_exchange_info(&exchange_info()).unwrap();
        assert_eq!(symbols.len(), 1);
        let symbol = &symbols[0];
        assert_eq!(symbol.symbol, "BNBBTC");
        assert_eq!(symbol.base_asset, "BNB");
        assert_eq!(symbol.quote_asset, "BTC");
        assert_eq!(symbol.base_asset_precision, 8);
        assert!(symbol.is_trading());
        assert!(symbol.oco_allowed && symbol.oto_allowed && symbol.trailing_stop_allowed);
        assert!(!symbol.amend_allowed);
        assert_eq!(symbol.default_stp_mode.as_deref(), Some("NONE"));
        assert_eq!(symbol.filters.max_num_orders, Some(200));
        assert_eq!(symbol.filters.max_num_algo_orders, Some(5));
        assert_eq!(symbol.filters.trailing_delta.unwrap().max_above, 2000);
        assert!(symbol.takes(&OrderKind::LimitMaker { price: d("1") }));
        assert!(!symbol.takes(&OrderKind::StopLoss {
            stop_price: Some(d("1"))
        }));
        assert!(symbol.takes(&OrderKind::Limit {
            price: d("1"),
            time_in_force: TimeInForce::Gtc,
        }));
    }

    #[test]
    fn a_symbol_without_a_required_field_is_named() {
        let mut info = exchange_info();
        info["symbols"][0]
            .as_object_mut()
            .unwrap()
            .remove("baseAsset");
        let error = SymbolInfo::parse_exchange_info(&info).unwrap_err();
        assert_eq!(error.what, "baseAsset");
        let error = SymbolInfo::parse_exchange_info(&json!({})).unwrap_err();
        assert_eq!(error.what, "symbols");
    }

    #[test]
    fn tickers_parse_alone_and_in_a_list() {
        let price =
            PriceTicker::parse(&json!({"symbol": "BNBBTC", "price": "0.01361900"}))
                .unwrap();
        assert_eq!(price.price, d("0.013619"));
        let prices = PriceTicker::parse_list(&json!([
            {"symbol": "BNBBTC", "price": "0.01363700"},
            {"symbol": "BTCUSDT", "price": "24267.15000000"}
        ]))
        .unwrap();
        assert_eq!(prices.len(), 2);
        assert_eq!(prices[1].symbol, "BTCUSDT");

        let book = BookTicker::parse(&json!({
            "symbol": "BNBBTC",
            "bidPrice": "0.01358000",
            "bidQty": "12.53400000",
            "askPrice": "0.01358100",
            "askQty": "17.83700000"
        }))
        .unwrap();
        assert_eq!(book.spread(), d("0.000001"));
        assert_eq!(book.mid(), d("0.0135805"));
        assert_eq!(
            BookTicker::parse(&json!({"symbol": "BNBBTC", "bidPrice": "1"}))
                .unwrap_err()
                .what,
            "bidQty"
        );
        assert_eq!(
            BookTicker::parse_list(&json!({})).unwrap_err().what,
            "array"
        );
    }

    #[test]
    fn commission_rates_parse_with_their_optional_sections() {
        let full = SymbolCommission::parse(&json!({
            "symbol": "BTCUSDT",
            "standardCommission": {"maker": "0.00000010", "taker": "0.00000020", "buyer": "0.00000030", "seller": "0.00000040"},
            "specialCommission": {"maker": "0.01000000", "taker": "0.02000000", "buyer": "0.03000000", "seller": "0.04000000"},
            "taxCommission": {"maker": "0.00000112", "taker": "0.00000114", "buyer": "0.00000118", "seller": "0.00000116"},
            "discount": {"enabledForAccount": true, "enabledForSymbol": true, "discountAsset": "BNB", "discount": "0.75000000"}
        }))
        .unwrap();
        assert_eq!(full.standard.maker, d("0.0000001"));
        assert_eq!(full.special.as_ref().unwrap().taker, d("0.02"));
        assert_eq!(full.tax.as_ref().unwrap().seller, d("0.00000116"));
        let discount = full.discount.unwrap();
        assert!(discount.enabled_for_account);
        assert_eq!(discount.discount_asset.as_deref(), Some("BNB"));
        assert_eq!(discount.discount, Some(d("0.75")));

        let bare = SymbolCommission::parse(&json!({
            "symbol": "BTCUSDT",
            "standardCommission": {"maker": "0", "taker": "0.001", "buyer": "0", "seller": "0"}
        }))
        .unwrap();
        assert!(bare.special.is_none() && bare.tax.is_none() && bare.discount.is_none());

        assert_eq!(
            SymbolCommission::parse(&json!({"symbol": "BTCUSDT"}))
                .unwrap_err()
                .what,
            "standardCommission"
        );
        assert_eq!(
            SymbolCommission::parse(&json!({
                "symbol": "BTCUSDT",
                "standardCommission": {"maker": "0", "taker": "0.001", "buyer": "0"}
            }))
            .unwrap_err()
            .what,
            "seller"
        );
    }
}
