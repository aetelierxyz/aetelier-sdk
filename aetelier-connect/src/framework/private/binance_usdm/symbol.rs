use rust_decimal::Decimal;
use serde_json::Value;

use super::order::{FuturesOrder, FuturesOrderKind};
use crate::framework::private::request::{
    FilterViolation, ParseError, RangeStep, Side, count, dec, decimal_text, required,
    text,
};

pub const TRADING: &str = "TRADING";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PercentPrice {
    pub up: Decimal,
    pub down: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FuturesFilters {
    pub price: Option<RangeStep>,
    pub lot: Option<RangeStep>,
    pub market_lot: Option<RangeStep>,
    pub min_notional: Option<Decimal>,
    pub percent_price: Option<PercentPrice>,
    pub max_num_orders: Option<u32>,
    pub max_num_algo_orders: Option<u32>,
}

fn range_step(filter: &Value, min: &str, max: &str, step: &str) -> Option<RangeStep> {
    Some(RangeStep {
        min: dec(filter.get(min))?,
        max: dec(filter.get(max))?,
        step: dec(filter.get(step))?,
    })
}

impl FuturesFilters {
    pub fn from_exchange_info(symbol: &Value) -> Self {
        let mut filters = Self::default();
        let Some(list) = symbol.get("filters").and_then(|f| f.as_array()) else {
            return filters;
        };
        for filter in list {
            match filter.get("filterType").and_then(|t| t.as_str()) {
                Some("PRICE_FILTER") => {
                    filters.price =
                        range_step(filter, "minPrice", "maxPrice", "tickSize");
                }
                Some("LOT_SIZE") => {
                    filters.lot = range_step(filter, "minQty", "maxQty", "stepSize");
                }
                Some("MARKET_LOT_SIZE") => {
                    filters.market_lot =
                        range_step(filter, "minQty", "maxQty", "stepSize");
                }
                Some("MIN_NOTIONAL") => {
                    filters.min_notional = dec(filter.get("notional"));
                }
                Some("PERCENT_PRICE") => {
                    filters.percent_price = dec(filter.get("multiplierUp"))
                        .zip(dec(filter.get("multiplierDown")))
                        .map(|(up, down)| PercentPrice { up, down });
                }
                Some("MAX_NUM_ORDERS") => {
                    filters.max_num_orders = count(filter, "limit");
                }
                Some("MAX_NUM_ALGO_ORDERS") => {
                    filters.max_num_algo_orders = count(filter, "limit");
                }
                _ => {}
            }
        }
        filters
    }

    pub fn check(
        &self,
        order: &FuturesOrder,
        mark_price: Option<Decimal>,
    ) -> Result<(), FilterViolation> {
        let market = matches!(order.kind, FuturesOrderKind::Market);
        let price = order.kind.price();
        if let (Some(rule), Some(price)) = (&self.price, price) {
            rule.check(price).map_err(FilterViolation::PriceFilter)?;
        }
        if let (Some(rule), Some(price), Some(mark)) =
            (&self.percent_price, price, mark_price)
        {
            let (bound, broken) = match order.side {
                Side::Buy => (mark * rule.up, price > mark * rule.up),
                Side::Sell => (mark * rule.down, price < mark * rule.down),
            };
            if broken {
                return Err(FilterViolation::PercentPrice(format!(
                    "{} beyond {} around the mark price {}",
                    decimal_text(price),
                    decimal_text(bound),
                    decimal_text(mark)
                )));
            }
        }
        if let Some(rule) = &self.lot {
            rule.check(order.quantity)
                .map_err(FilterViolation::LotSize)?;
        }
        if market && let Some(rule) = &self.market_lot {
            rule.check(order.quantity)
                .map_err(FilterViolation::MarketLotSize)?;
        }
        if let Some(min) = self.min_notional
            && order.reduce_only != Some(true)
        {
            let valued_at = if market { mark_price } else { price };
            if let Some(valued_at) = valued_at {
                let notional = valued_at * order.quantity;
                if notional < min {
                    return Err(FilterViolation::Notional(format!(
                        "{} below the minimum {}",
                        decimal_text(notional),
                        decimal_text(min)
                    )));
                }
            }
        }
        Ok(())
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesSymbol {
    pub symbol: String,
    pub status: String,
    pub contract_type: Option<String>,
    pub base_asset: String,
    pub quote_asset: String,
    pub margin_asset: Option<String>,
    pub price_precision: u32,
    pub quantity_precision: u32,
    pub trigger_protect: Option<Decimal>,
    pub order_types: Vec<String>,
    pub time_in_force: Vec<String>,
    pub filters: FuturesFilters,
}

impl FuturesSymbol {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            status: required(text(v, "status"), "status")?,
            contract_type: text(v, "contractType"),
            base_asset: required(text(v, "baseAsset"), "baseAsset")?,
            quote_asset: required(text(v, "quoteAsset"), "quoteAsset")?,
            margin_asset: text(v, "marginAsset"),
            price_precision: required(count(v, "pricePrecision"), "pricePrecision")?,
            quantity_precision: required(
                count(v, "quantityPrecision"),
                "quantityPrecision",
            )?,
            trigger_protect: dec(v.get("triggerProtect")),
            order_types: strings(v, "orderTypes"),
            time_in_force: strings(v, "timeInForce"),
            filters: FuturesFilters::from_exchange_info(v),
        })
    }

    pub fn parse_exchange_info(info: &Value) -> Result<Vec<Self>, ParseError> {
        required(info.get("symbols").and_then(|s| s.as_array()), "symbols")?
            .iter()
            .map(Self::parse)
            .collect()
    }

    pub fn is_trading(&self) -> bool {
        self.status == TRADING
    }

    pub fn is_perpetual(&self) -> bool {
        self.contract_type.as_deref() == Some("PERPETUAL")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use serde_json::json;

    use crate::framework::private::binance_usdm::order::FuturesTimeInForce;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn exchange_info() -> Value {
        json!({
            "rateLimits": [],
            "symbols": [{
                "symbol": "SOLUSDC", "pair": "SOLUSDC", "contractType": "PERPETUAL",
                "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "USDC", "marginAsset": "USDC",
                "pricePrecision": 4, "quantityPrecision": 2, "triggerProtect": "0.0500",
                "orderTypes": ["LIMIT", "MARKET", "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"],
                "timeInForce": ["GTC", "IOC", "FOK", "GTX", "GTD"],
                "filters": [
                    {"filterType": "PRICE_FILTER", "minPrice": "0.4200", "maxPrice": "6857", "tickSize": "0.0100"},
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "1000000", "stepSize": "0.01"},
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "0.01", "maxQty": "5000", "stepSize": "0.01"},
                    {"filterType": "MAX_NUM_ORDERS", "limit": 200},
                    {"filterType": "MAX_NUM_ALGO_ORDERS", "limit": 10},
                    {"filterType": "MIN_NOTIONAL", "notional": "5"},
                    {"filterType": "PERCENT_PRICE", "multiplierUp": "1.0500", "multiplierDown": "0.9500", "multiplierDecimal": "4"}
                ]
            }]
        })
    }

    #[test]
    fn a_contract_parses_with_its_rules() {
        let symbols = FuturesSymbol::parse_exchange_info(&exchange_info()).unwrap();
        let sol = &symbols[0];
        assert!(sol.is_trading() && sol.is_perpetual());
        assert_eq!(sol.margin_asset.as_deref(), Some("USDC"));
        assert_eq!((sol.price_precision, sol.quantity_precision), (4, 2));
        assert_eq!(sol.trigger_protect, Some(d("0.05")));
        assert!(sol.time_in_force.iter().any(|tif| tif == "GTX"));
        assert_eq!(sol.filters.min_notional, Some(d("5")));
        assert_eq!(sol.filters.max_num_orders, Some(200));
        assert_eq!(sol.filters.max_num_algo_orders, Some(10));
        assert_eq!(
            sol.filters.percent_price,
            Some(PercentPrice {
                up: d("1.05"),
                down: d("0.95")
            })
        );
        let tick = sol.filters.price.as_ref().unwrap();
        assert!(tick.check(d("150.45")).is_ok());
        assert!(tick.check(d("150.456")).is_err());
        let mut broken = exchange_info();
        broken["symbols"][0]
            .as_object_mut()
            .unwrap()
            .remove("quantityPrecision");
        assert_eq!(
            FuturesSymbol::parse_exchange_info(&broken)
                .unwrap_err()
                .what,
            "quantityPrecision"
        );
        assert_eq!(
            FuturesSymbol::parse_exchange_info(&json!({}))
                .unwrap_err()
                .what,
            "symbols"
        );
    }

    #[test]
    fn filters_check_tick_lot_notional_and_the_mark_price_band() {
        let filters = FuturesSymbol::parse_exchange_info(&exchange_info())
            .unwrap()
            .remove(0)
            .filters;
        let limit = |side: Side, qty: &str, price: &str| {
            FuturesOrder::limit(
                "SOLUSDC",
                side,
                d(qty),
                d(price),
                FuturesTimeInForce::Gtx,
            )
        };
        let mark = Some(d("150"));
        assert!(
            filters
                .check(&limit(Side::Buy, "0.05", "148.50"), mark)
                .is_ok()
        );
        assert!(matches!(
            filters.check(&limit(Side::Buy, "0.05", "148.505"), mark),
            Err(FilterViolation::PriceFilter(_))
        ));
        assert!(matches!(
            filters.check(&limit(Side::Buy, "0.055", "148.50"), mark),
            Err(FilterViolation::LotSize(_))
        ));
        assert!(matches!(
            filters.check(&limit(Side::Buy, "0.03", "148.50"), mark),
            Err(FilterViolation::Notional(_))
        ));
        assert!(matches!(
            filters.check(&limit(Side::Buy, "0.05", "157.51"), mark),
            Err(FilterViolation::PercentPrice(_))
        ));
        assert!(
            filters
                .check(&limit(Side::Buy, "0.05", "157.50"), mark)
                .is_ok()
        );
        assert!(matches!(
            filters.check(&limit(Side::Sell, "0.05", "142.49"), mark),
            Err(FilterViolation::PercentPrice(_))
        ));
        assert!(
            filters
                .check(&limit(Side::Sell, "0.05", "142.50"), mark)
                .is_ok()
        );
        assert!(
            filters
                .check(&limit(Side::Buy, "0.05", "100"), None)
                .is_ok()
        );
    }

    #[test]
    fn market_orders_use_the_mark_price_and_reduce_only_skips_the_notional() {
        let filters = FuturesSymbol::parse_exchange_info(&exchange_info())
            .unwrap()
            .remove(0)
            .filters;
        let small = FuturesOrder::market("SOLUSDC", Side::Sell, d("0.02"));
        assert!(matches!(
            filters.check(&small, Some(d("150"))),
            Err(FilterViolation::Notional(_))
        ));
        assert!(filters.check(&small, None).is_ok());
        assert!(
            filters
                .check(&small.clone().reducing(), Some(d("150")))
                .is_ok()
        );
        let huge = FuturesOrder::market("SOLUSDC", Side::Sell, d("6000"));
        assert!(matches!(
            filters.check(&huge, Some(d("150"))),
            Err(FilterViolation::MarketLotSize(_))
        ));
        let none = FuturesFilters::from_exchange_info(&json!({"symbol": "X"}));
        assert_eq!(none, FuturesFilters::default());
        assert!(none.check(&huge, Some(d("150"))).is_ok());
    }
}
