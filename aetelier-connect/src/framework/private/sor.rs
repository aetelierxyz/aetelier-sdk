use rust_decimal::Decimal;
use serde_json::Value;

use super::request::{OrderAnswer, ParseError, dec, flag, integer, required, text};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SorFill {
    pub match_type: Option<String>,
    pub price: Decimal,
    pub qty: Decimal,
    pub commission: Decimal,
    pub commission_asset: String,
    pub trade_id: Option<u64>,
    pub alloc_id: Option<u64>,
}

impl SorFill {
    fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            match_type: text(v, "matchType"),
            price: required(dec(v.get("price")), "fills.price")?,
            qty: required(dec(v.get("qty")), "fills.qty")?,
            commission: required(dec(v.get("commission")), "fills.commission")?,
            commission_asset: required(
                text(v, "commissionAsset"),
                "fills.commissionAsset",
            )?,
            trade_id: integer(v, "tradeId"),
            alloc_id: integer(v, "allocId"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SorReport {
    pub order: OrderAnswer,
    pub working_floor: Option<String>,
    pub used_sor: bool,
    pub fills: Vec<SorFill>,
}

impl SorReport {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let body = match v.as_array() {
            Some(list) => required(list.first(), "result")?,
            None => v,
        };
        let fills = match body.get("fills").and_then(|f| f.as_array()) {
            Some(fills) => fills
                .iter()
                .map(SorFill::parse)
                .collect::<Result<Vec<_>, ParseError>>()
                .map_err(|e| e.naming(body))?,
            None => Vec::new(),
        };
        Ok(Self {
            order: OrderAnswer::parse(body)?,
            working_floor: text(body, "workingFloor"),
            used_sor: flag(body, "usedSor"),
            fills,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use serde_json::json;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn documented() -> Value {
        json!([{
            "symbol": "BTCUSDT",
            "orderId": 2,
            "orderListId": -1,
            "clientOrderId": "sBI1KM6nNtOfj5tccZSKly",
            "transactTime": 1689149087774u64,
            "price": "31000.00000000",
            "origQty": "0.50000000",
            "executedQty": "0.50000000",
            "origQuoteOrderQty": "0.000000",
            "cummulativeQuoteQty": "14000.00000000",
            "status": "FILLED",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "side": "BUY",
            "workingTime": 1689149087774u64,
            "fills": [{
                "matchType": "ONE_PARTY_TRADE_REPORT",
                "price": "28000.00000000",
                "qty": "0.50000000",
                "commission": "0.00000000",
                "commissionAsset": "BTC",
                "tradeId": -1,
                "allocId": 0
            }],
            "workingFloor": "SOR",
            "selfTradePreventionMode": "NONE",
            "usedSor": true
        }])
    }

    #[test]
    fn the_documented_sor_answer_parses_with_its_allocation() {
        let report = SorReport::parse(&documented()).unwrap();
        assert!(report.used_sor);
        assert_eq!(report.working_floor.as_deref(), Some("SOR"));
        assert_eq!(report.order.order_id(), 2);
        assert_eq!(report.fills.len(), 1);
        assert_eq!(report.fills[0].trade_id, None);
        assert_eq!(report.fills[0].alloc_id, Some(0));
        assert_eq!(report.fills[0].price, d("28000"));
        assert_eq!(
            report.fills[0].match_type.as_deref(),
            Some("ONE_PARTY_TRADE_REPORT")
        );
    }

    #[test]
    fn an_object_answer_and_an_ack_are_read_too() {
        let object = documented()[0].clone();
        assert_eq!(SorReport::parse(&object).unwrap().order.order_id(), 2);
        let ack = json!({
            "symbol": "BTCUSDT",
            "orderId": 9,
            "orderListId": -1,
            "clientOrderId": "a1",
            "transactTime": 1689149087774u64
        });
        let report = SorReport::parse(&ack).unwrap();
        assert!(report.order.report().is_none());
        assert!(report.fills.is_empty() && !report.used_sor);
    }

    #[test]
    fn an_unreadable_fill_and_an_empty_answer_fail_and_name_the_order() {
        let mut broken = documented();
        broken[0]["fills"][0].as_object_mut().unwrap().remove("qty");
        let error = SorReport::parse(&broken).unwrap_err();
        assert_eq!(error.what, "fills.qty");
        assert_eq!(error.order_id, Some(2));
        assert_eq!(
            error.client_order_id.as_deref(),
            Some("sBI1KM6nNtOfj5tccZSKly")
        );
        assert_eq!(SorReport::parse(&json!([])).unwrap_err().what, "result");
    }
}
