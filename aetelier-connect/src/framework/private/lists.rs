use serde_json::{Map, Value, json};

use super::request::{
    NewOrder, OrderAnswer, OrderKind, ParseError, RequestError, ResponseType, StpMode,
    decimal_text, integer, required, text,
};
use super::status::EventParseError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderListLegs {
    Oco {
        above: NewOrder,
        below: NewOrder,
    },
    Oto {
        working: NewOrder,
        pending: NewOrder,
    },
    Otoco {
        working: NewOrder,
        pending_above: NewOrder,
        pending_below: NewOrder,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOrderList {
    pub legs: OrderListLegs,
    pub list_client_order_id: Option<String>,
    pub response_type: Option<ResponseType>,
    pub stp_mode: Option<StpMode>,
}

fn contingent(order: &NewOrder, leg: &'static str) -> Result<(), RequestError> {
    match order.kind {
        OrderKind::LimitMaker { .. }
        | OrderKind::StopLoss { .. }
        | OrderKind::StopLossLimit { .. }
        | OrderKind::TakeProfit { .. }
        | OrderKind::TakeProfitLimit { .. } => Ok(()),
        _ => Err(RequestError::ListKind(leg)),
    }
}

fn working(order: &NewOrder) -> Result<(), RequestError> {
    match order.kind {
        OrderKind::Limit { .. } | OrderKind::LimitMaker { .. } => Ok(()),
        _ => Err(RequestError::ListKind("working")),
    }
}

fn paired(first: &NewOrder, second: &NewOrder) -> Result<(), RequestError> {
    if first.side != second.side {
        return Err(RequestError::ListMismatch("side"));
    }
    if first.quantity != second.quantity {
        return Err(RequestError::ListMismatch("quantity"));
    }
    Ok(())
}

fn leg(params: &mut Map<String, Value>, prefix: &str, order: &NewOrder) {
    let key = |name: &str| format!("{prefix}{name}");
    params.insert(key("Type"), json!(order.kind.as_str()));
    if let Some(id) = &order.client_order_id {
        params.insert(key("ClientOrderId"), json!(id));
    }
    if let Some(price) = order.kind.price() {
        params.insert(key("Price"), json!(decimal_text(price)));
    }
    if let Some(stop) = order.kind.stop_price() {
        params.insert(key("StopPrice"), json!(decimal_text(stop)));
    }
    if let Some(delta) = order.trailing_delta {
        params.insert(key("TrailingDelta"), json!(delta));
    }
    if let Some(tif) = order.kind.time_in_force() {
        params.insert(key("TimeInForce"), json!(tif.as_str()));
    }
    if let Some(iceberg) = order.iceberg_qty {
        params.insert(key("IcebergQty"), json!(decimal_text(iceberg)));
    }
    if let Some(id) = order.strategy_id {
        params.insert(key("StrategyId"), json!(id));
    }
    if let Some(kind) = order.strategy_type {
        params.insert(key("StrategyType"), json!(kind));
    }
}

fn side_and_quantity(params: &mut Map<String, Value>, prefix: &str, order: &NewOrder) {
    params.insert(format!("{prefix}Side"), json!(order.side.as_str()));
    if let Some(quantity) = order.quantity {
        params.insert(format!("{prefix}Quantity"), json!(decimal_text(quantity)));
    }
}

impl NewOrderList {
    fn of(legs: OrderListLegs) -> Self {
        Self {
            legs,
            list_client_order_id: None,
            response_type: None,
            stp_mode: None,
        }
    }

    pub fn oco(above: NewOrder, below: NewOrder) -> Self {
        Self::of(OrderListLegs::Oco { above, below })
    }

    pub fn oto(working: NewOrder, pending: NewOrder) -> Self {
        Self::of(OrderListLegs::Oto { working, pending })
    }

    pub fn otoco(
        working: NewOrder,
        pending_above: NewOrder,
        pending_below: NewOrder,
    ) -> Self {
        Self::of(OrderListLegs::Otoco {
            working,
            pending_above,
            pending_below,
        })
    }

    pub fn with_list_client_order_id(mut self, id: impl Into<String>) -> Self {
        self.list_client_order_id = Some(id.into());
        self
    }

    pub fn method(&self) -> &'static str {
        match self.legs {
            OrderListLegs::Oco { .. } => "orderList.place.oco",
            OrderListLegs::Oto { .. } => "orderList.place.oto",
            OrderListLegs::Otoco { .. } => "orderList.place.otoco",
        }
    }

    pub fn orders(&self) -> Vec<&NewOrder> {
        match &self.legs {
            OrderListLegs::Oco { above, below } => vec![above, below],
            OrderListLegs::Oto { working, pending } => vec![working, pending],
            OrderListLegs::Otoco {
                working,
                pending_above,
                pending_below,
            } => vec![working, pending_above, pending_below],
        }
    }

    pub fn placed_at_once(&self) -> usize {
        match self.legs {
            OrderListLegs::Oco { .. } => 2,
            OrderListLegs::Oto { .. } | OrderListLegs::Otoco { .. } => 1,
        }
    }

    pub fn symbol(&self) -> &str {
        match &self.legs {
            OrderListLegs::Oco { above, .. } => &above.symbol,
            OrderListLegs::Oto { working, .. } | OrderListLegs::Otoco { working, .. } => {
                &working.symbol
            }
        }
    }

    pub fn require_client_order_ids(&self) -> Result<(), RequestError> {
        match self.list_client_order_id.as_deref() {
            Some(id) if !id.is_empty() => {}
            _ => return Err(RequestError::MissingClientOrderId),
        }
        for order in self.orders() {
            order.require_client_order_id()?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), RequestError> {
        let symbol = self.symbol();
        if self.orders().iter().any(|order| order.symbol != symbol) {
            return Err(RequestError::ListMismatch("symbol"));
        }
        match &self.legs {
            OrderListLegs::Oco { above, below } => {
                contingent(above, "above")?;
                contingent(below, "below")?;
                paired(above, below)?;
            }
            OrderListLegs::Oto {
                working: first,
                pending,
            } => {
                working(first)?;
                if matches!(pending.kind, OrderKind::MarketQuote { .. }) {
                    return Err(RequestError::ListKind("pending"));
                }
            }
            OrderListLegs::Otoco {
                working: first,
                pending_above,
                pending_below,
            } => {
                working(first)?;
                contingent(pending_above, "pending above")?;
                contingent(pending_below, "pending below")?;
                paired(pending_above, pending_below)?;
            }
        }
        for order in self.orders() {
            order.validate_leg(true)?;
        }
        Ok(())
    }

    pub fn params(&self) -> Result<Map<String, Value>, RequestError> {
        self.validate()?;
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol()));
        match &self.legs {
            OrderListLegs::Oco { above, below } => {
                params.insert("side".into(), json!(above.side.as_str()));
                if let Some(quantity) = above.quantity {
                    params.insert("quantity".into(), json!(decimal_text(quantity)));
                }
                leg(&mut params, "above", above);
                leg(&mut params, "below", below);
            }
            OrderListLegs::Oto { working, pending } => {
                leg(&mut params, "working", working);
                side_and_quantity(&mut params, "working", working);
                leg(&mut params, "pending", pending);
                side_and_quantity(&mut params, "pending", pending);
            }
            OrderListLegs::Otoco {
                working,
                pending_above,
                pending_below,
            } => {
                leg(&mut params, "working", working);
                side_and_quantity(&mut params, "working", working);
                side_and_quantity(&mut params, "pending", pending_above);
                leg(&mut params, "pendingAbove", pending_above);
                leg(&mut params, "pendingBelow", pending_below);
            }
        }
        if let Some(id) = &self.list_client_order_id {
            params.insert("listClientOrderId".into(), json!(id));
        }
        if let Some(kind) = self.response_type {
            params.insert("newOrderRespType".into(), json!(kind.as_str()));
        }
        if let Some(mode) = self.stp_mode {
            params.insert("selfTradePreventionMode".into(), json!(mode.as_str()));
        }
        Ok(params)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderListRef {
    Id(u64),
    ClientId(String),
}

impl OrderListRef {
    pub fn insert(&self, params: &mut Map<String, Value>, client_key: &str) {
        match self {
            Self::Id(id) => {
                params.insert("orderListId".into(), json!(id));
            }
            Self::ClientId(id) => {
                params.insert(client_key.into(), json!(id));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListStatusType {
    Response,
    ExecStarted,
    Updated,
    AllDone,
    Other(String),
}

impl ListStatusType {
    pub fn parse(text: &str) -> Self {
        match text {
            "RESPONSE" => Self::Response,
            "EXEC_STARTED" => Self::ExecStarted,
            "UPDATED" => Self::Updated,
            "ALL_DONE" => Self::AllDone,
            other => Self::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListOrderStatus {
    Executing,
    AllDone,
    Reject,
    Other(String),
}

impl ListOrderStatus {
    pub fn parse(text: &str) -> Self {
        match text {
            "EXECUTING" => Self::Executing,
            "ALL_DONE" => Self::AllDone,
            "REJECT" => Self::Reject,
            other => Self::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedOrder {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderListReport {
    pub order_list_id: u64,
    pub contingency_type: String,
    pub list_status_type: ListStatusType,
    pub list_order_status: ListOrderStatus,
    pub list_client_order_id: String,
    pub transaction_time: Option<u64>,
    pub symbol: String,
    pub orders: Vec<ListedOrder>,
    pub order_reports: Vec<OrderAnswer>,
}

impl OrderListReport {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let orders = required(v.get("orders").and_then(|o| o.as_array()), "orders")?
            .iter()
            .map(|order| {
                Ok(ListedOrder {
                    symbol: required(text(order, "symbol"), "symbol")?,
                    order_id: required(integer(order, "orderId"), "orderId")?,
                    client_order_id: required(
                        text(order, "clientOrderId"),
                        "clientOrderId",
                    )?,
                })
            })
            .collect::<Result<Vec<_>, ParseError>>()?;
        let order_reports = match v.get("orderReports").and_then(|r| r.as_array()) {
            Some(reports) => reports
                .iter()
                .map(OrderAnswer::parse)
                .collect::<Result<Vec<_>, ParseError>>()?,
            None => Vec::new(),
        };
        Ok(Self {
            order_list_id: required(integer(v, "orderListId"), "orderListId")?,
            contingency_type: required(text(v, "contingencyType"), "contingencyType")?,
            list_status_type: ListStatusType::parse(&required(
                text(v, "listStatusType"),
                "listStatusType",
            )?),
            list_order_status: ListOrderStatus::parse(&required(
                text(v, "listOrderStatus"),
                "listOrderStatus",
            )?),
            list_client_order_id: required(
                text(v, "listClientOrderId"),
                "listClientOrderId",
            )?,
            transaction_time: integer(v, "transactionTime"),
            symbol: required(text(v, "symbol"), "symbol")?,
            orders,
            order_reports,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        required(v.as_array(), "array")?
            .iter()
            .map(Self::parse)
            .collect()
    }

    pub fn is_done(&self) -> bool {
        self.list_order_status == ListOrderStatus::AllDone
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListStatus {
    pub event_time: u64,
    pub symbol: String,
    pub order_list_id: u64,
    pub contingency_type: String,
    pub list_status_type: ListStatusType,
    pub list_order_status: ListOrderStatus,
    pub reject_reason: String,
    pub list_client_order_id: String,
    pub transaction_time: u64,
    pub orders: Vec<ListedOrder>,
}

impl ListStatus {
    pub fn parse_event(v: &Value) -> Result<Self, EventParseError> {
        let need =
            |key: &str| text(v, key).ok_or_else(|| EventParseError(key.to_string()));
        let event_time = integer(v, "E").unwrap_or(0);
        let orders = v
            .get("O")
            .and_then(|o| o.as_array())
            .ok_or_else(|| EventParseError("O".to_string()))?
            .iter()
            .map(|order| {
                Ok(ListedOrder {
                    symbol: text(order, "s")
                        .ok_or_else(|| EventParseError("O.s".to_string()))?,
                    order_id: integer(order, "i")
                        .ok_or_else(|| EventParseError("O.i".to_string()))?,
                    client_order_id: text(order, "c")
                        .ok_or_else(|| EventParseError("O.c".to_string()))?,
                })
            })
            .collect::<Result<Vec<_>, EventParseError>>()?;
        Ok(Self {
            event_time,
            symbol: need("s")?,
            order_list_id: integer(v, "g")
                .ok_or_else(|| EventParseError("g".to_string()))?,
            contingency_type: need("c")?,
            list_status_type: ListStatusType::parse(&need("l")?),
            list_order_status: ListOrderStatus::parse(&need("L")?),
            reject_reason: text(v, "r").unwrap_or_default(),
            list_client_order_id: need("C")?,
            transaction_time: integer(v, "T").unwrap_or(event_time),
            orders,
        })
    }

    pub fn is_done(&self) -> bool {
        self.list_order_status == ListOrderStatus::AllDone
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use rust_decimal::Decimal;

    use crate::framework::private::request::{Side, TimeInForce};

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn stop_limit(side: Side, price: &str, stop: &str, id: &str) -> NewOrder {
        let mut order = NewOrder::new(
            "LTCBNB",
            side,
            OrderKind::StopLossLimit {
                price: d(price),
                stop_price: Some(d(stop)),
                time_in_force: TimeInForce::Gtc,
            },
        );
        order.quantity = Some(d("1"));
        order.with_client_order_id(id)
    }

    fn maker(side: Side, price: &str, id: &str) -> NewOrder {
        NewOrder::limit_maker("LTCBNB", side, d("1"), d(price)).with_client_order_id(id)
    }

    #[test]
    fn an_oco_renders_the_documented_parameters() {
        let list = NewOrderList::oco(
            stop_limit(Side::Buy, "1.5", "1.50000001", "above1"),
            maker(Side::Buy, "1.49999999", "below1"),
        )
        .with_list_client_order_id("list1");
        assert_eq!(list.method(), "orderList.place.oco");
        assert_eq!(list.placed_at_once(), 2);
        assert!(list.require_client_order_ids().is_ok());
        let params = list.params().unwrap();
        assert_eq!(params["symbol"], "LTCBNB");
        assert_eq!(params["side"], "BUY");
        assert_eq!(params["quantity"], "1");
        assert_eq!(params["aboveType"], "STOP_LOSS_LIMIT");
        assert_eq!(params["abovePrice"], "1.5");
        assert_eq!(params["aboveStopPrice"], "1.50000001");
        assert_eq!(params["aboveTimeInForce"], "GTC");
        assert_eq!(params["aboveClientOrderId"], "above1");
        assert_eq!(params["belowType"], "LIMIT_MAKER");
        assert_eq!(params["belowPrice"], "1.49999999");
        assert_eq!(params["belowClientOrderId"], "below1");
        assert_eq!(params["listClientOrderId"], "list1");
        assert!(params.get("belowStopPrice").is_none());
        assert!(params.get("belowTimeInForce").is_none());
        assert!(params.get("aboveSide").is_none());
    }

    #[test]
    fn an_oto_and_an_otoco_render_their_working_and_pending_orders() {
        let working =
            NewOrder::limit("LTCBNB", Side::Buy, d("2"), d("1.4"), TimeInForce::Gtc)
                .with_client_order_id("w1");
        let mut pending = NewOrder::new(
            "LTCBNB",
            Side::Sell,
            OrderKind::StopLoss { stop_price: None },
        );
        pending.quantity = Some(d("2"));
        pending.trailing_delta = Some(150);
        let pending = pending.with_client_order_id("p1");
        let mut oto =
            NewOrderList::oto(working.clone(), pending).with_list_client_order_id("oto1");
        oto.response_type = Some(ResponseType::Full);
        oto.stp_mode = Some(StpMode::ExpireMaker);
        assert_eq!(oto.method(), "orderList.place.oto");
        assert_eq!(oto.placed_at_once(), 1);
        let params = oto.params().unwrap();
        assert_eq!(params["workingType"], "LIMIT");
        assert_eq!(params["workingSide"], "BUY");
        assert_eq!(params["workingPrice"], "1.4");
        assert_eq!(params["workingQuantity"], "2");
        assert_eq!(params["workingTimeInForce"], "GTC");
        assert_eq!(params["workingClientOrderId"], "w1");
        assert_eq!(params["pendingType"], "STOP_LOSS");
        assert_eq!(params["pendingSide"], "SELL");
        assert_eq!(params["pendingQuantity"], "2");
        assert_eq!(params["pendingTrailingDelta"], 150);
        assert_eq!(params["pendingClientOrderId"], "p1");
        assert_eq!(params["newOrderRespType"], "FULL");
        assert_eq!(params["selfTradePreventionMode"], "EXPIRE_MAKER");
        assert!(params.get("pendingStopPrice").is_none());

        let otoco = NewOrderList::otoco(
            working,
            maker(Side::Sell, "1.6", "pa1"),
            stop_limit(Side::Sell, "1.2", "1.25", "pb1"),
        )
        .with_list_client_order_id("otoco1");
        assert_eq!(otoco.method(), "orderList.place.otoco");
        assert_eq!(otoco.orders().len(), 3);
        let params = otoco.params().unwrap();
        assert_eq!(params["pendingSide"], "SELL");
        assert_eq!(params["pendingQuantity"], "1");
        assert_eq!(params["pendingAboveType"], "LIMIT_MAKER");
        assert_eq!(params["pendingAbovePrice"], "1.6");
        assert_eq!(params["pendingAboveClientOrderId"], "pa1");
        assert_eq!(params["pendingBelowType"], "STOP_LOSS_LIMIT");
        assert_eq!(params["pendingBelowPrice"], "1.2");
        assert_eq!(params["pendingBelowStopPrice"], "1.25");
        assert_eq!(params["pendingBelowTimeInForce"], "GTC");
        assert!(params.get("pendingAboveSide").is_none());
        assert!(params.get("pendingType").is_none());
    }

    #[test]
    fn a_list_is_refused_for_a_wrong_kind_a_mismatch_or_a_missing_id() {
        let above = stop_limit(Side::Buy, "1.5", "1.50000001", "a");
        let below = maker(Side::Buy, "1.49999999", "b");

        let nameless = NewOrderList::oco(above.clone(), below.clone());
        assert_eq!(
            nameless.require_client_order_ids().unwrap_err(),
            RequestError::MissingClientOrderId
        );
        let mut unnamed_leg = below.clone();
        unnamed_leg.client_order_id = None;
        assert_eq!(
            NewOrderList::oco(above.clone(), unnamed_leg)
                .with_list_client_order_id("l")
                .require_client_order_ids()
                .unwrap_err(),
            RequestError::MissingClientOrderId
        );

        let limit =
            NewOrder::limit("LTCBNB", Side::Buy, d("1"), d("1.4"), TimeInForce::Gtc);
        assert_eq!(
            NewOrderList::oco(above.clone(), limit.clone())
                .params()
                .unwrap_err(),
            RequestError::ListKind("below")
        );
        assert_eq!(
            NewOrderList::oco(above.clone(), maker(Side::Sell, "1.4", "b"))
                .params()
                .unwrap_err(),
            RequestError::ListMismatch("side")
        );
        let mut bigger = below.clone();
        bigger.quantity = Some(d("2"));
        assert_eq!(
            NewOrderList::oco(above.clone(), bigger)
                .params()
                .unwrap_err(),
            RequestError::ListMismatch("quantity")
        );
        let mut elsewhere = below.clone();
        elsewhere.symbol = "BTCUSDT".into();
        assert_eq!(
            NewOrderList::oco(above.clone(), elsewhere)
                .params()
                .unwrap_err(),
            RequestError::ListMismatch("symbol")
        );
        assert_eq!(
            NewOrderList::oto(above.clone(), below.clone())
                .params()
                .unwrap_err(),
            RequestError::ListKind("working")
        );
        assert_eq!(
            NewOrderList::oto(
                limit.clone(),
                NewOrder::market_quote("LTCBNB", Side::Sell, d("5"))
            )
            .params()
            .unwrap_err(),
            RequestError::ListKind("pending")
        );
        assert_eq!(
            NewOrderList::otoco(limit.clone(), limit.clone(), below.clone())
                .params()
                .unwrap_err(),
            RequestError::ListKind("pending above")
        );
        let mut untriggered = NewOrder::new(
            "LTCBNB",
            Side::Sell,
            OrderKind::StopLoss { stop_price: None },
        );
        untriggered.quantity = Some(d("1"));
        assert_eq!(
            NewOrderList::oto(limit.clone(), untriggered)
                .params()
                .unwrap_err(),
            RequestError::MissingTrigger
        );

        let mut iceberg_maker = below.clone();
        iceberg_maker.iceberg_qty = Some(d("0.5"));
        assert!(
            NewOrderList::oco(above.clone(), iceberg_maker.clone())
                .params()
                .is_ok()
        );
        assert_eq!(
            iceberg_maker.params().unwrap_err(),
            RequestError::IcebergNeedsGtc
        );
    }

    fn placed() -> Value {
        json!({
            "orderListId": 2,
            "contingencyType": "OCO",
            "listStatusType": "EXEC_STARTED",
            "listOrderStatus": "EXECUTING",
            "listClientOrderId": "cKPMnDCbcLQILtDYM4f4fX",
            "transactionTime": 1711062760648u64,
            "symbol": "LTCBNB",
            "orders": [
                {"symbol": "LTCBNB", "orderId": 2, "clientOrderId": "0m6I4wfxvTUrOBSMUl0OPU"},
                {"symbol": "LTCBNB", "orderId": 3, "clientOrderId": "Z2IMlR79XNY5LU0tOxrWyW"}
            ],
            "orderReports": [
                {
                    "symbol": "LTCBNB", "orderId": 2, "orderListId": 2,
                    "clientOrderId": "0m6I4wfxvTUrOBSMUl0OPU", "transactTime": 1711062760648u64,
                    "price": "1.50000000", "origQty": "1.000000", "executedQty": "0.000000",
                    "origQuoteOrderQty": "0.000000", "cummulativeQuoteQty": "0.00000000",
                    "status": "NEW", "timeInForce": "GTC", "type": "STOP_LOSS_LIMIT", "side": "BUY",
                    "stopPrice": "1.50000001", "workingTime": -1, "selfTradePreventionMode": "NONE"
                },
                {
                    "symbol": "LTCBNB", "orderId": 3, "orderListId": 2,
                    "clientOrderId": "Z2IMlR79XNY5LU0tOxrWyW", "transactTime": 1711062760648u64,
                    "price": "1.49999999", "origQty": "1.000000", "executedQty": "0.000000",
                    "origQuoteOrderQty": "0.000000", "cummulativeQuoteQty": "0.00000000",
                    "status": "NEW", "timeInForce": "GTC", "type": "LIMIT_MAKER", "side": "BUY",
                    "workingTime": 1711062760648u64, "selfTradePreventionMode": "NONE"
                }
            ]
        })
    }

    #[test]
    fn the_documented_list_answers_parse() {
        let report = OrderListReport::parse(&placed()).unwrap();
        assert_eq!(report.order_list_id, 2);
        assert_eq!(report.contingency_type, "OCO");
        assert_eq!(report.list_status_type, ListStatusType::ExecStarted);
        assert_eq!(report.list_order_status, ListOrderStatus::Executing);
        assert!(!report.is_done());
        assert_eq!(report.orders.len(), 2);
        assert_eq!(report.orders[1].order_id, 3);
        assert_eq!(report.order_reports.len(), 2);
        let first = report.order_reports[0].report().unwrap();
        assert_eq!(first.stop_price, Some(d("1.50000001")));
        assert_eq!(first.working_time, None);
        assert_eq!(first.order_list_id, 2);

        let mut status = placed();
        status.as_object_mut().unwrap().remove("orderReports");
        status["listStatusType"] = json!("ALL_DONE");
        status["listOrderStatus"] = json!("ALL_DONE");
        let report = OrderListReport::parse(&status).unwrap();
        assert!(report.order_reports.is_empty() && report.is_done());
        assert_eq!(
            OrderListReport::parse_list(&json!([status.clone(), status]))
                .unwrap()
                .len(),
            2
        );

        let mut acked = placed();
        acked["orderReports"] = json!([
            {"symbol": "LTCBNB", "orderId": 2, "orderListId": 2, "clientOrderId": "a", "transactTime": 1},
            {"symbol": "LTCBNB", "orderId": 3, "orderListId": 2, "clientOrderId": "b", "transactTime": 1}
        ]);
        let report = OrderListReport::parse(&acked).unwrap();
        assert!(
            report
                .order_reports
                .iter()
                .all(|answer| answer.report().is_none())
        );

        let mut broken = placed();
        broken["orderReports"][1]
            .as_object_mut()
            .unwrap()
            .remove("executedQty");
        let error = OrderListReport::parse(&broken).unwrap_err();
        assert_eq!(error.what, "executedQty");
        assert_eq!(error.order_id, Some(3));
        let mut listless = placed();
        listless.as_object_mut().unwrap().remove("orders");
        assert_eq!(
            OrderListReport::parse(&listless).unwrap_err().what,
            "orders"
        );
        assert_eq!(
            OrderListReport::parse_list(&json!({})).unwrap_err().what,
            "array"
        );
        assert_eq!(
            ListStatusType::parse("SOMETHING"),
            ListStatusType::Other("SOMETHING".into())
        );
        assert_eq!(ListOrderStatus::parse("REJECT"), ListOrderStatus::Reject);
    }

    #[test]
    fn a_list_reference_renders_its_id_or_the_named_client_key() {
        let mut params = Map::new();
        OrderListRef::Id(7).insert(&mut params, "listClientOrderId");
        assert_eq!(params["orderListId"], 7);
        let mut params = Map::new();
        OrderListRef::ClientId("l1".into()).insert(&mut params, "origClientOrderId");
        assert_eq!(params["origClientOrderId"], "l1");
        assert!(params.get("orderListId").is_none());
    }

    #[test]
    fn the_documented_list_event_parses() {
        let event = json!({
            "e": "listStatus",
            "E": 1564035303637u64,
            "s": "ETHBTC",
            "g": 2,
            "c": "OCO",
            "l": "EXEC_STARTED",
            "L": "EXECUTING",
            "r": "NONE",
            "C": "F4QN4G8DlFATFlIUQ0cjdD",
            "T": 1564035303625u64,
            "O": [
                {"s": "ETHBTC", "i": 17, "c": "AJYsMjErWJesZvqlJCTUgL"},
                {"s": "ETHBTC", "i": 18, "c": "bfYPSQdLoqAJeNrOr9adzq"}
            ]
        });
        let status = ListStatus::parse_event(&event).unwrap();
        assert_eq!(status.order_list_id, 2);
        assert_eq!(status.list_status_type, ListStatusType::ExecStarted);
        assert_eq!(status.reject_reason, "NONE");
        assert_eq!(status.transaction_time, 1564035303625);
        assert_eq!(status.orders[1].client_order_id, "bfYPSQdLoqAJeNrOr9adzq");
        assert!(!status.is_done());
        let mut broken = event.clone();
        broken.as_object_mut().unwrap().remove("g");
        assert_eq!(ListStatus::parse_event(&broken).unwrap_err().0, "g");
        let mut legless = event;
        legless["O"][0].as_object_mut().unwrap().remove("i");
        assert_eq!(ListStatus::parse_event(&legless).unwrap_err().0, "O.i");
    }
}
