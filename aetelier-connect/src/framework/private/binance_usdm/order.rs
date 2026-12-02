use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

use crate::framework::private::request::{
    OrderRef, OrderStatus, ParseError, RequestError, Side, dec, decimal_text, flag,
    integer, required, text,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuturesTimeInForce {
    Gtc,
    Ioc,
    Fok,
    Gtx,
    Gtd,
    Rpi,
}

impl FuturesTimeInForce {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "GTC",
            Self::Ioc => "IOC",
            Self::Fok => "FOK",
            Self::Gtx => "GTX",
            Self::Gtd => "GTD",
            Self::Rpi => "RPI",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PositionSide {
    Both,
    Long,
    Short,
}

impl PositionSide {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Both => "BOTH",
            Self::Long => "LONG",
            Self::Short => "SHORT",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "BOTH" => Some(Self::Both),
            "LONG" => Some(Self::Long),
            "SHORT" => Some(Self::Short),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceMatch {
    Opponent,
    Opponent5,
    Opponent10,
    Opponent20,
    Queue,
    Queue5,
    Queue10,
    Queue20,
}

impl PriceMatch {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Opponent => "OPPONENT",
            Self::Opponent5 => "OPPONENT_5",
            Self::Opponent10 => "OPPONENT_10",
            Self::Opponent20 => "OPPONENT_20",
            Self::Queue => "QUEUE",
            Self::Queue5 => "QUEUE_5",
            Self::Queue10 => "QUEUE_10",
            Self::Queue20 => "QUEUE_20",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuturesResponseType {
    Ack,
    Result,
}

impl FuturesResponseType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ack => "ACK",
            Self::Result => "RESULT",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuturesStp {
    None,
    ExpireTaker,
    ExpireBoth,
    ExpireMaker,
}

impl FuturesStp {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::ExpireTaker => "EXPIRE_TAKER",
            Self::ExpireBoth => "EXPIRE_BOTH",
            Self::ExpireMaker => "EXPIRE_MAKER",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkingType {
    MarkPrice,
    ContractPrice,
}

impl WorkingType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MarkPrice => "MARK_PRICE",
            Self::ContractPrice => "CONTRACT_PRICE",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitPrice {
    At(Decimal),
    Match(PriceMatch),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FuturesOrderKind {
    Limit {
        price: LimitPrice,
        time_in_force: FuturesTimeInForce,
    },
    Market,
}

impl FuturesOrderKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Limit { .. } => "LIMIT",
            Self::Market => "MARKET",
        }
    }

    pub fn price(&self) -> Option<Decimal> {
        match self {
            Self::Limit {
                price: LimitPrice::At(price),
                ..
            } => Some(*price),
            _ => None,
        }
    }

    pub fn time_in_force(&self) -> Option<FuturesTimeInForce> {
        match self {
            Self::Limit { time_in_force, .. } => Some(*time_in_force),
            Self::Market => None,
        }
    }
}

fn truth(value: bool) -> Value {
    json!(if value { "true" } else { "false" })
}

fn date_rule(
    time_in_force: Option<FuturesTimeInForce>,
    good_till_date: Option<u64>,
) -> Result<(), RequestError> {
    match (time_in_force, good_till_date) {
        (Some(FuturesTimeInForce::Gtd), None) => Err(RequestError::MissingGoodTillDate),
        (Some(FuturesTimeInForce::Gtd), Some(_)) | (_, None) => Ok(()),
        (_, Some(_)) => Err(RequestError::GoodTillDateNotAllowed),
    }
}

fn named(id: Option<&str>) -> Result<&str, RequestError> {
    match id {
        Some(id) if !id.is_empty() => Ok(id),
        _ => Err(RequestError::MissingClientOrderId),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesOrder {
    pub symbol: String,
    pub side: Side,
    pub kind: FuturesOrderKind,
    pub quantity: Decimal,
    pub position_side: Option<PositionSide>,
    pub reduce_only: Option<bool>,
    pub client_order_id: Option<String>,
    pub response_type: Option<FuturesResponseType>,
    pub stp_mode: Option<FuturesStp>,
    pub good_till_date: Option<u64>,
}

impl FuturesOrder {
    pub fn new(
        symbol: impl Into<String>,
        side: Side,
        kind: FuturesOrderKind,
        quantity: Decimal,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            kind,
            quantity,
            position_side: None,
            reduce_only: None,
            client_order_id: None,
            response_type: None,
            stp_mode: None,
            good_till_date: None,
        }
    }

    pub fn limit(
        symbol: impl Into<String>,
        side: Side,
        quantity: Decimal,
        price: Decimal,
        time_in_force: FuturesTimeInForce,
    ) -> Self {
        Self::new(
            symbol,
            side,
            FuturesOrderKind::Limit {
                price: LimitPrice::At(price),
                time_in_force,
            },
            quantity,
        )
    }

    pub fn post_only(
        symbol: impl Into<String>,
        side: Side,
        quantity: Decimal,
        price: Decimal,
    ) -> Self {
        Self::limit(symbol, side, quantity, price, FuturesTimeInForce::Gtx)
    }

    pub fn market(symbol: impl Into<String>, side: Side, quantity: Decimal) -> Self {
        Self::new(symbol, side, FuturesOrderKind::Market, quantity)
    }

    pub fn with_client_order_id(mut self, id: impl Into<String>) -> Self {
        self.client_order_id = Some(id.into());
        self
    }

    pub fn reducing(mut self) -> Self {
        self.reduce_only = Some(true);
        self
    }

    pub fn require_client_order_id(&self) -> Result<&str, RequestError> {
        named(self.client_order_id.as_deref())
    }

    pub fn validate(&self) -> Result<(), RequestError> {
        date_rule(self.kind.time_in_force(), self.good_till_date)
    }

    pub fn params(&self) -> Result<Map<String, Value>, RequestError> {
        self.validate()?;
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol));
        params.insert("side".into(), json!(self.side.as_str()));
        params.insert("type".into(), json!(self.kind.as_str()));
        if let FuturesOrderKind::Limit {
            price,
            time_in_force,
        } = &self.kind
        {
            params.insert("timeInForce".into(), json!(time_in_force.as_str()));
            match price {
                LimitPrice::At(price) => {
                    params.insert("price".into(), json!(decimal_text(*price)));
                }
                LimitPrice::Match(rule) => {
                    params.insert("priceMatch".into(), json!(rule.as_str()));
                }
            }
        }
        params.insert("quantity".into(), json!(decimal_text(self.quantity)));
        if let Some(side) = self.position_side {
            params.insert("positionSide".into(), json!(side.as_str()));
        }
        if let Some(reduce_only) = self.reduce_only {
            params.insert("reduceOnly".into(), truth(reduce_only));
        }
        if let Some(id) = &self.client_order_id {
            params.insert("newClientOrderId".into(), json!(id));
        }
        if let Some(kind) = self.response_type {
            params.insert("newOrderRespType".into(), json!(kind.as_str()));
        }
        if let Some(mode) = self.stp_mode {
            params.insert("selfTradePreventionMode".into(), json!(mode.as_str()));
        }
        if let Some(date) = self.good_till_date {
            params.insert("goodTillDate".into(), json!(date));
        }
        Ok(params)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModifyOrder {
    pub symbol: String,
    pub by: OrderRef,
    pub side: Side,
    pub quantity: Decimal,
    pub price: Decimal,
}

impl ModifyOrder {
    pub fn params(&self) -> Map<String, Value> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol));
        self.by.insert(&mut params, "orderId", "origClientOrderId");
        params.insert("side".into(), json!(self.side.as_str()));
        params.insert("quantity".into(), json!(decimal_text(self.quantity)));
        params.insert("price".into(), json!(decimal_text(self.price)));
        params
    }
}

pub fn order_ref_params(symbol: &str, by: &OrderRef) -> Map<String, Value> {
    let mut params = Map::new();
    params.insert("symbol".into(), json!(symbol));
    by.insert(&mut params, "orderId", "origClientOrderId");
    params
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesOrderReport {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
    pub status: OrderStatus,
    pub price: Decimal,
    pub orig_qty: Decimal,
    pub executed_qty: Decimal,
    pub avg_price: Option<Decimal>,
    pub cum_quote: Option<Decimal>,
    pub kind: String,
    pub orig_kind: Option<String>,
    pub time_in_force: Option<String>,
    pub side: Option<Side>,
    pub position_side: Option<PositionSide>,
    pub reduce_only: bool,
    pub close_position: bool,
    pub stop_price: Option<Decimal>,
    pub working_type: Option<String>,
    pub price_match: Option<String>,
    pub stp_mode: Option<String>,
    pub good_till_date: Option<u64>,
    pub time: Option<u64>,
    pub update_time: Option<u64>,
}

impl FuturesOrderReport {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Self::read(v).map_err(|e| e.naming(v))
    }

    fn read(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            order_id: required(integer(v, "orderId"), "orderId")?,
            client_order_id: required(text(v, "clientOrderId"), "clientOrderId")?,
            status: OrderStatus::parse(&required(text(v, "status"), "status")?),
            price: required(dec(v.get("price")), "price")?,
            orig_qty: required(dec(v.get("origQty")), "origQty")?,
            executed_qty: required(dec(v.get("executedQty")), "executedQty")?,
            avg_price: dec(v.get("avgPrice")),
            cum_quote: dec(v.get("cumQuote")),
            kind: text(v, "type").unwrap_or_default(),
            orig_kind: text(v, "origType"),
            time_in_force: text(v, "timeInForce"),
            side: text(v, "side").as_deref().and_then(Side::parse),
            position_side: text(v, "positionSide")
                .as_deref()
                .and_then(PositionSide::parse),
            reduce_only: flag(v, "reduceOnly"),
            close_position: flag(v, "closePosition"),
            stop_price: dec(v.get("stopPrice")),
            working_type: text(v, "workingType"),
            price_match: text(v, "priceMatch"),
            stp_mode: text(v, "selfTradePreventionMode"),
            good_till_date: integer(v, "goodTillDate"),
            time: integer(v, "time"),
            update_time: integer(v, "updateTime"),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        required(v.as_array(), "array")?
            .iter()
            .map(Self::parse)
            .collect()
    }

    pub fn remaining_qty(&self) -> Decimal {
        self.orig_qty - self.executed_qty
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlgoKind {
    StopMarket {
        trigger_price: Decimal,
    },
    TakeProfitMarket {
        trigger_price: Decimal,
    },
    Stop {
        trigger_price: Decimal,
        price: Decimal,
    },
    TakeProfit {
        trigger_price: Decimal,
        price: Decimal,
    },
    TrailingStopMarket {
        callback_rate: Decimal,
        activate_price: Option<Decimal>,
    },
}

impl AlgoKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StopMarket { .. } => "STOP_MARKET",
            Self::TakeProfitMarket { .. } => "TAKE_PROFIT_MARKET",
            Self::Stop { .. } => "STOP",
            Self::TakeProfit { .. } => "TAKE_PROFIT",
            Self::TrailingStopMarket { .. } => "TRAILING_STOP_MARKET",
        }
    }

    pub fn trigger_price(&self) -> Option<Decimal> {
        match self {
            Self::StopMarket { trigger_price }
            | Self::TakeProfitMarket { trigger_price }
            | Self::Stop { trigger_price, .. }
            | Self::TakeProfit { trigger_price, .. } => Some(*trigger_price),
            Self::TrailingStopMarket { .. } => None,
        }
    }

    pub fn price(&self) -> Option<Decimal> {
        match self {
            Self::Stop { price, .. } | Self::TakeProfit { price, .. } => Some(*price),
            _ => None,
        }
    }

    fn closes_position(&self) -> bool {
        matches!(
            self,
            Self::StopMarket { .. } | Self::TakeProfitMarket { .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlgoSize {
    Quantity(Decimal),
    ClosePosition,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlgoOrder {
    pub symbol: String,
    pub side: Side,
    pub kind: AlgoKind,
    pub size: AlgoSize,
    pub working_type: Option<WorkingType>,
    pub price_protect: Option<bool>,
    pub reduce_only: Option<bool>,
    pub position_side: Option<PositionSide>,
    pub time_in_force: Option<FuturesTimeInForce>,
    pub client_algo_id: Option<String>,
    pub response_type: Option<FuturesResponseType>,
    pub stp_mode: Option<FuturesStp>,
    pub good_till_date: Option<u64>,
}

impl AlgoOrder {
    pub fn new(
        symbol: impl Into<String>,
        side: Side,
        kind: AlgoKind,
        size: AlgoSize,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            kind,
            size,
            working_type: None,
            price_protect: None,
            reduce_only: None,
            position_side: None,
            time_in_force: None,
            client_algo_id: None,
            response_type: None,
            stp_mode: None,
            good_till_date: None,
        }
    }

    pub fn with_client_algo_id(mut self, id: impl Into<String>) -> Self {
        self.client_algo_id = Some(id.into());
        self
    }

    pub fn on_mark_price(mut self) -> Self {
        self.working_type = Some(WorkingType::MarkPrice);
        self
    }

    pub fn require_client_algo_id(&self) -> Result<&str, RequestError> {
        named(self.client_algo_id.as_deref())
    }

    pub fn validate(&self) -> Result<(), RequestError> {
        if self.size == AlgoSize::ClosePosition
            && (!self.kind.closes_position() || self.reduce_only.is_some())
        {
            return Err(RequestError::ClosePositionConflict);
        }
        if self.time_in_force == Some(FuturesTimeInForce::Rpi) {
            return Err(RequestError::TimeInForceNotAllowed);
        }
        date_rule(self.time_in_force, self.good_till_date)
    }

    pub fn params(&self) -> Result<Map<String, Value>, RequestError> {
        self.validate()?;
        let mut params = Map::new();
        params.insert("algoType".into(), json!("CONDITIONAL"));
        params.insert("symbol".into(), json!(self.symbol));
        params.insert("side".into(), json!(self.side.as_str()));
        params.insert("type".into(), json!(self.kind.as_str()));
        if let Some(trigger) = self.kind.trigger_price() {
            params.insert("triggerPrice".into(), json!(decimal_text(trigger)));
        }
        if let Some(price) = self.kind.price() {
            params.insert("price".into(), json!(decimal_text(price)));
        }
        if let AlgoKind::TrailingStopMarket {
            callback_rate,
            activate_price,
        } = &self.kind
        {
            params.insert("callbackRate".into(), json!(decimal_text(*callback_rate)));
            if let Some(activate) = activate_price {
                params.insert("activatePrice".into(), json!(decimal_text(*activate)));
            }
        }
        match self.size {
            AlgoSize::Quantity(quantity) => {
                params.insert("quantity".into(), json!(decimal_text(quantity)));
            }
            AlgoSize::ClosePosition => {
                params.insert("closePosition".into(), truth(true));
            }
        }
        if let Some(working) = self.working_type {
            params.insert("workingType".into(), json!(working.as_str()));
        }
        if let Some(protect) = self.price_protect {
            params.insert("priceProtect".into(), truth(protect));
        }
        if let Some(reduce_only) = self.reduce_only {
            params.insert("reduceOnly".into(), truth(reduce_only));
        }
        if let Some(side) = self.position_side {
            params.insert("positionSide".into(), json!(side.as_str()));
        }
        if let Some(tif) = self.time_in_force {
            params.insert("timeInForce".into(), json!(tif.as_str()));
        }
        if let Some(id) = &self.client_algo_id {
            params.insert("clientAlgoId".into(), json!(id));
        }
        if let Some(kind) = self.response_type {
            params.insert("newOrderRespType".into(), json!(kind.as_str()));
        }
        if let Some(mode) = self.stp_mode {
            params.insert("selfTradePreventionMode".into(), json!(mode.as_str()));
        }
        if let Some(date) = self.good_till_date {
            params.insert("goodTillDate".into(), json!(date));
        }
        Ok(params)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlgoRef {
    Id(u64),
    ClientId(String),
}

impl AlgoRef {
    pub fn insert(&self, params: &mut Map<String, Value>) {
        match self {
            Self::Id(id) => {
                params.insert("algoId".into(), json!(id));
            }
            Self::ClientId(id) => {
                params.insert("clientAlgoId".into(), json!(id));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlgoStatus {
    New,
    Canceled,
    Triggering,
    Triggered,
    Finished,
    Rejected,
    Expired,
    Other(String),
}

impl AlgoStatus {
    pub fn parse(text: &str) -> Self {
        match text {
            "NEW" => Self::New,
            "CANCELED" => Self::Canceled,
            "TRIGGERING" => Self::Triggering,
            "TRIGGERED" => Self::Triggered,
            "FINISHED" => Self::Finished,
            "REJECTED" => Self::Rejected,
            "EXPIRED" => Self::Expired,
            other => Self::Other(other.to_string()),
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(self, Self::New | Self::Triggering)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlgoReport {
    pub algo_id: u64,
    pub client_algo_id: String,
    pub symbol: String,
    pub status: AlgoStatus,
    pub order_type: String,
    pub side: Option<Side>,
    pub position_side: Option<PositionSide>,
    pub quantity: Option<Decimal>,
    pub trigger_price: Option<Decimal>,
    pub price: Option<Decimal>,
    pub working_type: Option<String>,
    pub close_position: bool,
    pub reduce_only: bool,
    pub price_protect: bool,
    pub create_time: Option<u64>,
    pub update_time: Option<u64>,
    pub trigger_time: Option<u64>,
}

impl AlgoReport {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            algo_id: required(integer(v, "algoId"), "algoId")?,
            client_algo_id: required(text(v, "clientAlgoId"), "clientAlgoId")?,
            symbol: required(text(v, "symbol"), "symbol")?,
            status: AlgoStatus::parse(&required(text(v, "algoStatus"), "algoStatus")?),
            order_type: text(v, "orderType").unwrap_or_default(),
            side: text(v, "side").as_deref().and_then(Side::parse),
            position_side: text(v, "positionSide")
                .as_deref()
                .and_then(PositionSide::parse),
            quantity: dec(v.get("quantity")),
            trigger_price: dec(v.get("triggerPrice")),
            price: dec(v.get("price")),
            working_type: text(v, "workingType"),
            close_position: flag(v, "closePosition"),
            reduce_only: flag(v, "reduceOnly"),
            price_protect: flag(v, "priceProtect"),
            create_time: integer(v, "createTime"),
            update_time: integer(v, "updateTime"),
            trigger_time: integer(v, "triggerTime"),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        required(v.as_array(), "array")?
            .iter()
            .map(Self::parse)
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlgoCancel {
    pub algo_id: u64,
    pub client_algo_id: Option<String>,
    pub code: Option<String>,
    pub msg: Option<String>,
}

impl AlgoCancel {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            algo_id: required(integer(v, "algoId"), "algoId")?,
            client_algo_id: text(v, "clientAlgoId"),
            code: v.get("code").map(|code| match code {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            }),
            msg: text(v, "msg"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[test]
    fn a_limit_order_renders_the_documented_parameters() {
        let order = FuturesOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.1"),
            d("42088.0"),
            FuturesTimeInForce::Gtc,
        )
        .with_client_order_id("a1");
        let params = order.params().unwrap();
        assert_eq!(params["symbol"], "BTCUSDT");
        assert_eq!(params["side"], "BUY");
        assert_eq!(params["type"], "LIMIT");
        assert_eq!(params["timeInForce"], "GTC");
        assert_eq!(params["price"], "42088");
        assert_eq!(params["quantity"], "0.1");
        assert_eq!(params["newClientOrderId"], "a1");
        assert!(params.get("reduceOnly").is_none());
        assert!(params.get("priceMatch").is_none());
        assert_eq!(order.require_client_order_id().unwrap(), "a1");
    }

    #[test]
    fn post_only_market_reduce_only_and_price_match_render() {
        let maker = FuturesOrder::post_only("SOLUSDC", Side::Sell, d("1.5"), d("150.25"));
        assert_eq!(maker.params().unwrap()["timeInForce"], "GTX");

        let mut closing = FuturesOrder::market("SOLUSDC", Side::Sell, d("2")).reducing();
        closing.position_side = Some(PositionSide::Both);
        closing.response_type = Some(FuturesResponseType::Result);
        closing.stp_mode = Some(FuturesStp::ExpireMaker);
        let params = closing.params().unwrap();
        assert_eq!(params["type"], "MARKET");
        assert_eq!(params["reduceOnly"], "true");
        assert_eq!(params["positionSide"], "BOTH");
        assert_eq!(params["newOrderRespType"], "RESULT");
        assert_eq!(params["selfTradePreventionMode"], "EXPIRE_MAKER");
        assert!(params.get("price").is_none() && params.get("timeInForce").is_none());

        let matched = FuturesOrder::new(
            "SOLUSDC",
            Side::Buy,
            FuturesOrderKind::Limit {
                price: LimitPrice::Match(PriceMatch::Queue5),
                time_in_force: FuturesTimeInForce::Gtc,
            },
            d("1"),
        );
        let params = matched.params().unwrap();
        assert_eq!(params["priceMatch"], "QUEUE_5");
        assert!(params.get("price").is_none());
    }

    #[test]
    fn a_date_goes_with_good_till_date_only_and_a_missing_id_is_named() {
        let mut dated = FuturesOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("1"),
            d("100"),
            FuturesTimeInForce::Gtd,
        );
        assert_eq!(
            dated.params().unwrap_err(),
            RequestError::MissingGoodTillDate
        );
        dated.good_till_date = Some(1_800_000_000_000);
        assert_eq!(
            dated.params().unwrap()["goodTillDate"],
            1_800_000_000_000u64
        );
        let mut plain = FuturesOrder::market("BTCUSDT", Side::Buy, d("1"));
        plain.good_till_date = Some(1);
        assert_eq!(
            plain.params().unwrap_err(),
            RequestError::GoodTillDateNotAllowed
        );
        assert_eq!(
            plain.require_client_order_id().unwrap_err(),
            RequestError::MissingClientOrderId
        );
        plain.client_order_id = Some(String::new());
        assert_eq!(
            plain.require_client_order_id().unwrap_err(),
            RequestError::MissingClientOrderId
        );
    }

    fn documented() -> Value {
        json!({
            "orderId": 336829446u64,
            "symbol": "BTCUSDT",
            "status": "NEW",
            "clientOrderId": "FqEw6cn0vDhrkmfiwLYPeo",
            "price": "42088.00",
            "avgPrice": "0.00",
            "origQty": "0.100",
            "executedQty": "0.000",
            "cumQty": "0.000",
            "cumQuote": "0.00000",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "reduceOnly": false,
            "closePosition": false,
            "side": "BUY",
            "positionSide": "BOTH",
            "stopPrice": "0.00",
            "workingType": "CONTRACT_PRICE",
            "priceProtect": false,
            "origType": "LIMIT",
            "priceMatch": "NONE",
            "selfTradePreventionMode": "EXPIRE_MAKER",
            "goodTillDate": 0,
            "updateTime": 1705385954229u64
        })
    }

    #[test]
    fn the_documented_order_answer_parses() {
        let report = FuturesOrderReport::parse(&documented()).unwrap();
        assert_eq!(report.order_id, 336829446);
        assert_eq!(report.status, OrderStatus::New);
        assert_eq!(report.price, d("42088"));
        assert_eq!(report.remaining_qty(), d("0.1"));
        assert_eq!(report.avg_price, Some(d("0")));
        assert_eq!(report.cum_quote, Some(d("0")));
        assert_eq!(report.side, Some(Side::Buy));
        assert_eq!(report.position_side, Some(PositionSide::Both));
        assert!(!report.reduce_only && !report.close_position);
        assert_eq!(report.stp_mode.as_deref(), Some("EXPIRE_MAKER"));
        assert_eq!(report.update_time, Some(1705385954229));
        assert_eq!(
            FuturesOrderReport::parse_list(&json!([documented(), documented()]))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn an_answer_without_a_required_field_fails_and_names_the_order() {
        let mut broken = documented();
        broken.as_object_mut().unwrap().remove("executedQty");
        let error = FuturesOrderReport::parse(&broken).unwrap_err();
        assert_eq!(error.what, "executedQty");
        assert_eq!(error.order_id, Some(336829446));
        assert_eq!(
            error.client_order_id.as_deref(),
            Some("FqEw6cn0vDhrkmfiwLYPeo")
        );
        let mut lean = documented();
        for key in ["avgPrice", "cumQuote", "stopPrice", "positionSide"] {
            lean.as_object_mut().unwrap().remove(key);
        }
        let report = FuturesOrderReport::parse(&lean).unwrap();
        assert!(report.avg_price.is_none() && report.cum_quote.is_none());
        assert_eq!(
            FuturesOrderReport::parse_list(&json!({})).unwrap_err().what,
            "array"
        );
    }

    #[test]
    fn modify_and_reference_requests_render() {
        let modify = ModifyOrder {
            symbol: "BTCUSDT".into(),
            by: OrderRef::ClientId("a1".into()),
            side: Side::Buy,
            quantity: d("0.2"),
            price: d("41000.5"),
        };
        let params = modify.params();
        assert_eq!(params["origClientOrderId"], "a1");
        assert_eq!(params["quantity"], "0.2");
        assert_eq!(params["price"], "41000.5");
        assert_eq!(params["side"], "BUY");
        let params = order_ref_params("BTCUSDT", &OrderRef::Id(7));
        assert_eq!(params["orderId"], 7);
        assert_eq!(params["symbol"], "BTCUSDT");
    }

    #[test]
    fn a_close_position_stop_renders_without_a_quantity() {
        let backstop = AlgoOrder::new(
            "SOLUSDC",
            Side::Sell,
            AlgoKind::StopMarket {
                trigger_price: d("120.50"),
            },
            AlgoSize::ClosePosition,
        )
        .on_mark_price()
        .with_client_algo_id("stop1");
        let params = backstop.params().unwrap();
        assert_eq!(params["algoType"], "CONDITIONAL");
        assert_eq!(params["type"], "STOP_MARKET");
        assert_eq!(params["triggerPrice"], "120.5");
        assert_eq!(params["closePosition"], "true");
        assert_eq!(params["workingType"], "MARK_PRICE");
        assert_eq!(params["clientAlgoId"], "stop1");
        assert!(params.get("quantity").is_none() && params.get("price").is_none());
        assert_eq!(backstop.require_client_algo_id().unwrap(), "stop1");
    }

    #[test]
    fn conditional_orders_render_and_refuse_their_conflicts() {
        let mut stop_limit = AlgoOrder::new(
            "BTCUSDT",
            Side::Buy,
            AlgoKind::Stop {
                trigger_price: d("70000"),
                price: d("70010"),
            },
            AlgoSize::Quantity(d("0.01")),
        );
        stop_limit.reduce_only = Some(true);
        stop_limit.price_protect = Some(true);
        stop_limit.time_in_force = Some(FuturesTimeInForce::Gtc);
        let params = stop_limit.params().unwrap();
        assert_eq!(params["type"], "STOP");
        assert_eq!(params["price"], "70010");
        assert_eq!(params["quantity"], "0.01");
        assert_eq!(params["reduceOnly"], "true");
        assert_eq!(params["priceProtect"], "true");

        let trailing = AlgoOrder::new(
            "BTCUSDT",
            Side::Sell,
            AlgoKind::TrailingStopMarket {
                callback_rate: d("1.5"),
                activate_price: Some(d("72000")),
            },
            AlgoSize::Quantity(d("0.01")),
        );
        let params = trailing.params().unwrap();
        assert_eq!(params["callbackRate"], "1.5");
        assert_eq!(params["activatePrice"], "72000");
        assert!(params.get("triggerPrice").is_none());

        let limit_close = AlgoOrder::new(
            "BTCUSDT",
            Side::Sell,
            AlgoKind::Stop {
                trigger_price: d("1"),
                price: d("1"),
            },
            AlgoSize::ClosePosition,
        );
        assert_eq!(
            limit_close.params().unwrap_err(),
            RequestError::ClosePositionConflict
        );
        let mut reducing_close = AlgoOrder::new(
            "BTCUSDT",
            Side::Sell,
            AlgoKind::TakeProfitMarket {
                trigger_price: d("1"),
            },
            AlgoSize::ClosePosition,
        );
        reducing_close.reduce_only = Some(true);
        assert_eq!(
            reducing_close.params().unwrap_err(),
            RequestError::ClosePositionConflict
        );
        let mut rpi = stop_limit.clone();
        rpi.time_in_force = Some(FuturesTimeInForce::Rpi);
        assert_eq!(
            rpi.params().unwrap_err(),
            RequestError::TimeInForceNotAllowed
        );
        assert_eq!(
            stop_limit.require_client_algo_id().unwrap_err(),
            RequestError::MissingClientOrderId
        );
    }

    #[test]
    fn conditional_answers_and_references_parse() {
        let report = AlgoReport::parse(&json!({
            "algoId": 2146760, "clientAlgoId": "stop1", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "symbol": "SOLUSDC", "side": "SELL",
            "positionSide": "BOTH", "timeInForce": "GTC", "quantity": "0",
            "algoStatus": "NEW", "triggerPrice": "120.50", "price": "0",
            "workingType": "MARK_PRICE", "closePosition": true, "priceProtect": false,
            "reduceOnly": false, "createTime": 1750485492076u64, "updateTime": 1750485492076u64,
            "triggerTime": 0
        }))
        .unwrap();
        assert_eq!(report.algo_id, 2146760);
        assert_eq!(report.status, AlgoStatus::New);
        assert!(report.status.is_open() && report.close_position);
        assert_eq!(report.trigger_price, Some(d("120.5")));
        assert_eq!(report.side, Some(Side::Sell));
        assert_eq!(AlgoStatus::parse("TRIGGERED"), AlgoStatus::Triggered);
        assert!(!AlgoStatus::parse("FINISHED").is_open());
        assert_eq!(AlgoStatus::parse("ELSE"), AlgoStatus::Other("ELSE".into()));
        assert_eq!(
            AlgoReport::parse(&json!({"algoId": 1})).unwrap_err().what,
            "clientAlgoId"
        );
        assert_eq!(AlgoReport::parse_list(&json!([])).unwrap().len(), 0);

        let cancel = AlgoCancel::parse(&json!({
            "algoId": 2146760, "clientAlgoId": "stop1", "code": "200", "msg": "success"
        }))
        .unwrap();
        assert_eq!(cancel.code.as_deref(), Some("200"));
        assert_eq!(
            AlgoCancel::parse(&json!({"algoId": 3, "code": 200}))
                .unwrap()
                .code
                .as_deref(),
            Some("200")
        );
        let mut params = Map::new();
        AlgoRef::Id(9).insert(&mut params);
        AlgoRef::ClientId("c".into()).insert(&mut params);
        assert_eq!(params["algoId"], 9);
        assert_eq!(params["clientAlgoId"], "c");
    }
}
