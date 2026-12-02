use std::fmt;
use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::api::ApiError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "BUY" => Some(Self::Buy),
            "SELL" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    Gtc,
    Ioc,
    Fok,
}

impl TimeInForce {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "GTC",
            Self::Ioc => "IOC",
            Self::Fok => "FOK",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StpMode {
    None,
    ExpireTaker,
    ExpireMaker,
    ExpireBoth,
    Decrement,
    Transfer,
}

impl StpMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::ExpireTaker => "EXPIRE_TAKER",
            Self::ExpireMaker => "EXPIRE_MAKER",
            Self::ExpireBoth => "EXPIRE_BOTH",
            Self::Decrement => "DECREMENT",
            Self::Transfer => "TRANSFER",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResponseType {
    Ack,
    Result,
    Full,
}

impl ResponseType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ack => "ACK",
            Self::Result => "RESULT",
            Self::Full => "FULL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderKind {
    Limit {
        price: Decimal,
        time_in_force: TimeInForce,
    },
    Market,
    MarketQuote {
        quote_order_qty: Decimal,
    },
    LimitMaker {
        price: Decimal,
    },
    StopLoss {
        stop_price: Option<Decimal>,
    },
    StopLossLimit {
        price: Decimal,
        stop_price: Option<Decimal>,
        time_in_force: TimeInForce,
    },
    TakeProfit {
        stop_price: Option<Decimal>,
    },
    TakeProfitLimit {
        price: Decimal,
        stop_price: Option<Decimal>,
        time_in_force: TimeInForce,
    },
}

impl OrderKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Limit { .. } => "LIMIT",
            Self::Market | Self::MarketQuote { .. } => "MARKET",
            Self::LimitMaker { .. } => "LIMIT_MAKER",
            Self::StopLoss { .. } => "STOP_LOSS",
            Self::StopLossLimit { .. } => "STOP_LOSS_LIMIT",
            Self::TakeProfit { .. } => "TAKE_PROFIT",
            Self::TakeProfitLimit { .. } => "TAKE_PROFIT_LIMIT",
        }
    }

    pub fn is_market(&self) -> bool {
        matches!(self, Self::Market | Self::MarketQuote { .. })
    }

    pub fn is_stop(&self) -> bool {
        matches!(
            self,
            Self::StopLoss { .. }
                | Self::StopLossLimit { .. }
                | Self::TakeProfit { .. }
                | Self::TakeProfitLimit { .. }
        )
    }

    pub fn price(&self) -> Option<Decimal> {
        match self {
            Self::Limit { price, .. }
            | Self::LimitMaker { price }
            | Self::StopLossLimit { price, .. }
            | Self::TakeProfitLimit { price, .. } => Some(*price),
            _ => None,
        }
    }

    pub fn stop_price(&self) -> Option<Decimal> {
        match self {
            Self::StopLoss { stop_price }
            | Self::StopLossLimit { stop_price, .. }
            | Self::TakeProfit { stop_price }
            | Self::TakeProfitLimit { stop_price, .. } => *stop_price,
            _ => None,
        }
    }

    pub fn time_in_force(&self) -> Option<TimeInForce> {
        match self {
            Self::Limit { time_in_force, .. }
            | Self::StopLossLimit { time_in_force, .. }
            | Self::TakeProfitLimit { time_in_force, .. } => Some(*time_in_force),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewOrder {
    pub symbol: String,
    pub side: Side,
    pub kind: OrderKind,
    pub quantity: Option<Decimal>,
    pub client_order_id: Option<String>,
    pub response_type: Option<ResponseType>,
    pub stp_mode: Option<StpMode>,
    pub iceberg_qty: Option<Decimal>,
    #[serde(default)]
    pub trailing_delta: Option<u32>,
    #[serde(default)]
    pub strategy_id: Option<u64>,
    #[serde(default)]
    pub strategy_type: Option<u32>,
}

pub const STRATEGY_TYPE_MIN: u32 = 1_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
    MissingQuantity,
    QuantityNotAllowed,
    IcebergNeedsGtc,
    MissingClientOrderId,
    MissingTrigger,
    TrailingNotAllowed,
    StrategyTypeReserved,
    SorKind,
    ListKind(&'static str),
    ListMismatch(&'static str),
    Filter(FilterViolation),
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingQuantity => f.write_str("the order needs a quantity"),
            Self::QuantityNotAllowed => {
                f.write_str("a quote-quantity market order carries no base quantity")
            }
            Self::IcebergNeedsGtc => f.write_str("an iceberg order needs GTC"),
            Self::MissingClientOrderId => {
                f.write_str("the order needs a client order id")
            }
            Self::MissingTrigger => {
                f.write_str("a stop order needs a stop price or a trailing delta")
            }
            Self::TrailingNotAllowed => {
                f.write_str("a trailing delta belongs to a stop order only")
            }
            Self::StrategyTypeReserved => {
                write!(f, "a strategy type below {STRATEGY_TYPE_MIN} is reserved")
            }
            Self::SorKind => f.write_str(
                "smart order routing takes limit and base-quantity market orders only",
            ),
            Self::ListKind(leg) => {
                write!(
                    f,
                    "the {leg} order of the list has a kind the list does not take"
                )
            }
            Self::ListMismatch(what) => {
                write!(f, "the orders of the list differ in {what}")
            }
            Self::Filter(v) => write!(f, "filter: {v}"),
        }
    }
}

impl std::error::Error for RequestError {}

impl NewOrder {
    pub fn new(symbol: impl Into<String>, side: Side, kind: OrderKind) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            kind,
            quantity: None,
            client_order_id: None,
            response_type: None,
            stp_mode: None,
            iceberg_qty: None,
            trailing_delta: None,
            strategy_id: None,
            strategy_type: None,
        }
    }

    pub fn limit(
        symbol: impl Into<String>,
        side: Side,
        quantity: Decimal,
        price: Decimal,
        time_in_force: TimeInForce,
    ) -> Self {
        let mut order = Self::new(
            symbol,
            side,
            OrderKind::Limit {
                price,
                time_in_force,
            },
        );
        order.quantity = Some(quantity);
        order
    }

    pub fn limit_maker(
        symbol: impl Into<String>,
        side: Side,
        quantity: Decimal,
        price: Decimal,
    ) -> Self {
        let mut order = Self::new(symbol, side, OrderKind::LimitMaker { price });
        order.quantity = Some(quantity);
        order
    }

    pub fn market(symbol: impl Into<String>, side: Side, quantity: Decimal) -> Self {
        let mut order = Self::new(symbol, side, OrderKind::Market);
        order.quantity = Some(quantity);
        order
    }

    pub fn market_quote(
        symbol: impl Into<String>,
        side: Side,
        quote_order_qty: Decimal,
    ) -> Self {
        Self::new(symbol, side, OrderKind::MarketQuote { quote_order_qty })
    }

    pub fn with_client_order_id(mut self, id: impl Into<String>) -> Self {
        self.client_order_id = Some(id.into());
        self
    }

    pub fn require_client_order_id(&self) -> Result<&str, RequestError> {
        match self.client_order_id.as_deref() {
            Some(id) if !id.is_empty() => Ok(id),
            _ => Err(RequestError::MissingClientOrderId),
        }
    }

    pub fn validate(&self) -> Result<(), RequestError> {
        self.validate_leg(false)
    }

    pub(super) fn validate_leg(&self, in_list: bool) -> Result<(), RequestError> {
        match (&self.kind, self.quantity) {
            (OrderKind::MarketQuote { .. }, Some(_)) => {
                return Err(RequestError::QuantityNotAllowed);
            }
            (OrderKind::MarketQuote { .. }, None) => {}
            (_, None) => return Err(RequestError::MissingQuantity),
            (_, Some(_)) => {}
        }
        let maker_in_list = in_list && matches!(self.kind, OrderKind::LimitMaker { .. });
        if self.iceberg_qty.is_some()
            && self.kind.time_in_force() != Some(TimeInForce::Gtc)
            && !maker_in_list
        {
            return Err(RequestError::IcebergNeedsGtc);
        }
        if self.kind.is_stop() {
            if self.kind.stop_price().is_none() && self.trailing_delta.is_none() {
                return Err(RequestError::MissingTrigger);
            }
        } else if self.trailing_delta.is_some() {
            return Err(RequestError::TrailingNotAllowed);
        }
        if self
            .strategy_type
            .is_some_and(|kind| kind < STRATEGY_TYPE_MIN)
        {
            return Err(RequestError::StrategyTypeReserved);
        }
        Ok(())
    }

    pub fn params(&self) -> Result<Map<String, Value>, RequestError> {
        self.validate()?;
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol));
        params.insert("side".into(), json!(self.side.as_str()));
        params.insert("type".into(), json!(self.kind.as_str()));
        if let Some(tif) = self.kind.time_in_force() {
            params.insert("timeInForce".into(), json!(tif.as_str()));
        }
        if let Some(price) = self.kind.price() {
            params.insert("price".into(), json!(decimal_text(price)));
        }
        if let Some(stop) = self.kind.stop_price() {
            params.insert("stopPrice".into(), json!(decimal_text(stop)));
        }
        match (&self.kind, self.quantity) {
            (OrderKind::MarketQuote { quote_order_qty }, _) => {
                params.insert(
                    "quoteOrderQty".into(),
                    json!(decimal_text(*quote_order_qty)),
                );
            }
            (_, Some(quantity)) => {
                params.insert("quantity".into(), json!(decimal_text(quantity)));
            }
            (_, None) => {}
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
        if let Some(iceberg) = self.iceberg_qty {
            params.insert("icebergQty".into(), json!(decimal_text(iceberg)));
        }
        if let Some(delta) = self.trailing_delta {
            params.insert("trailingDelta".into(), json!(delta));
        }
        if let Some(id) = self.strategy_id {
            params.insert("strategyId".into(), json!(id));
        }
        if let Some(kind) = self.strategy_type {
            params.insert("strategyType".into(), json!(kind));
        }
        Ok(params)
    }

    pub fn sor_params(&self) -> Result<Map<String, Value>, RequestError> {
        if !matches!(self.kind, OrderKind::Limit { .. } | OrderKind::Market) {
            return Err(RequestError::SorKind);
        }
        self.params()
    }
}

pub fn decimal_text(value: Decimal) -> String {
    value.normalize().to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeStep {
    pub min: Decimal,
    pub max: Decimal,
    pub step: Decimal,
}

impl RangeStep {
    fn check(&self, value: Decimal) -> Result<(), String> {
        if value < self.min {
            return Err(format!(
                "{} below the minimum {}",
                decimal_text(value),
                decimal_text(self.min)
            ));
        }
        if self.max > Decimal::ZERO && value > self.max {
            return Err(format!(
                "{} above the maximum {}",
                decimal_text(value),
                decimal_text(self.max)
            ));
        }
        if self.step > Decimal::ZERO && !((value - self.min) % self.step).is_zero() {
            return Err(format!(
                "{} is not a multiple of the step {} from {}",
                decimal_text(value),
                decimal_text(self.step),
                decimal_text(self.min)
            ));
        }
        Ok(())
    }

    pub fn floor(&self, value: Decimal) -> Option<Decimal> {
        if value < self.min {
            return None;
        }
        let capped = if self.max > Decimal::ZERO {
            value.min(self.max)
        } else {
            value
        };
        if self.step > Decimal::ZERO {
            Some(capped - (capped - self.min) % self.step)
        } else {
            Some(capped)
        }
    }

    pub fn ceil(&self, value: Decimal) -> Option<Decimal> {
        let raised = value.max(self.min);
        let stepped = if self.step > Decimal::ZERO {
            let over = (raised - self.min) % self.step;
            if over.is_zero() {
                raised
            } else {
                raised - over + self.step
            }
        } else {
            raised
        };
        if self.max > Decimal::ZERO && stepped > self.max {
            return None;
        }
        Some(stepped)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotionalRule {
    pub min: Decimal,
    pub max: Option<Decimal>,
    pub apply_min_to_market: bool,
    pub apply_max_to_market: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PercentPriceBySide {
    pub bid_up: Decimal,
    pub bid_down: Decimal,
    pub ask_up: Decimal,
    pub ask_down: Decimal,
    pub avg_price_mins: u32,
}

impl PercentPriceBySide {
    fn check(
        &self,
        side: Side,
        price: Decimal,
        reference: Decimal,
    ) -> Result<(), String> {
        let (down, up) = match side {
            Side::Buy => (self.bid_down, self.bid_up),
            Side::Sell => (self.ask_down, self.ask_up),
        };
        let floor = reference * down;
        let ceiling = reference * up;
        if price < floor || price > ceiling {
            return Err(format!(
                "{} outside {} to {} around the reference {}",
                decimal_text(price),
                decimal_text(floor),
                decimal_text(ceiling),
                decimal_text(reference)
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrailingDeltaRule {
    pub min_above: u32,
    pub max_above: u32,
    pub min_below: u32,
    pub max_below: u32,
}

impl TrailingDeltaRule {
    fn check(&self, kind: &OrderKind, side: Side, delta: u32) -> Result<(), String> {
        let stop_loss = matches!(
            kind,
            OrderKind::StopLoss { .. } | OrderKind::StopLossLimit { .. }
        );
        let above = stop_loss == (side == Side::Buy);
        let (min, max) = if above {
            (self.min_above, self.max_above)
        } else {
            (self.min_below, self.max_below)
        };
        if delta < min || delta > max {
            return Err(format!("{delta} outside {min} to {max}"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SymbolFilters {
    pub price: Option<RangeStep>,
    pub lot: Option<RangeStep>,
    pub market_lot: Option<RangeStep>,
    pub notional: Option<NotionalRule>,
    pub percent_price: Option<PercentPriceBySide>,
    pub trailing_delta: Option<TrailingDeltaRule>,
    pub max_num_orders: Option<u32>,
    pub max_num_algo_orders: Option<u32>,
    pub max_num_iceberg_orders: Option<u32>,
    pub max_num_order_lists: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterViolation {
    PriceFilter(String),
    LotSize(String),
    MarketLotSize(String),
    Notional(String),
    PercentPrice(String),
    TrailingDelta(String),
}

impl fmt::Display for FilterViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PriceFilter(why) => write!(f, "PRICE_FILTER: {why}"),
            Self::LotSize(why) => write!(f, "LOT_SIZE: {why}"),
            Self::MarketLotSize(why) => write!(f, "MARKET_LOT_SIZE: {why}"),
            Self::Notional(why) => write!(f, "NOTIONAL: {why}"),
            Self::PercentPrice(why) => write!(f, "PERCENT_PRICE_BY_SIDE: {why}"),
            Self::TrailingDelta(why) => write!(f, "TRAILING_DELTA: {why}"),
        }
    }
}

impl SymbolFilters {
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
                Some("NOTIONAL") => {
                    filters.notional =
                        dec(filter.get("minNotional")).map(|min| NotionalRule {
                            min,
                            max: dec(filter.get("maxNotional")),
                            apply_min_to_market: flag(filter, "applyMinToMarket"),
                            apply_max_to_market: flag(filter, "applyMaxToMarket"),
                        });
                }
                Some("MIN_NOTIONAL") if filters.notional.is_none() => {
                    filters.notional =
                        dec(filter.get("minNotional")).map(|min| NotionalRule {
                            min,
                            max: None,
                            apply_min_to_market: flag(filter, "applyToMarket"),
                            apply_max_to_market: false,
                        });
                }
                Some("PERCENT_PRICE_BY_SIDE") => {
                    filters.percent_price = percent_price(
                        filter,
                        ("bidMultiplierUp", "bidMultiplierDown"),
                        ("askMultiplierUp", "askMultiplierDown"),
                    );
                }
                Some("PERCENT_PRICE") if filters.percent_price.is_none() => {
                    filters.percent_price = percent_price(
                        filter,
                        ("multiplierUp", "multiplierDown"),
                        ("multiplierUp", "multiplierDown"),
                    );
                }
                Some("TRAILING_DELTA") => {
                    filters.trailing_delta = trailing_delta(filter);
                }
                Some("MAX_NUM_ORDERS") => {
                    filters.max_num_orders = count(filter, "maxNumOrders");
                }
                Some("MAX_NUM_ALGO_ORDERS") => {
                    filters.max_num_algo_orders = count(filter, "maxNumAlgoOrders");
                }
                Some("MAX_NUM_ICEBERG_ORDERS") => {
                    filters.max_num_iceberg_orders = count(filter, "maxNumIcebergOrders");
                }
                Some("MAX_NUM_ORDER_LISTS") => {
                    filters.max_num_order_lists = count(filter, "maxNumOrderLists");
                }
                _ => {}
            }
        }
        filters
    }

    pub fn check(
        &self,
        order: &NewOrder,
        reference_price: Option<Decimal>,
    ) -> Result<(), FilterViolation> {
        if let (Some(rule), Some(price)) = (&self.price, order.kind.price()) {
            rule.check(price).map_err(FilterViolation::PriceFilter)?;
        }
        if let (Some(rule), Some(price), Some(reference)) =
            (&self.percent_price, order.kind.price(), reference_price)
        {
            rule.check(order.side, price, reference)
                .map_err(FilterViolation::PercentPrice)?;
        }
        if let (Some(rule), Some(delta)) = (&self.trailing_delta, order.trailing_delta)
            && order.kind.is_stop()
        {
            rule.check(&order.kind, order.side, delta)
                .map_err(FilterViolation::TrailingDelta)?;
        }
        if let Some(quantity) = order.quantity {
            if let Some(rule) = &self.lot {
                rule.check(quantity).map_err(FilterViolation::LotSize)?;
            }
            if order.kind.is_market()
                && let Some(rule) = &self.market_lot
            {
                rule.check(quantity)
                    .map_err(FilterViolation::MarketLotSize)?;
            }
        }
        if let Some(rule) = &self.notional {
            let notional = match (&order.kind, order.quantity) {
                (OrderKind::MarketQuote { quote_order_qty }, _) => Some(*quote_order_qty),
                (kind, Some(quantity)) if kind.is_market() => {
                    reference_price.map(|price| price * quantity)
                }
                (kind, Some(quantity)) => kind.price().map(|price| price * quantity),
                (_, None) => None,
            };
            let market = order.kind.is_market();
            if let Some(notional) = notional {
                if (!market || rule.apply_min_to_market) && notional < rule.min {
                    return Err(FilterViolation::Notional(format!(
                        "{} below the minimum {}",
                        decimal_text(notional),
                        decimal_text(rule.min)
                    )));
                }
                if let Some(max) = rule.max
                    && (!market || rule.apply_max_to_market)
                    && notional > max
                {
                    return Err(FilterViolation::Notional(format!(
                        "{} above the maximum {}",
                        decimal_text(notional),
                        decimal_text(max)
                    )));
                }
            }
        }
        Ok(())
    }
}

fn range_step(filter: &Value, min: &str, max: &str, step: &str) -> Option<RangeStep> {
    Some(RangeStep {
        min: dec(filter.get(min))?,
        max: dec(filter.get(max))?,
        step: dec(filter.get(step))?,
    })
}

pub(super) fn flag(filter: &Value, key: &str) -> bool {
    filter.get(key).and_then(|v| v.as_bool()).unwrap_or(false)
}

pub(super) fn count(value: &Value, key: &str) -> Option<u32> {
    value
        .get(key)
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok())
}

fn trailing_delta(filter: &Value) -> Option<TrailingDeltaRule> {
    Some(TrailingDeltaRule {
        min_above: count(filter, "minTrailingAboveDelta")?,
        max_above: count(filter, "maxTrailingAboveDelta")?,
        min_below: count(filter, "minTrailingBelowDelta")?,
        max_below: count(filter, "maxTrailingBelowDelta")?,
    })
}

fn percent_price(
    filter: &Value,
    bid: (&str, &str),
    ask: (&str, &str),
) -> Option<PercentPriceBySide> {
    Some(PercentPriceBySide {
        bid_up: dec(filter.get(bid.0))?,
        bid_down: dec(filter.get(bid.1))?,
        ask_up: dec(filter.get(ask.0))?,
        ask_down: dec(filter.get(ask.1))?,
        avg_price_mins: filter
            .get("avgPriceMins")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0),
    })
}

pub fn dec(value: Option<&Value>) -> Option<Decimal> {
    match value? {
        Value::String(s) => Decimal::from_str(s).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

pub(super) fn text(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(|v| v.as_str()).map(str::to_owned)
}

pub(super) fn integer(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(|v| v.as_u64())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HistoryQuery {
    pub from_id: Option<u64>,
    pub start_time: Option<u64>,
    pub end_time: Option<u64>,
    pub limit: Option<u32>,
}

impl HistoryQuery {
    pub fn insert(&self, params: &mut Map<String, Value>, id_key: &str) {
        if let Some(id) = self.from_id {
            params.insert(id_key.into(), json!(id));
        }
        if let Some(start) = self.start_time {
            params.insert("startTime".into(), json!(start));
        }
        if let Some(end) = self.end_time {
            params.insert("endTime".into(), json!(end));
        }
        if let Some(limit) = self.limit {
            params.insert("limit".into(), json!(limit));
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderRef {
    Id(u64),
    ClientId(String),
}

impl OrderRef {
    pub fn insert(
        &self,
        params: &mut Map<String, Value>,
        id_key: &str,
        client_key: &str,
    ) {
        match self {
            Self::Id(id) => {
                params.insert(id_key.into(), json!(id));
            }
            Self::ClientId(id) => {
                params.insert(client_key.into(), json!(id));
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelRestriction {
    OnlyNew,
    OnlyPartiallyFilled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelOrder {
    pub symbol: String,
    pub by: OrderRef,
    pub new_client_order_id: Option<String>,
    pub restriction: Option<CancelRestriction>,
}

impl CancelOrder {
    pub fn new(symbol: impl Into<String>, by: OrderRef) -> Self {
        Self {
            symbol: symbol.into(),
            by,
            new_client_order_id: None,
            restriction: None,
        }
    }

    pub fn params(&self) -> Map<String, Value> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol));
        self.by.insert(&mut params, "orderId", "origClientOrderId");
        if let Some(id) = &self.new_client_order_id {
            params.insert("newClientOrderId".into(), json!(id));
        }
        if let Some(restriction) = self.restriction {
            let value = match restriction {
                CancelRestriction::OnlyNew => "ONLY_NEW",
                CancelRestriction::OnlyPartiallyFilled => "ONLY_PARTIALLY_FILLED",
            };
            params.insert("cancelRestrictions".into(), json!(value));
        }
        params
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplaceMode {
    StopOnFailure,
    AllowFailure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitExceededMode {
    DoNothing,
    CancelOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelReplace {
    pub cancel: OrderRef,
    pub mode: ReplaceMode,
    pub new_order: NewOrder,
    pub cancel_new_client_order_id: Option<String>,
    pub rate_limit_mode: Option<RateLimitExceededMode>,
}

impl CancelReplace {
    pub fn params(&self) -> Result<Map<String, Value>, RequestError> {
        let mut params = self.new_order.params()?;
        params.insert(
            "cancelReplaceMode".into(),
            json!(match self.mode {
                ReplaceMode::StopOnFailure => "STOP_ON_FAILURE",
                ReplaceMode::AllowFailure => "ALLOW_FAILURE",
            }),
        );
        self.cancel
            .insert(&mut params, "cancelOrderId", "cancelOrigClientOrderId");
        if let Some(id) = &self.cancel_new_client_order_id {
            params.insert("cancelNewClientOrderId".into(), json!(id));
        }
        if let Some(mode) = self.rate_limit_mode {
            params.insert(
                "orderRateLimitExceededMode".into(),
                json!(match mode {
                    RateLimitExceededMode::DoNothing => "DO_NOTHING",
                    RateLimitExceededMode::CancelOnly => "CANCEL_ONLY",
                }),
            );
        }
        Ok(params)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmendKeepPriority {
    pub symbol: String,
    pub by: OrderRef,
    pub new_qty: Decimal,
    pub new_client_order_id: Option<String>,
}

impl AmendKeepPriority {
    pub fn params(&self) -> Map<String, Value> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(self.symbol));
        self.by.insert(&mut params, "orderId", "origClientOrderId");
        params.insert("newQty".into(), json!(decimal_text(self.new_qty)));
        if let Some(id) = &self.new_client_order_id {
            params.insert("newClientOrderId".into(), json!(id));
        }
        params
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderStatus {
    New,
    PendingNew,
    PartiallyFilled,
    Filled,
    Canceled,
    PendingCancel,
    Rejected,
    Expired,
    ExpiredInMatch,
    Other(String),
}

impl OrderStatus {
    pub fn parse(text: &str) -> Self {
        match text {
            "NEW" => Self::New,
            "PENDING_NEW" => Self::PendingNew,
            "PARTIALLY_FILLED" => Self::PartiallyFilled,
            "FILLED" => Self::Filled,
            "CANCELED" => Self::Canceled,
            "PENDING_CANCEL" => Self::PendingCancel,
            "REJECTED" => Self::Rejected,
            "EXPIRED" => Self::Expired,
            "EXPIRED_IN_MATCH" => Self::ExpiredInMatch,
            other => Self::Other(other.to_string()),
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Filled
                | Self::Canceled
                | Self::Rejected
                | Self::Expired
                | Self::ExpiredInMatch
        )
    }

    pub fn is_working(&self) -> bool {
        matches!(self, Self::New | Self::PartiallyFilled)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fill {
    pub price: Decimal,
    pub qty: Decimal,
    pub commission: Decimal,
    pub commission_asset: String,
    pub trade_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderReport {
    pub symbol: String,
    pub order_id: u64,
    pub order_list_id: i64,
    pub client_order_id: String,
    pub orig_client_order_id: Option<String>,
    pub transact_time: Option<u64>,
    pub time: Option<u64>,
    pub update_time: Option<u64>,
    pub working_time: Option<u64>,
    pub price: Decimal,
    pub orig_qty: Decimal,
    pub executed_qty: Decimal,
    pub cummulative_quote_qty: Decimal,
    pub status: OrderStatus,
    pub time_in_force: Option<String>,
    pub kind: String,
    pub side: Option<Side>,
    pub stop_price: Option<Decimal>,
    pub iceberg_qty: Option<Decimal>,
    pub stp_mode: Option<String>,
    pub fills: Vec<Fill>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub what: String,
    pub order_id: Option<u64>,
    pub client_order_id: Option<String>,
}

impl ParseError {
    pub fn new(what: impl Into<String>) -> Self {
        Self {
            what: what.into(),
            order_id: None,
            client_order_id: None,
        }
    }

    pub(super) fn naming(mut self, answer: &Value) -> Self {
        self.order_id = integer(answer, "orderId");
        self.client_order_id = text(answer, "clientOrderId");
        self
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unreadable venue payload: {}", self.what)?;
        if let Some(order_id) = self.order_id {
            write!(f, ", order {order_id}")?;
        }
        if let Some(client_order_id) = &self.client_order_id {
            write!(f, ", client id {client_order_id}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ParseError {}

pub(super) fn required<T>(value: Option<T>, what: &str) -> Result<T, ParseError> {
    value.ok_or_else(|| ParseError::new(what))
}

impl OrderReport {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Self::read(v, "origQty", "cummulativeQuoteQty").map_err(|e| e.naming(v))
    }

    pub fn parse_amended(v: &Value) -> Result<Self, ParseError> {
        Self::read(v, "qty", "cumulativeQuoteQty").map_err(|e| e.naming(v))
    }

    fn read(v: &Value, quantity_key: &str, quote_key: &str) -> Result<Self, ParseError> {
        let fills = v
            .get("fills")
            .and_then(|f| f.as_array())
            .map(|fills| {
                fills
                    .iter()
                    .filter_map(|fill| {
                        Some(Fill {
                            price: dec(fill.get("price"))?,
                            qty: dec(fill.get("qty"))?,
                            commission: dec(fill.get("commission"))?,
                            commission_asset: text(fill, "commissionAsset")?,
                            trade_id: integer(fill, "tradeId")?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            order_id: required(integer(v, "orderId"), "orderId")?,
            order_list_id: v.get("orderListId").and_then(|o| o.as_i64()).unwrap_or(-1),
            client_order_id: required(text(v, "clientOrderId"), "clientOrderId")?,
            orig_client_order_id: text(v, "origClientOrderId"),
            transact_time: integer(v, "transactTime"),
            time: integer(v, "time"),
            update_time: integer(v, "updateTime"),
            working_time: integer(v, "workingTime"),
            price: required(dec(v.get("price")), "price")?,
            orig_qty: required(dec(v.get(quantity_key)), quantity_key)?,
            executed_qty: required(dec(v.get("executedQty")), "executedQty")?,
            cummulative_quote_qty: required(dec(v.get(quote_key)), quote_key)?,
            status: OrderStatus::parse(&required(text(v, "status"), "status")?),
            time_in_force: text(v, "timeInForce"),
            kind: text(v, "type").unwrap_or_default(),
            side: text(v, "side").as_deref().and_then(Side::parse),
            stop_price: dec(v.get("stopPrice")),
            iceberg_qty: dec(v.get("icebergQty")),
            stp_mode: text(v, "selfTradePreventionMode"),
            fills,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        let list = required(v.as_array(), "array")?;
        list.iter()
            .filter(|item| item.get("orderId").is_some())
            .map(Self::parse)
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderAck {
    pub symbol: String,
    pub order_id: u64,
    pub order_list_id: i64,
    pub client_order_id: String,
    pub transact_time: Option<u64>,
}

impl OrderAck {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Self::read(v).map_err(|e| e.naming(v))
    }

    fn read(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            order_id: required(integer(v, "orderId"), "orderId")?,
            order_list_id: v.get("orderListId").and_then(|o| o.as_i64()).unwrap_or(-1),
            client_order_id: required(text(v, "clientOrderId"), "clientOrderId")?,
            transact_time: integer(v, "transactTime"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderAnswer {
    Ack(OrderAck),
    Report(OrderReport),
}

impl OrderAnswer {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        if v.get("status").is_some() {
            OrderReport::parse(v).map(Self::Report)
        } else {
            OrderAck::parse(v).map(Self::Ack)
        }
    }

    pub fn order_id(&self) -> u64 {
        match self {
            Self::Ack(ack) => ack.order_id,
            Self::Report(report) => report.order_id,
        }
    }

    pub fn client_order_id(&self) -> &str {
        match self {
            Self::Ack(ack) => &ack.client_order_id,
            Self::Report(report) => &report.client_order_id,
        }
    }

    pub fn report(&self) -> Option<&OrderReport> {
        match self {
            Self::Ack(_) => None,
            Self::Report(report) => Some(report),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Balance {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSnapshot {
    pub balances: Vec<Balance>,
    pub maker_commission: Option<Decimal>,
    pub taker_commission: Option<Decimal>,
    pub can_trade: bool,
    pub permissions: Vec<String>,
    pub uid: Option<u64>,
    pub update_time: Option<u64>,
}

impl AccountSnapshot {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let balances =
            required(v.get("balances").and_then(|b| b.as_array()), "balances")?
                .iter()
                .filter_map(|b| {
                    Some(Balance {
                        asset: text(b, "asset")?,
                        free: dec(b.get("free"))?,
                        locked: dec(b.get("locked"))?,
                    })
                })
                .collect();
        let rates = v.get("commissionRates");
        Ok(Self {
            balances,
            maker_commission: rates.and_then(|r| dec(r.get("maker"))),
            taker_commission: rates.and_then(|r| dec(r.get("taker"))),
            can_trade: flag(v, "canTrade"),
            permissions: v
                .get("permissions")
                .and_then(|p| p.as_array())
                .map(|p| {
                    p.iter()
                        .filter_map(|x| x.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
            uid: integer(v, "uid"),
            update_time: integer(v, "updateTime"),
        })
    }

    pub fn balance(&self, asset: &str) -> Option<&Balance> {
        self.balances.iter().find(|b| b.asset == asset)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeFill {
    pub id: u64,
    pub order_id: u64,
    pub price: Decimal,
    pub qty: Decimal,
    pub quote_qty: Decimal,
    pub commission: Decimal,
    pub commission_asset: String,
    pub time: u64,
    pub is_buyer: bool,
    pub is_maker: bool,
}

impl TradeFill {
    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        required(v.as_array(), "array")?
            .iter()
            .map(|t| {
                Ok(Self {
                    id: required(integer(t, "id"), "id")?,
                    order_id: required(integer(t, "orderId"), "orderId")?,
                    price: required(dec(t.get("price")), "price")?,
                    qty: required(dec(t.get("qty")), "qty")?,
                    quote_qty: dec(t.get("quoteQty")).unwrap_or(Decimal::ZERO),
                    commission: dec(t.get("commission")).unwrap_or(Decimal::ZERO),
                    commission_asset: text(t, "commissionAsset").unwrap_or_default(),
                    time: required(integer(t, "time"), "time")?,
                    is_buyer: flag(t, "isBuyer"),
                    is_maker: flag(t, "isMaker"),
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum HalfOutcome<T> {
    Success(T),
    Failure(ApiError),
    NotAttempted,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CancelReplaceOutcome {
    pub cancel: HalfOutcome<OrderReport>,
    pub new_order: HalfOutcome<OrderAnswer>,
}

impl CancelReplaceOutcome {
    pub fn parse(status: u16, body: &Value) -> Result<Self, ParseError> {
        let cancel = half(
            status,
            body,
            "cancelResult",
            "cancelResponse",
            OrderReport::parse,
        )?;
        let new_order = half(
            status,
            body,
            "newOrderResult",
            "newOrderResponse",
            OrderAnswer::parse,
        )?;
        Ok(Self { cancel, new_order })
    }

    pub fn both_succeeded(&self) -> bool {
        matches!(self.cancel, HalfOutcome::Success(_))
            && matches!(self.new_order, HalfOutcome::Success(_))
    }
}

fn half<T>(
    status: u16,
    body: &Value,
    result_key: &str,
    response_key: &str,
    parse: fn(&Value) -> Result<T, ParseError>,
) -> Result<HalfOutcome<T>, ParseError> {
    let verdict = required(text(body, result_key), result_key)?;
    let response = body.get(response_key).unwrap_or(&Value::Null);
    match verdict.as_str() {
        "SUCCESS" => parse(response).map(HalfOutcome::Success),
        "FAILURE" => Ok(HalfOutcome::Failure(ApiError {
            status,
            code: response.get("code").and_then(|c| c.as_i64()),
            msg: text(response, "msg").unwrap_or_default(),
            retry_after_ms: None,
            data: None,
        })),
        "NOT_ATTEMPTED" => Ok(HalfOutcome::NotAttempted),
        other => Err(ParseError::new(format!("{result_key} {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[test]
    fn a_limit_order_renders_the_documented_parameters() {
        let order = NewOrder::limit(
            "BTCUSDT",
            Side::Sell,
            d("0.01000000"),
            d("52000.00"),
            TimeInForce::Gtc,
        )
        .with_client_order_id("c-1");
        let params = order.params().unwrap();
        assert_eq!(params["symbol"], "BTCUSDT");
        assert_eq!(params["side"], "SELL");
        assert_eq!(params["type"], "LIMIT");
        assert_eq!(params["timeInForce"], "GTC");
        assert_eq!(params["price"], "52000");
        assert_eq!(params["quantity"], "0.01");
        assert_eq!(params["newClientOrderId"], "c-1");
        assert!(params.get("quoteOrderQty").is_none());
        assert!(params.get("stopPrice").is_none());
    }

    #[test]
    fn market_orders_carry_quantity_or_quote_quantity_never_both() {
        let by_quantity = NewOrder::market("BTCUSDT", Side::Buy, d("1"))
            .params()
            .unwrap();
        assert_eq!(by_quantity["type"], "MARKET");
        assert_eq!(by_quantity["quantity"], "1");
        assert!(by_quantity.get("timeInForce").is_none());

        let by_quote = NewOrder::market_quote("BTCUSDT", Side::Buy, d("100.5"))
            .params()
            .unwrap();
        assert_eq!(by_quote["quoteOrderQty"], "100.5");
        assert!(by_quote.get("quantity").is_none());

        let mut both = NewOrder::market_quote("BTCUSDT", Side::Buy, d("100"));
        both.quantity = Some(d("1"));
        assert_eq!(both.params().unwrap_err(), RequestError::QuantityNotAllowed);

        let none = NewOrder::new("BTCUSDT", Side::Buy, OrderKind::Market);
        assert_eq!(none.params().unwrap_err(), RequestError::MissingQuantity);
    }

    #[test]
    fn stop_orders_render_their_stop_price_and_icebergs_need_gtc() {
        let mut stop = NewOrder::new(
            "BTCUSDT",
            Side::Sell,
            OrderKind::StopLossLimit {
                price: d("90"),
                stop_price: Some(d("95")),
                time_in_force: TimeInForce::Ioc,
            },
        );
        stop.quantity = Some(d("2"));
        let params = stop.params().unwrap();
        assert_eq!(params["type"], "STOP_LOSS_LIMIT");
        assert_eq!(params["stopPrice"], "95");
        assert_eq!(params["timeInForce"], "IOC");
        assert!(params.get("trailingDelta").is_none());
        stop.iceberg_qty = Some(d("1"));
        assert_eq!(stop.params().unwrap_err(), RequestError::IcebergNeedsGtc);

        let mut maker = NewOrder::limit_maker("BTCUSDT", Side::Buy, d("1"), d("100"));
        maker.iceberg_qty = Some(d("0.5"));
        assert_eq!(maker.params().unwrap_err(), RequestError::IcebergNeedsGtc);
    }

    fn filters() -> SymbolFilters {
        SymbolFilters::from_exchange_info(&json!({
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01000000", "maxPrice": "1000000.00000000", "tickSize": "0.01000000"},
                {"filterType": "LOT_SIZE", "minQty": "0.00001000", "maxQty": "9000.00000000", "stepSize": "0.00001000"},
                {"filterType": "MARKET_LOT_SIZE", "minQty": "0.00000000", "maxQty": "100.00000000", "stepSize": "0.00000000"},
                {"filterType": "NOTIONAL", "minNotional": "5.00000000", "applyMinToMarket": true, "maxNotional": "9000000.00000000", "applyMaxToMarket": false, "avgPriceMins": 5},
                {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "5", "bidMultiplierDown": "0.2", "askMultiplierUp": "5", "askMultiplierDown": "0.2", "avgPriceMins": 5}
            ]
        }))
    }

    #[test]
    fn filters_parse_from_exchange_info() {
        let f = filters();
        assert_eq!(f.price.as_ref().unwrap().step, d("0.01"));
        assert_eq!(f.lot.as_ref().unwrap().min, d("0.00001"));
        assert_eq!(f.market_lot.as_ref().unwrap().max, d("100"));
        let notional = f.notional.as_ref().unwrap();
        assert_eq!(notional.min, d("5"));
        assert!(notional.apply_min_to_market);
        assert!(!notional.apply_max_to_market);
        let band = f.percent_price.as_ref().unwrap();
        assert_eq!(band.bid_down, d("0.2"));
        assert_eq!(band.ask_up, d("5"));
        assert_eq!(band.avg_price_mins, 5);

        let legacy = SymbolFilters::from_exchange_info(&json!({
            "filters": [{"filterType": "PERCENT_PRICE", "multiplierUp": "1.3", "multiplierDown": "0.7", "avgPriceMins": 5}]
        }));
        let band = legacy.percent_price.unwrap();
        assert_eq!((band.bid_up, band.ask_down), (d("1.3"), d("0.7")));
    }

    #[test]
    fn filters_keep_a_limit_price_inside_the_percent_band() {
        let f = filters();
        let bid = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.001"),
            d("30000"),
            TimeInForce::Gtc,
        );
        f.check(&bid, Some(d("60000"))).unwrap();
        f.check(&bid, None).unwrap();
        let far = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.001"),
            d("10000"),
            TimeInForce::Gtc,
        );
        assert!(matches!(
            f.check(&far, Some(d("60000"))),
            Err(FilterViolation::PercentPrice(_))
        ));
        let ask = NewOrder::limit(
            "BTCUSDT",
            Side::Sell,
            d("0.001"),
            d("300001"),
            TimeInForce::Gtc,
        );
        assert!(matches!(
            f.check(&ask, Some(d("60000"))),
            Err(FilterViolation::PercentPrice(_))
        ));
    }

    #[test]
    fn filters_reject_bad_ticks_steps_and_notional() {
        let f = filters();
        let ok = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.001"),
            d("50000.01"),
            TimeInForce::Gtc,
        );
        f.check(&ok, None).unwrap();

        let tick = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.001"),
            d("50000.005"),
            TimeInForce::Gtc,
        );
        assert!(matches!(
            f.check(&tick, None),
            Err(FilterViolation::PriceFilter(_))
        ));

        let step = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.000015"),
            d("50000"),
            TimeInForce::Gtc,
        );
        assert!(matches!(
            f.check(&step, None),
            Err(FilterViolation::LotSize(_))
        ));

        let small = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.00001"),
            d("100"),
            TimeInForce::Gtc,
        );
        assert!(matches!(
            f.check(&small, None),
            Err(FilterViolation::Notional(_))
        ));

        let big_market = NewOrder::market("BTCUSDT", Side::Buy, d("150"));
        assert!(matches!(
            f.check(&big_market, None),
            Err(FilterViolation::MarketLotSize(_))
        ));

        let market_without_price = NewOrder::market("BTCUSDT", Side::Buy, d("0.00001"));
        f.check(&market_without_price, None).unwrap();
        assert!(matches!(
            f.check(&market_without_price, Some(d("100"))),
            Err(FilterViolation::Notional(_))
        ));

        let quote = NewOrder::market_quote("BTCUSDT", Side::Buy, d("4.99"));
        assert!(matches!(
            f.check(&quote, None),
            Err(FilterViolation::Notional(_))
        ));
    }

    #[test]
    fn cancel_replace_and_amend_render_their_parameters() {
        let cancel = CancelOrder {
            symbol: "BTCUSDT".into(),
            by: OrderRef::ClientId("c-1".into()),
            new_client_order_id: Some("x-1".into()),
            restriction: Some(CancelRestriction::OnlyNew),
        }
        .params();
        assert_eq!(cancel["origClientOrderId"], "c-1");
        assert_eq!(cancel["cancelRestrictions"], "ONLY_NEW");
        assert!(cancel.get("orderId").is_none());

        let replace = CancelReplace {
            cancel: OrderRef::Id(12),
            mode: ReplaceMode::StopOnFailure,
            new_order: NewOrder::limit(
                "BTCUSDT",
                Side::Buy,
                d("1"),
                d("100"),
                TimeInForce::Gtc,
            ),
            cancel_new_client_order_id: None,
            rate_limit_mode: Some(RateLimitExceededMode::CancelOnly),
        }
        .params()
        .unwrap();
        assert_eq!(replace["cancelReplaceMode"], "STOP_ON_FAILURE");
        assert_eq!(replace["cancelOrderId"], 12);
        assert_eq!(replace["orderRateLimitExceededMode"], "CANCEL_ONLY");
        assert_eq!(replace["type"], "LIMIT");

        let amend = AmendKeepPriority {
            symbol: "BTCUSDT".into(),
            by: OrderRef::Id(12),
            new_qty: d("0.50"),
            new_client_order_id: None,
        }
        .params();
        assert_eq!(amend["newQty"], "0.5");
        assert_eq!(amend["orderId"], 12);
    }

    fn full_report() -> Value {
        json!({
            "symbol": "BTCUSDT",
            "orderId": 12569099453u64,
            "orderListId": -1,
            "clientOrderId": "4d96324ff9d44481926157ec08158a40",
            "transactTime": 1660801715639u64,
            "price": "23416.10000000",
            "origQty": "0.00847000",
            "executedQty": "0.00847000",
            "origQuoteOrderQty": "0.000000",
            "cummulativeQuoteQty": "198.33521500",
            "status": "FILLED",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "side": "SELL",
            "workingTime": 1660801715639u64,
            "fills": [
                {"price": "23416.10000000", "qty": "0.00635000", "commission": "0.000000", "commissionAsset": "BNB", "tradeId": 1650422481},
                {"price": "23416.50000000", "qty": "0.00212000", "commission": "0.000000", "commissionAsset": "BNB", "tradeId": 1650422482}
            ],
            "selfTradePreventionMode": "NONE"
        })
    }

    #[test]
    fn a_full_order_report_parses_with_its_fills() {
        let report = OrderReport::parse(&full_report()).unwrap();
        assert_eq!(report.order_id, 12_569_099_453);
        assert_eq!(report.status, OrderStatus::Filled);
        assert!(report.status.is_terminal());
        assert_eq!(report.side, Some(Side::Sell));
        assert_eq!(report.executed_qty, d("0.00847"));
        assert_eq!(report.fills.len(), 2);
        assert_eq!(report.fills[1].trade_id, 1_650_422_482);
        assert_eq!(report.fills[0].price + report.fills[1].price, d("46832.6"));
        assert!(OrderReport::parse(&json!({"orderId": 1})).is_err());
    }

    fn ack() -> Value {
        json!({
            "symbol": "BTCUSDT",
            "orderId": 12569099453u64,
            "orderListId": -1,
            "clientOrderId": "4d96324ff9d44481926157ec08158a40",
            "transactTime": 1660801715639u64
        })
    }

    fn amended_order() -> Value {
        json!({
            "symbol": "BTCUSDT",
            "orderId": 12,
            "orderListId": -1,
            "origClientOrderId": "my_test_order1",
            "clientOrderId": "4zR9HFcEq8gM1tWUqPEUHc",
            "price": "5.00000000",
            "qty": "5.00000000",
            "executedQty": "0.00000000",
            "preventedQty": "0.00000000",
            "quoteOrderQty": "0.00000000",
            "cumulativeQuoteQty": "0.00000000",
            "status": "NEW",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "side": "BUY",
            "workingTime": 1741923284364u64,
            "selfTradePreventionMode": "NONE"
        })
    }

    #[test]
    fn an_ack_answer_parses_apart_from_a_report() {
        let answer = OrderAnswer::parse(&ack()).unwrap();
        let OrderAnswer::Ack(ref acked) = answer else {
            panic!("an answer without a status is an ACK");
        };
        assert_eq!(acked.symbol, "BTCUSDT");
        assert_eq!(acked.order_list_id, -1);
        assert_eq!(acked.transact_time, Some(1_660_801_715_639));
        assert_eq!(answer.order_id(), 12_569_099_453);
        assert_eq!(answer.client_order_id(), "4d96324ff9d44481926157ec08158a40");
        assert!(answer.report().is_none());

        let answer = OrderAnswer::parse(&full_report()).unwrap();
        assert_eq!(answer.order_id(), 12_569_099_453);
        assert_eq!(answer.client_order_id(), "4d96324ff9d44481926157ec08158a40");
        assert_eq!(answer.report().unwrap().status, OrderStatus::Filled);

        let nameless =
            OrderAnswer::parse(&json!({"symbol": "BTCUSDT", "orderId": 7})).unwrap_err();
        assert_eq!(nameless.what, "clientOrderId");
        assert_eq!(nameless.order_id, Some(7));
        assert_eq!(nameless.client_order_id, None);
    }

    #[test]
    fn a_report_without_a_required_decimal_fails_and_names_the_order() {
        for key in ["price", "origQty", "executedQty", "cummulativeQuoteQty"] {
            let mut absent = full_report();
            absent.as_object_mut().unwrap().remove(key);
            let error = OrderReport::parse(&absent).unwrap_err();
            assert_eq!(error.what, key);
            assert_eq!(error.order_id, Some(12_569_099_453));
            assert_eq!(
                error.client_order_id.as_deref(),
                Some("4d96324ff9d44481926157ec08158a40")
            );

            let mut unreadable = full_report();
            unreadable[key] = json!("n/a");
            assert_eq!(OrderReport::parse(&unreadable).unwrap_err().what, key);
            assert_eq!(OrderAnswer::parse(&unreadable).unwrap_err().what, key);
        }

        let mut absent = full_report();
        absent.as_object_mut().unwrap().remove("origQty");
        assert_eq!(
            OrderReport::parse(&absent).unwrap_err().to_string(),
            "unreadable venue payload: origQty, order 12569099453, client id 4d96324ff9d44481926157ec08158a40"
        );
        assert_eq!(
            ParseError::new("array").to_string(),
            "unreadable venue payload: array"
        );

        let listed =
            OrderReport::parse_list(&json!([full_report(), absent])).unwrap_err();
        assert_eq!(listed.what, "origQty");
        assert_eq!(listed.order_id, Some(12_569_099_453));
    }

    #[test]
    fn an_amended_order_parses_with_its_own_keys() {
        let report = OrderReport::parse_amended(&amended_order()).unwrap();
        assert_eq!(report.order_id, 12);
        assert_eq!(report.client_order_id, "4zR9HFcEq8gM1tWUqPEUHc");
        assert_eq!(
            report.orig_client_order_id.as_deref(),
            Some("my_test_order1")
        );
        assert_eq!(report.price, d("5"));
        assert_eq!(report.orig_qty, d("5"));
        assert_eq!(report.executed_qty, Decimal::ZERO);
        assert_eq!(report.cummulative_quote_qty, Decimal::ZERO);
        assert_eq!(report.status, OrderStatus::New);

        let error = OrderReport::parse(&amended_order()).unwrap_err();
        assert_eq!(error.what, "origQty");
        assert_eq!(error.order_id, Some(12));
        assert_eq!(
            OrderReport::parse_amended(&full_report()).unwrap_err().what,
            "qty"
        );
    }

    #[test]
    fn an_order_without_a_client_id_is_named_before_it_is_sent() {
        let order =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100"), TimeInForce::Gtc);
        assert_eq!(
            order.require_client_order_id(),
            Err(RequestError::MissingClientOrderId)
        );
        assert!(order.params().unwrap().get("newClientOrderId").is_none());
        assert_eq!(
            order
                .clone()
                .with_client_order_id("")
                .require_client_order_id(),
            Err(RequestError::MissingClientOrderId)
        );
        assert_eq!(
            order.with_client_order_id("c-1").require_client_order_id(),
            Ok("c-1")
        );
        assert_eq!(
            RequestError::MissingClientOrderId.to_string(),
            "the order needs a client order id"
        );
    }

    #[test]
    fn order_statuses_split_into_working_and_terminal() {
        for s in [
            "FILLED",
            "CANCELED",
            "REJECTED",
            "EXPIRED",
            "EXPIRED_IN_MATCH",
        ] {
            assert!(OrderStatus::parse(s).is_terminal(), "{s}");
            assert!(!OrderStatus::parse(s).is_working(), "{s}");
        }
        for s in ["NEW", "PARTIALLY_FILLED"] {
            assert!(OrderStatus::parse(s).is_working(), "{s}");
        }
        assert_eq!(
            OrderStatus::parse("PENDING_CANCEL"),
            OrderStatus::PendingCancel
        );
        assert_eq!(
            OrderStatus::parse("WEIRD"),
            OrderStatus::Other("WEIRD".into())
        );
    }

    #[test]
    fn an_account_snapshot_and_trade_list_parse() {
        let account = AccountSnapshot::parse(&json!({
            "makerCommission": 15,
            "takerCommission": 15,
            "commissionRates": {"maker": "0.00150000", "taker": "0.00150000", "buyer": "0.00000000", "seller": "0.00000000"},
            "canTrade": true,
            "balances": [{"asset": "BTC", "free": "4723846.89208129", "locked": "0.00000000"}, {"asset": "LTC", "free": "4763368.68006011", "locked": "1.00000000"}],
            "permissions": ["SPOT"],
            "uid": 354937868,
            "updateTime": 123456789
        }))
        .unwrap();
        assert_eq!(account.balance("LTC").unwrap().locked, d("1"));
        assert_eq!(account.maker_commission, Some(d("0.0015")));
        assert!(account.can_trade);
        assert_eq!(account.uid, Some(354_937_868));

        let trades = TradeFill::parse_list(&json!([
            {"symbol": "BNBBTC", "id": 28457, "orderId": 100234, "orderListId": -1, "price": "4.00000100", "qty": "12.00000000", "quoteQty": "48.000012", "commission": "10.10000000", "commissionAsset": "BNB", "time": 1499865549590u64, "isBuyer": true, "isMaker": false, "isBestMatch": true}
        ]))
        .unwrap();
        assert_eq!(trades[0].id, 28457);
        assert_eq!(trades[0].quote_qty, d("48.000012"));
        assert!(trades[0].is_buyer && !trades[0].is_maker);
    }

    #[test]
    fn cancel_replace_outcomes_parse_both_halves() {
        let mut canceled = full_report();
        canceled["orderId"] = json!(1);
        canceled["clientOrderId"] = json!("a");
        canceled["status"] = json!("CANCELED");
        let mut placed = full_report();
        placed["orderId"] = json!(2);
        placed["clientOrderId"] = json!("b");
        placed["status"] = json!("NEW");
        let ok = CancelReplaceOutcome::parse(
            200,
            &json!({
                "cancelResult": "SUCCESS",
                "newOrderResult": "SUCCESS",
                "cancelResponse": canceled.clone(),
                "newOrderResponse": placed
            }),
        )
        .unwrap();
        assert!(ok.both_succeeded());
        assert!(
            matches!(ok.cancel, HalfOutcome::Success(ref r) if r.status == OrderStatus::Canceled)
        );
        assert!(
            matches!(ok.new_order, HalfOutcome::Success(OrderAnswer::Report(ref r)) if r.order_id == 2)
        );

        let acked = CancelReplaceOutcome::parse(
            200,
            &json!({
                "cancelResult": "SUCCESS",
                "newOrderResult": "SUCCESS",
                "cancelResponse": canceled.clone(),
                "newOrderResponse": ack()
            }),
        )
        .unwrap();
        assert!(acked.both_succeeded());
        assert!(
            matches!(acked.new_order, HalfOutcome::Success(OrderAnswer::Ack(ref a)) if a.order_id == 12_569_099_453)
        );

        let mut short = canceled;
        short.as_object_mut().unwrap().remove("executedQty");
        let error = CancelReplaceOutcome::parse(
            200,
            &json!({
                "cancelResult": "SUCCESS",
                "newOrderResult": "SUCCESS",
                "cancelResponse": short,
                "newOrderResponse": ack()
            }),
        )
        .unwrap_err();
        assert_eq!(error.what, "executedQty");
        assert_eq!(error.order_id, Some(1));
        assert_eq!(error.client_order_id.as_deref(), Some("a"));

        let partial = CancelReplaceOutcome::parse(
            409,
            &json!({
                "cancelResult": "FAILURE",
                "newOrderResult": "NOT_ATTEMPTED",
                "cancelResponse": {"code": -2011, "msg": "Unknown order sent."},
                "newOrderResponse": null
            }),
        )
        .unwrap();
        assert!(!partial.both_succeeded());
        assert!(
            matches!(partial.cancel, HalfOutcome::Failure(ref e) if e.code == Some(-2011))
        );
        assert_eq!(partial.new_order, HalfOutcome::NotAttempted);

        assert!(
            CancelReplaceOutcome::parse(200, &json!({"cancelResult": "SUCCESS"}))
                .is_err()
        );
    }

    #[test]
    fn a_trailing_stop_renders_its_delta_and_needs_a_trigger() {
        let mut trailing = NewOrder::new(
            "BTCUSDT",
            Side::Sell,
            OrderKind::StopLoss { stop_price: None },
        );
        trailing.quantity = Some(d("1"));
        assert_eq!(trailing.params().unwrap_err(), RequestError::MissingTrigger);
        trailing.trailing_delta = Some(75);
        let params = trailing.params().unwrap();
        assert_eq!(params["type"], "STOP_LOSS");
        assert_eq!(params["trailingDelta"], 75);
        assert!(params.get("stopPrice").is_none());

        let mut both = NewOrder::new(
            "BTCUSDT",
            Side::Sell,
            OrderKind::TakeProfitLimit {
                price: d("110"),
                stop_price: Some(d("105")),
                time_in_force: TimeInForce::Gtc,
            },
        );
        both.quantity = Some(d("1"));
        both.trailing_delta = Some(20);
        let params = both.params().unwrap();
        assert_eq!(params["stopPrice"], "105");
        assert_eq!(params["trailingDelta"], 20);

        let mut limit =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100"), TimeInForce::Gtc);
        limit.trailing_delta = Some(20);
        assert_eq!(
            limit.params().unwrap_err(),
            RequestError::TrailingNotAllowed
        );
    }

    #[test]
    fn strategy_labels_render_and_a_reserved_type_is_refused() {
        let mut order =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100"), TimeInForce::Gtc);
        order.strategy_id = Some(7);
        order.strategy_type = Some(STRATEGY_TYPE_MIN);
        let params = order.params().unwrap();
        assert_eq!(params["strategyId"], 7);
        assert_eq!(params["strategyType"], 1_000_000);
        order.strategy_type = Some(STRATEGY_TYPE_MIN - 1);
        assert_eq!(
            order.params().unwrap_err(),
            RequestError::StrategyTypeReserved
        );
    }

    #[test]
    fn sor_takes_limit_and_base_quantity_market_orders_only() {
        let limit =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100"), TimeInForce::Gtc);
        assert_eq!(limit.sor_params().unwrap()["type"], "LIMIT");
        let market = NewOrder::market("BTCUSDT", Side::Buy, d("1"));
        assert_eq!(market.sor_params().unwrap()["type"], "MARKET");
        let quote = NewOrder::market_quote("BTCUSDT", Side::Buy, d("100"));
        assert_eq!(quote.sor_params().unwrap_err(), RequestError::SorKind);
        let maker = NewOrder::limit_maker("BTCUSDT", Side::Buy, d("1"), d("100"));
        assert_eq!(maker.sor_params().unwrap_err(), RequestError::SorKind);
    }

    #[test]
    fn count_filters_and_the_trailing_delta_rule_parse_and_check() {
        let filters = SymbolFilters::from_exchange_info(&json!({
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "MAX_NUM_ORDERS", "maxNumOrders": 200},
                {"filterType": "MAX_NUM_ALGO_ORDERS", "maxNumAlgoOrders": 5},
                {"filterType": "MAX_NUM_ICEBERG_ORDERS", "maxNumIcebergOrders": 6},
                {"filterType": "MAX_NUM_ORDER_LISTS", "maxNumOrderLists": 20},
                {"filterType": "TRAILING_DELTA", "minTrailingAboveDelta": 10, "maxTrailingAboveDelta": 2000, "minTrailingBelowDelta": 30, "maxTrailingBelowDelta": 1000}
            ]
        }));
        assert_eq!(filters.max_num_orders, Some(200));
        assert_eq!(filters.max_num_algo_orders, Some(5));
        assert_eq!(filters.max_num_iceberg_orders, Some(6));
        assert_eq!(filters.max_num_order_lists, Some(20));
        assert_eq!(
            filters.trailing_delta,
            Some(TrailingDeltaRule {
                min_above: 10,
                max_above: 2000,
                min_below: 30,
                max_below: 1000,
            })
        );

        let stop = |side: Side, kind: OrderKind, delta: u32| {
            let mut order = NewOrder::new("BTCUSDT", side, kind);
            order.quantity = Some(d("1"));
            order.trailing_delta = Some(delta);
            order
        };
        let loss = || OrderKind::StopLoss { stop_price: None };
        let profit = || OrderKind::TakeProfit { stop_price: None };
        assert!(filters.check(&stop(Side::Buy, loss(), 10), None).is_ok());
        assert!(
            filters
                .check(&stop(Side::Sell, profit(), 2000), None)
                .is_ok()
        );
        assert!(matches!(
            filters.check(&stop(Side::Sell, loss(), 10), None),
            Err(FilterViolation::TrailingDelta(_))
        ));
        assert!(matches!(
            filters.check(&stop(Side::Buy, profit(), 2000), None),
            Err(FilterViolation::TrailingDelta(_))
        ));
        assert!(filters.check(&stop(Side::Sell, loss(), 30), None).is_ok());
    }

    #[test]
    fn a_value_rounds_onto_the_step_inside_the_range() {
        let tick = RangeStep {
            min: d("0.01"),
            max: d("1000"),
            step: d("0.01"),
        };
        assert_eq!(tick.floor(d("123.456")), Some(d("123.45")));
        assert_eq!(tick.ceil(d("123.451")), Some(d("123.46")));
        assert_eq!(tick.floor(d("123.45")), Some(d("123.45")));
        assert_eq!(tick.ceil(d("123.45")), Some(d("123.45")));
        assert_eq!(tick.floor(d("0.001")), None);
        assert_eq!(tick.ceil(d("0.001")), Some(d("0.01")));
        assert_eq!(tick.floor(d("5000")), Some(d("1000")));
        assert_eq!(tick.ceil(d("1000.001")), None);

        let offset = RangeStep {
            min: d("0.5"),
            max: Decimal::ZERO,
            step: d("0.2"),
        };
        assert_eq!(offset.floor(d("0.8")), Some(d("0.7")));
        assert_eq!(offset.ceil(d("0.8")), Some(d("0.9")));
        assert_eq!(offset.floor(d("100000.6")), Some(d("100000.5")));

        let free = RangeStep {
            min: Decimal::ZERO,
            max: Decimal::ZERO,
            step: Decimal::ZERO,
        };
        assert_eq!(free.floor(d("1.2345")), Some(d("1.2345")));
        assert_eq!(free.ceil(d("1.2345")), Some(d("1.2345")));
        for value in [d("0.01"), d("7.77"), d("999.99")] {
            assert!(tick.check(tick.floor(value).unwrap()).is_ok());
            assert!(tick.check(tick.ceil(value).unwrap()).is_ok());
        }
    }

    #[test]
    fn a_history_query_renders_only_what_is_set() {
        let mut params = Map::new();
        HistoryQuery::default().insert(&mut params, "orderId");
        assert!(params.is_empty());
        HistoryQuery {
            from_id: Some(12),
            start_time: Some(1_700_000_000_000),
            end_time: None,
            limit: Some(50),
        }
        .insert(&mut params, "fromId");
        assert_eq!(params["fromId"], 12);
        assert_eq!(params["startTime"], 1_700_000_000_000u64);
        assert_eq!(params["limit"], 50);
        assert!(params.get("endTime").is_none());
    }

    #[test]
    fn an_order_stored_before_the_new_fields_still_loads() {
        let mut order = NewOrder::new(
            "BTCUSDT",
            Side::Sell,
            OrderKind::StopLossLimit {
                price: d("90"),
                stop_price: Some(d("95")),
                time_in_force: TimeInForce::Gtc,
            },
        );
        order.quantity = Some(d("2"));
        order.client_order_id = Some("a1".into());
        let mut stored = serde_json::to_value(&order).unwrap();
        let fields = stored.as_object_mut().unwrap();
        assert!(fields.remove("trailing_delta").is_some());
        assert!(fields.remove("strategy_id").is_some());
        assert!(fields.remove("strategy_type").is_some());
        assert_eq!(stored["kind"]["StopLossLimit"]["stop_price"], "95");
        assert_eq!(serde_json::from_value::<NewOrder>(stored).unwrap(), order);
    }
}
