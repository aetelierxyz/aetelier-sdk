use rust_decimal::Decimal;
use serde_json::Value;

use super::order::{AlgoStatus, PositionSide};
use crate::framework::private::request::{OrderStatus, Side, dec, integer, text};
use crate::framework::private::status::EventParseError;

pub const ORDER_TRADE_UPDATE: &str = "ORDER_TRADE_UPDATE";
pub const TRADE_LITE: &str = "TRADE_LITE";
pub const ACCOUNT_UPDATE: &str = "ACCOUNT_UPDATE";
pub const ACCOUNT_CONFIG_UPDATE: &str = "ACCOUNT_CONFIG_UPDATE";
pub const ALGO_UPDATE: &str = "ALGO_UPDATE";
pub const MARGIN_CALL: &str = "MARGIN_CALL";
pub const LISTEN_KEY_EXPIRED: &str = "listenKeyExpired";

fn need<T>(value: Option<T>, key: &str) -> Result<T, EventParseError> {
    value.ok_or_else(|| EventParseError(key.to_string()))
}

fn truth(value: &Value, key: &str) -> Option<bool> {
    value.get(key).and_then(Value::as_bool)
}

fn id_of(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => text.parse::<u64>().ok(),
        _ => None,
    }
}

fn position_side(value: &Value, key: &str) -> Option<PositionSide> {
    text(value, key).as_deref().and_then(PositionSide::parse)
}

fn side(value: &Value, key: &str) -> Option<Side> {
    text(value, key).as_deref().and_then(Side::parse)
}

fn items<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FuturesExecutionType {
    New,
    Canceled,
    Calculated,
    Expired,
    Trade,
    Amendment,
    Other(String),
}

impl FuturesExecutionType {
    pub fn parse(text: &str) -> Self {
        match text {
            "NEW" => Self::New,
            "CANCELED" => Self::Canceled,
            "CALCULATED" => Self::Calculated,
            "EXPIRED" => Self::Expired,
            "TRADE" => Self::Trade,
            "AMENDMENT" => Self::Amendment,
            other => Self::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderUpdate {
    pub event_time: u64,
    pub transaction_time: u64,
    pub symbol: String,
    pub client_order_id: String,
    pub side: Side,
    pub order_type: String,
    pub time_in_force: Option<String>,
    pub orig_qty: Decimal,
    pub price: Decimal,
    pub avg_price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub execution_type: FuturesExecutionType,
    pub status: OrderStatus,
    pub order_id: u64,
    pub last_qty: Decimal,
    pub filled_qty: Decimal,
    pub last_price: Decimal,
    pub commission: Option<Decimal>,
    pub commission_asset: Option<String>,
    pub trade_time: u64,
    pub trade_id: Option<u64>,
    pub maker: Option<bool>,
    pub reduce_only: Option<bool>,
    pub position_side: Option<PositionSide>,
    pub close_position: Option<bool>,
    pub working_type: Option<String>,
    pub orig_type: Option<String>,
    pub activation_price: Option<Decimal>,
    pub callback_rate: Option<Decimal>,
    pub realized_profit: Option<Decimal>,
    pub stp_mode: Option<String>,
    pub price_match: Option<String>,
    pub good_till_date: Option<u64>,
    pub expiry_reason: Option<String>,
    pub modify_id: Option<String>,
}

impl OrderUpdate {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        let o = need(v.get("o"), "o")?;
        let execution_type = FuturesExecutionType::parse(&need(text(o, "x"), "x")?);
        let trade_id =
            integer(o, "t").filter(|_| execution_type == FuturesExecutionType::Trade);
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            transaction_time: need(integer(v, "T"), "T")?,
            symbol: need(text(o, "s"), "s")?,
            client_order_id: need(text(o, "c"), "c")?,
            side: need(side(o, "S"), "S")?,
            order_type: need(text(o, "o"), "o.o")?,
            time_in_force: text(o, "f"),
            orig_qty: need(dec(o.get("q")), "q")?,
            price: need(dec(o.get("p")), "p")?,
            avg_price: dec(o.get("ap")),
            stop_price: dec(o.get("sp")),
            execution_type,
            status: OrderStatus::parse(&need(text(o, "X"), "X")?),
            order_id: need(integer(o, "i"), "i")?,
            last_qty: need(dec(o.get("l")), "l")?,
            filled_qty: need(dec(o.get("z")), "z")?,
            last_price: need(dec(o.get("L")), "L")?,
            commission: dec(o.get("n")),
            commission_asset: text(o, "N"),
            trade_time: need(integer(o, "T"), "o.T")?,
            trade_id,
            maker: truth(o, "m"),
            reduce_only: truth(o, "R"),
            position_side: position_side(o, "ps"),
            close_position: truth(o, "cp"),
            working_type: text(o, "wt"),
            orig_type: text(o, "ot"),
            activation_price: dec(o.get("AP")),
            callback_rate: dec(o.get("cr")),
            realized_profit: dec(o.get("rp")),
            stp_mode: text(o, "V"),
            price_match: text(o, "pm"),
            good_till_date: integer(o, "gtd"),
            expiry_reason: text(o, "er"),
            modify_id: text(o, "M"),
        })
    }

    pub fn is_trade(&self) -> bool {
        self.execution_type == FuturesExecutionType::Trade
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeLite {
    pub event_time: u64,
    pub transaction_time: u64,
    pub symbol: String,
    pub client_order_id: String,
    pub side: Side,
    pub orig_qty: Decimal,
    pub price: Decimal,
    pub last_qty: Decimal,
    pub last_price: Decimal,
    pub trade_id: u64,
    pub order_id: u64,
    pub maker: Option<bool>,
}

impl TradeLite {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            transaction_time: need(integer(v, "T"), "T")?,
            symbol: need(text(v, "s"), "s")?,
            client_order_id: need(text(v, "c"), "c")?,
            side: need(side(v, "S"), "S")?,
            orig_qty: need(dec(v.get("q")), "q")?,
            price: need(dec(v.get("p")), "p")?,
            last_qty: need(dec(v.get("l")), "l")?,
            last_price: need(dec(v.get("L")), "L")?,
            trade_id: need(integer(v, "t"), "t")?,
            order_id: need(integer(v, "i"), "i")?,
            maker: truth(v, "m"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceUpdate {
    pub asset: String,
    pub wallet_balance: Decimal,
    pub cross_wallet_balance: Option<Decimal>,
    pub balance_change: Option<Decimal>,
}

impl BalanceUpdate {
    fn parse(v: &Value) -> Result<Self, EventParseError> {
        Ok(Self {
            asset: need(text(v, "a"), "B.a")?,
            wallet_balance: need(dec(v.get("wb")), "B.wb")?,
            cross_wallet_balance: dec(v.get("cw")),
            balance_change: dec(v.get("bc")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionUpdate {
    pub symbol: String,
    pub position_side: Option<PositionSide>,
    pub position_amt: Decimal,
    pub entry_price: Option<Decimal>,
    pub break_even_price: Option<Decimal>,
    pub accumulated_realized: Option<Decimal>,
    pub unrealized_profit: Option<Decimal>,
    pub margin_type: Option<String>,
    pub isolated_wallet: Option<Decimal>,
}

impl PositionUpdate {
    fn parse(v: &Value) -> Result<Self, EventParseError> {
        Ok(Self {
            symbol: need(text(v, "s"), "P.s")?,
            position_side: position_side(v, "ps"),
            position_amt: need(dec(v.get("pa")), "P.pa")?,
            entry_price: dec(v.get("ep")),
            break_even_price: dec(v.get("bep")),
            accumulated_realized: dec(v.get("cr")),
            unrealized_profit: dec(v.get("up")),
            margin_type: text(v, "mt"),
            isolated_wallet: dec(v.get("iw")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountUpdate {
    pub event_time: u64,
    pub transaction_time: u64,
    pub reason: Option<String>,
    pub balances: Vec<BalanceUpdate>,
    pub positions: Vec<PositionUpdate>,
    pub funding_symbol: Option<String>,
}

impl AccountUpdate {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        let a = need(v.get("a"), "a")?;
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            transaction_time: need(integer(v, "T"), "T")?,
            reason: text(a, "m"),
            balances: items(a, "B")
                .iter()
                .map(BalanceUpdate::parse)
                .collect::<Result<_, _>>()?,
            positions: items(a, "P")
                .iter()
                .map(PositionUpdate::parse)
                .collect::<Result<_, _>>()?,
            funding_symbol: text(a, "S"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeverageChange {
    pub symbol: String,
    pub leverage: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigUpdate {
    pub event_time: u64,
    pub transaction_time: u64,
    pub leverage: Option<LeverageChange>,
    pub multi_assets_mode: Option<bool>,
}

impl ConfigUpdate {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        let leverage = match v.get("ac") {
            Some(ac) => Some(LeverageChange {
                symbol: need(text(ac, "s"), "ac.s")?,
                leverage: need(
                    integer(ac, "l").and_then(|l| u32::try_from(l).ok()),
                    "ac.l",
                )?,
            }),
            None => None,
        };
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            transaction_time: need(integer(v, "T"), "T")?,
            leverage,
            multi_assets_mode: v.get("ai").and_then(|ai| truth(ai, "j")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlgoUpdate {
    pub event_time: u64,
    pub transaction_time: u64,
    pub client_algo_id: String,
    pub algo_id: u64,
    pub status: AlgoStatus,
    pub symbol: String,
    pub side: Side,
    pub algo_type: Option<String>,
    pub order_type: Option<String>,
    pub position_side: Option<PositionSide>,
    pub time_in_force: Option<String>,
    pub quantity: Option<Decimal>,
    pub order_id: Option<u64>,
    pub avg_price: Option<Decimal>,
    pub executed_qty: Option<Decimal>,
    pub actual_type: Option<String>,
    pub trigger_price: Option<Decimal>,
    pub price: Option<Decimal>,
    pub working_type: Option<String>,
    pub close_position: Option<bool>,
    pub reduce_only: Option<bool>,
    pub trigger_time: Option<u64>,
    pub reject_reason: Option<String>,
    pub activated: Option<bool>,
}

impl AlgoUpdate {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        let o = need(v.get("o"), "o")?;
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            transaction_time: need(integer(v, "T"), "T")?,
            client_algo_id: need(text(o, "caid"), "caid")?,
            algo_id: need(id_of(o.get("aid")), "aid")?,
            status: AlgoStatus::parse(&need(text(o, "X"), "X")?),
            symbol: need(text(o, "s"), "s")?,
            side: need(side(o, "S"), "S")?,
            algo_type: text(o, "at"),
            order_type: text(o, "o"),
            position_side: position_side(o, "ps"),
            time_in_force: text(o, "f"),
            quantity: dec(o.get("q")),
            order_id: id_of(o.get("ai")),
            avg_price: dec(o.get("ap")),
            executed_qty: dec(o.get("aq")),
            actual_type: text(o, "act"),
            trigger_price: dec(o.get("tp")),
            price: dec(o.get("p")),
            working_type: text(o, "wt"),
            close_position: truth(o, "cp"),
            reduce_only: truth(o, "R"),
            trigger_time: integer(o, "tt"),
            reject_reason: text(o, "rm"),
            activated: truth(o, "ia"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarginCallPosition {
    pub symbol: String,
    pub position_side: Option<PositionSide>,
    pub position_amt: Decimal,
    pub margin_type: Option<String>,
    pub isolated_wallet: Option<Decimal>,
    pub mark_price: Option<Decimal>,
    pub unrealized_profit: Option<Decimal>,
    pub maint_margin: Option<Decimal>,
}

impl MarginCallPosition {
    fn parse(v: &Value) -> Result<Self, EventParseError> {
        Ok(Self {
            symbol: need(text(v, "s"), "p.s")?,
            position_side: position_side(v, "ps"),
            position_amt: need(dec(v.get("pa")), "p.pa")?,
            margin_type: text(v, "mt"),
            isolated_wallet: dec(v.get("iw")),
            mark_price: dec(v.get("mp")),
            unrealized_profit: dec(v.get("up")),
            maint_margin: dec(v.get("mm")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarginCall {
    pub event_time: u64,
    pub cross_wallet_balance: Option<Decimal>,
    pub positions: Vec<MarginCallPosition>,
}

impl MarginCall {
    pub fn parse(v: &Value) -> Result<Self, EventParseError> {
        Ok(Self {
            event_time: need(integer(v, "E"), "E")?,
            cross_wallet_balance: dec(v.get("cw")),
            positions: items(v, "p")
                .iter()
                .map(MarginCallPosition::parse)
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FuturesEvent {
    Order(OrderUpdate),
    TradeLite(TradeLite),
    Account(AccountUpdate),
    Config(ConfigUpdate),
    Algo(AlgoUpdate),
    MarginCall(MarginCall),
    ListenKeyExpired {
        event_time: u64,
    },
    Other {
        name: String,
        raw: Value,
    },
    Unread {
        name: String,
        error: EventParseError,
    },
}

impl FuturesEvent {
    pub fn name_of(v: &Value) -> Option<&str> {
        v.get("e").and_then(Value::as_str)
    }

    pub fn parse(v: &Value) -> Self {
        let name = Self::name_of(v).unwrap_or_default();
        let typed = match name {
            ORDER_TRADE_UPDATE => OrderUpdate::parse(v).map(Self::Order),
            TRADE_LITE => TradeLite::parse(v).map(Self::TradeLite),
            ACCOUNT_UPDATE => AccountUpdate::parse(v).map(Self::Account),
            ACCOUNT_CONFIG_UPDATE => ConfigUpdate::parse(v).map(Self::Config),
            ALGO_UPDATE => AlgoUpdate::parse(v).map(Self::Algo),
            MARGIN_CALL => MarginCall::parse(v).map(Self::MarginCall),
            LISTEN_KEY_EXPIRED => need(integer(v, "E"), "E")
                .map(|event_time| Self::ListenKeyExpired { event_time }),
            _ => {
                return Self::Other {
                    name: name.to_string(),
                    raw: v.clone(),
                };
            }
        };
        typed.unwrap_or_else(|error| Self::Unread {
            name: name.to_string(),
            error,
        })
    }

    pub fn event_time(&self) -> Option<u64> {
        match self {
            Self::Order(event) => Some(event.event_time),
            Self::TradeLite(event) => Some(event.event_time),
            Self::Account(event) => Some(event.event_time),
            Self::Config(event) => Some(event.event_time),
            Self::Algo(event) => Some(event.event_time),
            Self::MarginCall(event) => Some(event.event_time),
            Self::ListenKeyExpired { event_time } => Some(*event_time),
            Self::Other { raw, .. } => integer(raw, "E"),
            Self::Unread { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use serde_json::json;

    use super::*;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn order_trade_update() -> Value {
        json!({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1568879465651u64,
            "T": 1568879465650u64,
            "o": {
                "s": "SOLUSDC",
                "c": "order-1",
                "S": "SELL",
                "o": "LIMIT",
                "f": "GTC",
                "q": "0.50",
                "p": "151.20",
                "ap": "151.25",
                "sp": "0",
                "x": "TRADE",
                "X": "PARTIALLY_FILLED",
                "i": 8886774u64,
                "l": "0.20",
                "z": "0.30",
                "L": "151.30",
                "N": "USDC",
                "n": "0.0121",
                "T": 1568879465650u64,
                "t": 0,
                "b": "0",
                "a": "75.6",
                "m": true,
                "R": false,
                "wt": "CONTRACT_PRICE",
                "ot": "LIMIT",
                "ps": "BOTH",
                "cp": false,
                "rp": "0.75",
                "pP": false,
                "si": 0,
                "ss": 0,
                "V": "EXPIRE_TAKER",
                "pm": "NONE",
                "gtd": 0,
                "er": "0"
            }
        })
    }

    #[test]
    fn an_order_update_reads_its_trade_and_keeps_absent_numbers_absent() {
        let FuturesEvent::Order(update) = FuturesEvent::parse(&order_trade_update())
        else {
            panic!("an order update was expected");
        };
        assert_eq!(update.event_time, 1568879465651);
        assert_eq!(update.symbol, "SOLUSDC");
        assert_eq!(update.client_order_id, "order-1");
        assert_eq!(update.side, Side::Sell);
        assert_eq!(update.execution_type, FuturesExecutionType::Trade);
        assert_eq!(update.status, OrderStatus::PartiallyFilled);
        assert_eq!(update.order_id, 8886774);
        assert_eq!(update.last_qty, d("0.2"));
        assert_eq!(update.filled_qty, d("0.3"));
        assert_eq!(update.last_price, d("151.3"));
        assert_eq!(update.avg_price, Some(d("151.25")));
        assert_eq!(update.commission, Some(d("0.0121")));
        assert_eq!(update.commission_asset.as_deref(), Some("USDC"));
        assert_eq!(update.trade_id, Some(0));
        assert_eq!(update.maker, Some(true));
        assert_eq!(update.position_side, Some(PositionSide::Both));
        assert_eq!(update.realized_profit, Some(d("0.75")));
        assert!(update.activation_price.is_none() && update.callback_rate.is_none());
        assert!(update.modify_id.is_none());
        assert!(update.is_trade());
    }

    #[test]
    fn a_trade_id_belongs_to_a_trade_event_only() {
        let mut event = order_trade_update();
        event["o"]["x"] = json!("NEW");
        event["o"]["X"] = json!("NEW");
        let FuturesEvent::Order(update) = FuturesEvent::parse(&event) else {
            panic!("an order update was expected");
        };
        assert_eq!(update.execution_type, FuturesExecutionType::New);
        assert!(update.trade_id.is_none());
        assert!(!update.is_trade());
    }

    #[test]
    fn an_order_update_without_a_relied_on_field_is_unread_and_names_it() {
        for key in ["s", "c", "S", "x", "X", "i", "q", "p", "l", "z", "L"] {
            let mut event = order_trade_update();
            event["o"].as_object_mut().unwrap().remove(key);
            assert_eq!(
                FuturesEvent::parse(&event),
                FuturesEvent::Unread {
                    name: ORDER_TRADE_UPDATE.to_string(),
                    error: EventParseError(key.to_string()),
                },
                "{key}"
            );
        }
        let mut event = order_trade_update();
        event.as_object_mut().unwrap().remove("o");
        assert!(matches!(
            FuturesEvent::parse(&event),
            FuturesEvent::Unread { error, .. } if error.0 == "o"
        ));
    }

    #[test]
    fn a_lite_trade_reads_its_fill() {
        let event = json!({
            "e": "TRADE_LITE", "E": 1721895408092u64, "T": 1721895408214u64,
            "s": "BTCUSDT", "q": "0.001", "p": "0", "m": false, "c": "order-2",
            "S": "BUY", "L": "64089.20", "l": "0.040", "t": 109100866u64, "i": 8886774u64
        });
        let FuturesEvent::TradeLite(trade) = FuturesEvent::parse(&event) else {
            panic!("a lite Trade was expected");
        };
        assert_eq!(trade.client_order_id, "order-2");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.last_price, d("64089.2"));
        assert_eq!(trade.last_qty, d("0.04"));
        assert_eq!(trade.trade_id, 109100866);
        assert_eq!(trade.maker, Some(false));
    }

    #[test]
    fn an_account_update_lists_only_what_the_venue_sent() {
        let event = json!({
            "e": "ACCOUNT_UPDATE", "E": 1564745798939u64, "T": 1564745798938u64,
            "a": {
                "m": "ORDER",
                "B": [
                    {"a": "USDC", "wb": "122624.12345678", "cw": "100.12345678", "bc": "50.12345678"}
                ],
                "P": [
                    {"s": "SOLUSDC", "pa": "-0.5", "ep": "151.2", "bep": "151.1", "cr": "200",
                     "up": "0.3", "mt": "cross", "iw": "0", "ps": "BOTH"}
                ]
            }
        });
        let FuturesEvent::Account(update) = FuturesEvent::parse(&event) else {
            panic!("an account update was expected");
        };
        assert_eq!(update.reason.as_deref(), Some("ORDER"));
        assert_eq!(update.balances.len(), 1);
        assert_eq!(update.balances[0].asset, "USDC");
        assert_eq!(update.balances[0].wallet_balance, d("122624.12345678"));
        assert_eq!(
            update.balances[0].cross_wallet_balance,
            Some(d("100.12345678"))
        );
        assert_eq!(update.positions.len(), 1);
        assert_eq!(update.positions[0].symbol, "SOLUSDC");
        assert_eq!(update.positions[0].position_amt, d("-0.5"));
        assert_eq!(update.positions[0].entry_price, Some(d("151.2")));
        assert_eq!(update.positions[0].position_side, Some(PositionSide::Both));
        assert!(update.funding_symbol.is_none());

        let funding = json!({
            "e": "ACCOUNT_UPDATE", "E": 2u64, "T": 1u64,
            "a": {"m": "FUNDING_FEE", "S": "SOLUSDC",
                  "B": [{"a": "USDC", "wb": "10", "cw": "10", "bc": "-0.01"}]}
        });
        let FuturesEvent::Account(update) = FuturesEvent::parse(&funding) else {
            panic!("an account update was expected");
        };
        assert!(update.positions.is_empty());
        assert_eq!(update.funding_symbol.as_deref(), Some("SOLUSDC"));
        assert_eq!(update.balances[0].balance_change, Some(d("-0.01")));

        let broken = json!({
            "e": "ACCOUNT_UPDATE", "E": 2u64, "T": 1u64,
            "a": {"m": "ORDER", "P": [{"s": "SOLUSDC"}]}
        });
        assert!(matches!(
            FuturesEvent::parse(&broken),
            FuturesEvent::Unread { error, .. } if error.0 == "P.pa"
        ));
    }

    #[test]
    fn configuration_algo_and_margin_events_are_typed() {
        let leverage = json!({
            "e": "ACCOUNT_CONFIG_UPDATE", "E": 3u64, "T": 2u64,
            "ac": {"s": "SOLUSDC", "l": 5}
        });
        let FuturesEvent::Config(config) = FuturesEvent::parse(&leverage) else {
            panic!("a configuration update was expected");
        };
        assert_eq!(
            config.leverage,
            Some(LeverageChange {
                symbol: "SOLUSDC".into(),
                leverage: 5
            })
        );
        assert!(config.multi_assets_mode.is_none());

        let mode = json!({
            "e": "ACCOUNT_CONFIG_UPDATE", "E": 3u64, "T": 2u64, "ai": {"j": true}
        });
        let FuturesEvent::Config(config) = FuturesEvent::parse(&mode) else {
            panic!("a configuration update was expected");
        };
        assert_eq!(config.multi_assets_mode, Some(true));
        assert!(config.leverage.is_none());

        let algo = json!({
            "e": "ALGO_UPDATE", "T": 5u64, "E": 6u64,
            "o": {"caid": "stop-1", "aid": 2148719u64, "at": "CONDITIONAL",
                  "o": "STOP_MARKET", "s": "SOLUSDC", "S": "SELL", "ps": "BOTH",
                  "f": "GTC", "q": "0.5", "X": "TRIGGERED", "ai": "8886775",
                  "ap": "150.9", "aq": "0.5", "act": "MARKET", "tp": "151",
                  "p": "0", "wt": "MARK_PRICE", "cp": false, "R": true,
                  "tt": 4u64, "rm": "", "ia": false}
        });
        let FuturesEvent::Algo(update) = FuturesEvent::parse(&algo) else {
            panic!("a conditional order update was expected");
        };
        assert_eq!(update.client_algo_id, "stop-1");
        assert_eq!(update.algo_id, 2148719);
        assert_eq!(update.status, AlgoStatus::Triggered);
        assert_eq!(update.order_id, Some(8886775));
        assert_eq!(update.executed_qty, Some(d("0.5")));
        assert_eq!(update.trigger_price, Some(d("151")));
        assert_eq!(update.reduce_only, Some(true));

        let untriggered = json!({
            "e": "ALGO_UPDATE", "T": 5u64, "E": 6u64,
            "o": {"caid": "stop-2", "aid": 7u64, "s": "SOLUSDC", "S": "BUY",
                  "X": "NEW", "ai": ""}
        });
        let FuturesEvent::Algo(update) = FuturesEvent::parse(&untriggered) else {
            panic!("a conditional order update was expected");
        };
        assert!(update.order_id.is_none() && update.avg_price.is_none());

        let call = json!({
            "e": "MARGIN_CALL", "E": 7u64, "cw": "3.16812045",
            "p": [{"s": "ETHUSDT", "ps": "LONG", "pa": "1.327", "mt": "CROSSED",
                   "iw": "0", "mp": "187.17127", "up": "-1.166074", "mm": "1.614445"}]
        });
        let FuturesEvent::MarginCall(call) = FuturesEvent::parse(&call) else {
            panic!("a margin call was expected");
        };
        assert_eq!(call.cross_wallet_balance, Some(d("3.16812045")));
        assert_eq!(call.positions[0].position_side, Some(PositionSide::Long));
        assert_eq!(call.positions[0].mark_price, Some(d("187.17127")));
    }

    #[test]
    fn an_expired_key_event_drops_the_key_and_unknown_names_stay_untyped() {
        let expired = json!({
            "e": "listenKeyExpired", "E": 1736996475556u64,
            "listenKey": "WsCMN0a4KHUPTQuX6IUnqEZfB1inxmv1qR4kbf1LuEjur5VdbzqvyxqG9TSjVVxv"
        });
        let event = FuturesEvent::parse(&expired);
        assert_eq!(
            event,
            FuturesEvent::ListenKeyExpired {
                event_time: 1736996475556
            }
        );
        assert!(!format!("{event:?}").contains("WsCMN0a4"));
        assert_eq!(event.event_time(), Some(1736996475556));

        let strategy = json!({"e": "STRATEGY_UPDATE", "E": 9u64, "su": {"si": 1}});
        let FuturesEvent::Other { name, raw } = FuturesEvent::parse(&strategy) else {
            panic!("an untyped event was expected");
        };
        assert_eq!(name, "STRATEGY_UPDATE");
        assert_eq!(raw["su"]["si"], 1);

        let nameless = json!({"result": null});
        assert!(matches!(
            FuturesEvent::parse(&nameless),
            FuturesEvent::Other { name, .. } if name.is_empty()
        ));
    }
}
