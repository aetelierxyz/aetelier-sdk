use std::collections::BTreeMap;
use std::str::FromStr;

use rust_decimal::Decimal;
use serde_json::{Map, Value};

pub const BASE_TIME_MS: i64 = 1_700_000_000_000;
pub const REDACTED: &str = "redacted";
const FIRST_TIME_MS: i64 = 1_000_000_000_000;
const LIST_EVENT: &str = "listStatus";

const SECRET_KEYS: [&str; 4] = ["apiKey", "signature", "listenKey", "accountAlias"];
const UID_KEYS: [&str; 1] = ["uid"];
const ORDER_ID_KEYS: [&str; 3] = ["orderId", "i", "ai"];
const LIST_ID_KEYS: [&str; 2] = ["orderListId", "g"];
const TRADE_ID_KEYS: [&str; 2] = ["tradeId", "t"];
const ALGO_ID_KEYS: [&str; 2] = ["algoId", "aid"];
const CLIENT_ID_KEYS: [&str; 10] = [
    "clientOrderId",
    "origClientOrderId",
    "newClientOrderId",
    "cancelNewClientOrderId",
    "cancelOrigClientOrderId",
    "listClientOrderId",
    "clientAlgoId",
    "caid",
    "c",
    "C",
];
const AMOUNT_KEYS: [&str; 30] = [
    "free",
    "locked",
    "balance",
    "walletBalance",
    "crossWalletBalance",
    "availableBalance",
    "maxWithdrawAmount",
    "marginBalance",
    "crossUnPnl",
    "totalWalletBalance",
    "totalUnrealizedProfit",
    "totalMarginBalance",
    "totalCrossWalletBalance",
    "totalCrossUnPnl",
    "totalInitialMargin",
    "totalMaintMargin",
    "totalPositionInitialMargin",
    "totalOpenOrderInitialMargin",
    "positionAmt",
    "unrealizedProfit",
    "unRealizedProfit",
    "isolatedWallet",
    "isolatedMargin",
    "initialMargin",
    "maintMargin",
    "positionInitialMargin",
    "openOrderInitialMargin",
    "notional",
    "bidNotional",
    "askNotional",
];
const BALANCE_ENTRY_KEYS: [&str; 4] = ["f", "l", "wb", "cw"];
const POSITION_ENTRY_KEYS: [&str; 4] = ["pa", "cr", "up", "iw"];
const GROUP_KEYS: [&str; 6] = ["a", "asset", "s", "symbol", "ps", "positionSide"];
const TIME_KEYS: [&str; 17] = [
    "E",
    "T",
    "u",
    "O",
    "W",
    "time",
    "updateTime",
    "transactTime",
    "workingTime",
    "transactionTime",
    "serverTime",
    "timestamp",
    "expirationTime",
    "activateTime",
    "triggerTime",
    "bookTime",
    "insertTime",
];

#[derive(Debug, Clone, Copy, Default)]
struct Context {
    balances: bool,
    positions: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedactionReport {
    pub orders: usize,
    pub clients: usize,
    pub lists: usize,
    pub trades: usize,
    pub algos: usize,
    pub uids: usize,
    pub secrets: usize,
    pub amounts: usize,
    pub timestamps: usize,
    pub time_shift_ms: i64,
}

#[derive(Debug, Default)]
struct Redaction {
    orders: BTreeMap<i64, i64>,
    clients: BTreeMap<String, String>,
    lists: BTreeMap<i64, i64>,
    trades: BTreeMap<i64, i64>,
    algos: BTreeMap<i64, i64>,
    baselines: BTreeMap<(String, String), Decimal>,
    earliest_ms: Option<i64>,
    uids: usize,
    secrets: usize,
    amounts: usize,
    timestamps: usize,
}

fn amount_key(key: &str, context: Context) -> bool {
    AMOUNT_KEYS.contains(&key)
        || (context.balances && BALANCE_ENTRY_KEYS.contains(&key))
        || (context.positions && POSITION_ENTRY_KEYS.contains(&key))
}

fn amount_of(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) => Decimal::from_str(text).ok(),
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        _ => None,
    }
}

fn group_of(map: &Map<String, Value>) -> String {
    GROUP_KEYS
        .iter()
        .filter_map(|key| map.get(*key).and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("/")
}

fn id_of(value: &Value) -> Option<(i64, bool)> {
    match value {
        Value::Number(number) => number.as_i64().map(|id| (id, false)),
        Value::String(text)
            if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) =>
        {
            text.parse::<i64>().ok().map(|id| (id, true))
        }
        _ => None,
    }
}

fn next_in(ids: &mut BTreeMap<i64, i64>, id: i64) -> i64 {
    let next = i64::try_from(ids.len())
        .unwrap_or(i64::MAX)
        .saturating_add(1);
    *ids.entry(id).or_insert(next)
}

impl Redaction {
    fn scan(&mut self, value: &Value, context: Context) {
        match value {
            Value::Object(map) => {
                let group = group_of(map);
                for (key, child) in map {
                    let key = key.as_str();
                    if TIME_KEYS.contains(&key)
                        && let Some(ms) = child.as_i64()
                        && ms >= FIRST_TIME_MS
                    {
                        self.earliest_ms =
                            Some(self.earliest_ms.map_or(ms, |e| e.min(ms)));
                    } else if amount_key(key, context)
                        && let Some(amount) = amount_of(child)
                    {
                        self.baselines
                            .entry((group.clone(), key.to_string()))
                            .or_insert(amount);
                    } else {
                        self.scan(child, Self::context_for(key));
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.scan(item, context);
                }
            }
            _ => {}
        }
    }

    fn context_for(key: &str) -> Context {
        Context {
            balances: key == "B",
            positions: key == "P",
        }
    }

    fn time_shift_ms(&self) -> i64 {
        self.earliest_ms
            .map_or(0, |earliest| earliest.saturating_sub(BASE_TIME_MS))
    }

    fn report(&self) -> RedactionReport {
        RedactionReport {
            orders: self.orders.len(),
            clients: self.clients.len(),
            lists: self.lists.len(),
            trades: self.trades.len(),
            algos: self.algos.len(),
            uids: self.uids,
            secrets: self.secrets,
            amounts: self.amounts,
            timestamps: self.timestamps,
            time_shift_ms: self.time_shift_ms(),
        }
    }

    fn walk(&mut self, value: &mut Value, context: Context) {
        match value {
            Value::Object(map) => self.walk_object(map, context),
            Value::Array(items) => {
                for item in items {
                    self.walk(item, context);
                }
            }
            _ => {}
        }
    }

    fn walk_object(&mut self, map: &mut Map<String, Value>, context: Context) {
        let list_event = map
            .get("e")
            .and_then(Value::as_str)
            .is_some_and(|name| name == LIST_EVENT);
        let group = group_of(map);
        for (key, child) in map.iter_mut() {
            let key = key.as_str();
            if SECRET_KEYS.contains(&key) && child.is_string() {
                *child = Value::from(REDACTED);
                self.secrets += 1;
            } else if UID_KEYS.contains(&key) && child.is_number() {
                *child = Value::from(0);
                self.uids += 1;
            } else if ORDER_ID_KEYS.contains(&key) && id_of(child).is_some() {
                Self::map_id(&mut self.orders, child);
            } else if LIST_ID_KEYS.contains(&key) && id_of(child).is_some() {
                Self::map_id(&mut self.lists, child);
            } else if TRADE_ID_KEYS.contains(&key) && id_of(child).is_some() {
                Self::map_id(&mut self.trades, child);
            } else if ALGO_ID_KEYS.contains(&key) && id_of(child).is_some() {
                Self::map_id(&mut self.algos, child);
            } else if CLIENT_ID_KEYS.contains(&key) && !(list_event && key == "c") {
                self.map_client(child);
            } else if amount_key(key, context)
                && let Some(amount) = amount_of(child)
            {
                let baseline = self
                    .baselines
                    .get(&(group.clone(), key.to_string()))
                    .copied()
                    .unwrap_or(amount);
                *child = Value::from((amount - baseline).to_string());
                self.amounts += 1;
            } else if TIME_KEYS.contains(&key)
                && let Some(ms) = child.as_i64()
                && ms >= FIRST_TIME_MS
            {
                *child = Value::from(ms.saturating_sub(self.time_shift_ms()));
                self.timestamps += 1;
            } else {
                self.walk(child, Self::context_for(key));
            }
        }
    }

    fn map_id(ids: &mut BTreeMap<i64, i64>, child: &mut Value) {
        if let Some((id, as_text)) = id_of(child)
            && id > 0
        {
            let mapped = next_in(ids, id);
            *child = if as_text {
                Value::from(mapped.to_string())
            } else {
                Value::from(mapped)
            };
        }
    }

    fn map_client(&mut self, child: &mut Value) {
        if let Some(id) = child.as_str()
            && !id.is_empty()
        {
            let next = format!("client-{}", self.clients.len() + 1);
            let mapped = self.clients.entry(id.to_string()).or_insert(next).clone();
            *child = Value::from(mapped);
        }
    }
}

pub fn redact_all(values: &mut [Value]) -> RedactionReport {
    let mut redaction = Redaction::default();
    for value in values.iter() {
        redaction.scan(value, Context::default());
    }
    for value in values.iter_mut() {
        redaction.walk(value, Context::default());
    }
    redaction.report()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn spot_frames_keep_their_correlation_and_lose_their_identity() {
        let mut frames = vec![
            json!({
                "id": "s1-1", "method": "order.place",
                "params": { "apiKey": "abc", "signature": "sig", "symbol": "BTCUSDT",
                            "newClientOrderId": "my-1", "timestamp": 1_733_150_000_000i64 }
            }),
            json!({
                "id": "s1-1", "status": 200,
                "result": { "symbol": "BTCUSDT", "orderId": 18_784_859, "orderListId": -1,
                            "clientOrderId": "my-1", "transactTime": 1_733_150_000_120i64,
                            "price": "50000.00", "origQty": "0.00019" }
            }),
            json!({
                "e": "executionReport", "E": 1_733_150_000_125i64, "s": "BTCUSDT", "c": "my-1",
                "C": "", "i": 18_784_859, "g": -1, "t": -1, "T": 1_733_150_000_120i64,
                "O": 1_733_150_000_120i64, "W": 1_733_150_000_120i64, "l": "0.00000000",
                "z": "0.00000000", "f": "GTC"
            }),
            json!({
                "e": "outboundAccountPosition", "E": 1_733_150_000_130i64,
                "u": 1_733_150_000_120i64, "B": [{ "a": "USDT", "f": "9990.5", "l": "9.5" }]
            }),
            json!({
                "e": "balanceUpdate", "E": 1_733_150_000_140i64, "a": "BTC", "d": "100.0",
                "T": 1_733_150_000_139i64
            }),
            json!({
                "uid": 123_456, "updateTime": 1_733_150_000_000i64,
                "balances": [{ "asset": "BTC", "free": "1.5", "locked": "0" }]
            }),
            json!({
                "e": "outboundAccountPosition", "E": 1_733_150_000_230i64,
                "u": 1_733_150_000_220i64, "B": [{ "a": "USDT", "f": "9985.5", "l": "14.5" }]
            }),
            json!({
                "e": "listStatus", "E": 1_733_150_000_300i64, "s": "BTCUSDT", "g": 5,
                "c": "OCO", "l": "EXEC_STARTED", "L": "EXECUTING", "r": "NONE",
                "C": "list-1", "T": 1_733_150_000_299i64,
                "O": [{ "s": "BTCUSDT", "i": 18_784_860, "c": "leg-1" }]
            }),
        ];
        let report = redact_all(&mut frames);
        let shift = 1_733_150_000_000i64 - BASE_TIME_MS;
        assert_eq!(report.time_shift_ms, shift);
        assert_eq!(frames[0]["params"]["apiKey"], json!(REDACTED));
        assert_eq!(frames[0]["params"]["signature"], json!(REDACTED));
        assert_eq!(frames[0]["params"]["timestamp"], json!(BASE_TIME_MS));
        assert_eq!(frames[0]["params"]["newClientOrderId"], json!("client-1"));
        assert_eq!(frames[1]["result"]["clientOrderId"], json!("client-1"));
        assert_eq!(frames[2]["c"], json!("client-1"));
        assert_eq!(frames[2]["C"], json!(""));
        assert_eq!(frames[1]["result"]["orderId"], json!(1));
        assert_eq!(frames[2]["i"], json!(1));
        assert_eq!(frames[1]["result"]["orderListId"], json!(-1));
        assert_eq!(frames[2]["g"], json!(-1));
        assert_eq!(frames[2]["t"], json!(-1));
        assert_eq!(frames[2]["f"], json!("GTC"));
        assert_eq!(frames[2]["l"], json!("0.00000000"));
        assert_eq!(frames[2]["E"], json!(BASE_TIME_MS + 125));
        assert_eq!(frames[3]["u"], json!(BASE_TIME_MS + 120));
        assert_eq!(frames[3]["E"], json!(BASE_TIME_MS + 130));
        assert_eq!(frames[3]["B"][0]["a"], json!("USDT"));
        assert_eq!(frames[3]["B"][0]["f"], json!("0.0"));
        assert_eq!(frames[3]["B"][0]["l"], json!("0.0"));
        assert_eq!(frames[6]["B"][0]["f"], json!("-5.0"));
        assert_eq!(frames[6]["B"][0]["l"], json!("5.0"));
        assert_eq!(frames[4]["d"], json!("100.0"));
        assert_eq!(frames[5]["uid"], json!(0));
        assert_eq!(frames[5]["balances"][0]["free"], json!("0.0"));
        assert_eq!(frames[5]["balances"][0]["locked"], json!("0"));
        assert_eq!(frames[5]["balances"][0]["asset"], json!("BTC"));
        assert_eq!(frames[1]["result"]["price"], json!("50000.00"));
        assert_eq!(frames[7]["c"], json!("OCO"));
        assert_eq!(frames[7]["l"], json!("EXEC_STARTED"));
        assert_eq!(frames[7]["g"], json!(1));
        assert_eq!(frames[7]["C"], json!("client-2"));
        assert_eq!(frames[7]["O"][0]["i"], json!(2));
        assert_eq!(frames[7]["O"][0]["c"], json!("client-3"));
        assert_eq!(
            (
                report.orders,
                report.clients,
                report.lists,
                report.trades,
                report.uids,
                report.secrets,
                report.amounts
            ),
            (2, 3, 1, 0, 1, 2, 6)
        );
        assert_eq!(report.timestamps, 15);
    }

    #[test]
    fn futures_events_lose_balances_positions_and_ids() {
        let mut frames = vec![
            json!({
                "e": "ORDER_TRADE_UPDATE", "E": 1_764_700_000_100i64, "T": 1_764_700_000_090i64,
                "o": { "s": "BTCUSDT", "c": "x1", "i": 28_705_466_096i64, "t": 987, "x": "TRADE",
                       "l": "0.002", "L": "91000", "n": "0.04", "N": "USDT",
                       "T": 1_764_700_000_090i64 }
            }),
            json!({
                "e": "ORDER_TRADE_UPDATE", "E": 1_764_700_000_050i64, "T": 1_764_700_000_040i64,
                "o": { "s": "BTCUSDT", "c": "x1", "i": 28_705_466_096i64, "t": 0, "x": "NEW",
                       "l": "0", "L": "0", "T": 1_764_700_000_040i64 }
            }),
            json!({
                "e": "ACCOUNT_UPDATE", "E": 1_764_700_000_101i64, "T": 1_764_700_000_090i64,
                "a": { "m": "ORDER",
                       "B": [{ "a": "USDT", "wb": "4999.9", "cw": "4999.9", "bc": "-0.1" }],
                       "P": [{ "s": "BTCUSDT", "pa": "0.002", "ep": "91000", "cr": "0",
                               "up": "0.1", "mt": "cross", "iw": "0", "ps": "BOTH" }] }
            }),
            json!({
                "e": "ALGO_UPDATE", "E": 1_764_700_000_200i64, "T": 1_764_700_000_190i64,
                "o": { "s": "BTCUSDT", "aid": "12345", "caid": "stop-1", "ai": "28705466096",
                       "x": "NEW" }
            }),
            json!({
                "id": "s2-7", "status": 200,
                "result": { "accountAlias": "SgsR", "algoId": 12_345, "clientAlgoId": "stop-1",
                            "orderId": 28_705_466_096i64, "clientOrderId": "x1",
                            "positionAmt": "0.004", "unRealizedProfit": "0.3",
                            "symbol": "BTCUSDT", "positionSide": "BOTH",
                            "listenKey": "abcdef" }
            }),
        ];
        let report = redact_all(&mut frames);
        assert_eq!(frames[0]["o"]["c"], json!("client-1"));
        assert_eq!(frames[0]["o"]["i"], json!(1));
        assert_eq!(frames[0]["o"]["t"], json!(1));
        assert_eq!(frames[1]["o"]["t"], json!(0));
        assert_eq!(frames[1]["o"]["i"], json!(1));
        assert_eq!(frames[0]["o"]["l"], json!("0.002"));
        assert_eq!(frames[0]["o"]["L"], json!("91000"));
        assert_eq!(frames[0]["o"]["n"], json!("0.04"));
        assert_eq!(frames[0]["o"]["x"], json!("TRADE"));
        assert_eq!(frames[1]["T"], json!(BASE_TIME_MS));
        assert_eq!(frames[0]["E"], json!(BASE_TIME_MS + 60));
        let balance = &frames[2]["a"]["B"][0];
        assert_eq!(balance["a"], json!("USDT"));
        assert_eq!(balance["wb"], json!("0.0"));
        assert_eq!(balance["cw"], json!("0.0"));
        assert_eq!(balance["bc"], json!("-0.1"));
        let position = &frames[2]["a"]["P"][0];
        assert_eq!(position["pa"], json!("0.000"));
        assert_eq!(position["cr"], json!("0"));
        assert_eq!(position["up"], json!("0.0"));
        assert_eq!(position["iw"], json!("0"));
        assert_eq!(position["ep"], json!("91000"));
        assert_eq!(position["mt"], json!("cross"));
        assert_eq!(position["ps"], json!("BOTH"));
        assert_eq!(frames[2]["a"]["m"], json!("ORDER"));
        assert_eq!(frames[3]["o"]["aid"], json!("1"));
        assert_eq!(frames[3]["o"]["ai"], json!("1"));
        assert_eq!(frames[3]["o"]["caid"], json!("client-2"));
        assert_eq!(frames[4]["result"]["accountAlias"], json!(REDACTED));
        assert_eq!(frames[4]["result"]["algoId"], json!(1));
        assert_eq!(frames[4]["result"]["clientAlgoId"], json!("client-2"));
        assert_eq!(frames[4]["result"]["orderId"], json!(1));
        assert_eq!(frames[4]["result"]["clientOrderId"], json!("client-1"));
        assert_eq!(frames[4]["result"]["positionAmt"], json!("0.000"));
        assert_eq!(frames[4]["result"]["unRealizedProfit"], json!("0.0"));
        assert_eq!(frames[4]["result"]["listenKey"], json!(REDACTED));
        assert_eq!(
            (
                report.orders,
                report.clients,
                report.lists,
                report.trades,
                report.algos,
                report.uids,
                report.secrets,
                report.amounts
            ),
            (1, 2, 0, 1, 1, 0, 2, 8)
        );
    }

    #[test]
    fn a_capture_without_timestamps_or_amounts_is_left_as_it_is() {
        let mut frames = vec![json!({ "id": "s1-1", "method": "time", "params": {} })];
        let report = redact_all(&mut frames);
        assert_eq!(report, RedactionReport::default());
        assert_eq!(frames[0]["id"], json!("s1-1"));
    }
}
