use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::api::ApiEvent;
use super::lists::ListStatus;
use super::request::{
    AccountSnapshot, CancelReplaceOutcome, HalfOutcome, NewOrder, OrderAck, OrderAnswer,
    OrderReport, OrderStatus, Side, dec,
};
use super::session::SessionState;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionType {
    New,
    Canceled,
    Replaced,
    Rejected,
    Trade,
    Expired,
    TradePrevention,
    Other(String),
}

impl ExecutionType {
    pub fn parse(text: &str) -> Self {
        match text {
            "NEW" => Self::New,
            "CANCELED" => Self::Canceled,
            "REPLACED" => Self::Replaced,
            "REJECTED" => Self::Rejected,
            "TRADE" => Self::Trade,
            "EXPIRED" => Self::Expired,
            "TRADE_PREVENTION" => Self::TradePrevention,
            other => Self::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionReport {
    pub event_time: u64,
    pub symbol: String,
    pub client_order_id: String,
    pub orig_client_order_id: Option<String>,
    pub side: Option<Side>,
    pub order_type: String,
    pub time_in_force: String,
    pub quantity: Decimal,
    pub price: Decimal,
    pub stop_price: Option<Decimal>,
    pub execution_type: ExecutionType,
    pub status: OrderStatus,
    pub reject_reason: String,
    pub order_id: u64,
    pub last_qty: Decimal,
    pub cumulative_qty: Decimal,
    pub last_price: Decimal,
    pub commission: Option<Decimal>,
    pub commission_asset: Option<String>,
    pub transaction_time: u64,
    pub trade_id: Option<u64>,
    pub working: bool,
    pub maker: bool,
    pub creation_time: Option<u64>,
    pub cumulative_quote: Decimal,
    pub last_quote: Decimal,
    pub working_time: Option<u64>,
    pub stp_mode: Option<String>,
    pub expiry_reason: Option<String>,
}

impl ExecutionReport {
    pub fn average_price(&self) -> Option<Decimal> {
        if self.cumulative_qty.is_zero() {
            None
        } else {
            Some(self.cumulative_quote / self.cumulative_qty)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetBalance {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountPosition {
    pub event_time: u64,
    pub update_time: u64,
    pub balances: Vec<AssetBalance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceDelta {
    pub event_time: u64,
    pub asset: String,
    pub delta: Decimal,
    pub clear_time: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AccountEvent {
    Execution(ExecutionReport),
    Position(AccountPosition),
    BalanceDelta(BalanceDelta),
    ExternalLock(BalanceDelta),
    ListStatus(ListStatus),
    StreamTerminated { event_time: u64 },
    ListenKeyExpired { event_time: u64 },
    Other(Value),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventParseError(pub String);

impl fmt::Display for EventParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unreadable account event: {}", self.0)
    }
}

impl std::error::Error for EventParseError {}

fn text(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(|x| x.as_str()).map(str::to_owned)
}

fn integer(v: &Value, key: &str) -> Option<u64> {
    v.get(key).and_then(|x| x.as_u64())
}

fn need<T>(value: Option<T>, key: &str) -> Result<T, EventParseError> {
    value.ok_or_else(|| EventParseError(key.to_string()))
}

impl AccountEvent {
    pub fn parse(event: &ApiEvent) -> Result<Self, EventParseError> {
        Self::parse_value(&event.event)
    }

    pub fn parse_value(v: &Value) -> Result<Self, EventParseError> {
        let kind = need(text(v, "e"), "e")?;
        let event_time = integer(v, "E").unwrap_or(0);
        Ok(match kind.as_str() {
            "executionReport" => Self::Execution(ExecutionReport {
                event_time,
                symbol: need(text(v, "s"), "s")?,
                client_order_id: need(text(v, "c"), "c")?,
                orig_client_order_id: text(v, "C").filter(|c| !c.is_empty()),
                side: text(v, "S").as_deref().and_then(Side::parse),
                order_type: text(v, "o").unwrap_or_default(),
                time_in_force: text(v, "f").unwrap_or_default(),
                quantity: need(dec(v.get("q")), "q")?,
                price: need(dec(v.get("p")), "p")?,
                stop_price: dec(v.get("P")),
                execution_type: ExecutionType::parse(&need(text(v, "x"), "x")?),
                status: OrderStatus::parse(&need(text(v, "X"), "X")?),
                reject_reason: text(v, "r").unwrap_or_default(),
                order_id: need(integer(v, "i"), "i")?,
                last_qty: need(dec(v.get("l")), "l")?,
                cumulative_qty: need(dec(v.get("z")), "z")?,
                last_price: need(dec(v.get("L")), "L")?,
                commission: dec(v.get("n")),
                commission_asset: text(v, "N"),
                transaction_time: integer(v, "T").unwrap_or(event_time),
                trade_id: v
                    .get("t")
                    .and_then(|t| t.as_i64())
                    .filter(|t| *t >= 0)
                    .map(|t| t as u64),
                working: v.get("w").and_then(|w| w.as_bool()).unwrap_or(false),
                maker: v.get("m").and_then(|m| m.as_bool()).unwrap_or(false),
                creation_time: integer(v, "O"),
                cumulative_quote: need(dec(v.get("Z")), "Z")?,
                last_quote: need(dec(v.get("Y")), "Y")?,
                working_time: integer(v, "W"),
                stp_mode: text(v, "V"),
                expiry_reason: text(v, "eR"),
            }),
            "outboundAccountPosition" => Self::Position(AccountPosition {
                event_time,
                update_time: integer(v, "u").unwrap_or(event_time),
                balances: v
                    .get("B")
                    .and_then(|b| b.as_array())
                    .map(|list| {
                        list.iter()
                            .filter_map(|b| {
                                Some(AssetBalance {
                                    asset: text(b, "a")?,
                                    free: dec(b.get("f"))?,
                                    locked: dec(b.get("l"))?,
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
            }),
            "balanceUpdate" => Self::BalanceDelta(BalanceDelta {
                event_time,
                asset: need(text(v, "a"), "a")?,
                delta: need(dec(v.get("d")), "d")?,
                clear_time: integer(v, "T").unwrap_or(event_time),
            }),
            "externalLockUpdate" => Self::ExternalLock(BalanceDelta {
                event_time,
                asset: need(text(v, "a"), "a")?,
                delta: need(dec(v.get("d")), "d")?,
                clear_time: integer(v, "T").unwrap_or(event_time),
            }),
            "listStatus" => Self::ListStatus(ListStatus::parse_event(v)?),
            "eventStreamTerminated" => Self::StreamTerminated { event_time },
            "listenKeyExpired" => Self::ListenKeyExpired { event_time },
            _ => Self::Other(v.clone()),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OwnOrderState {
    Intended,
    Sent,
    Unknown,
    Resting,
    Replacing,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnOrder {
    pub intent: NewOrder,
    pub client_order_id: String,
    pub state: OwnOrderState,
    pub order_id: Option<u64>,
    pub status: Option<OrderStatus>,
    pub filled_qty: Decimal,
    pub cumulative_quote: Decimal,
    pub last_event_time: u64,
    pub trade_ids: BTreeSet<u64>,
    pub reject_reason: Option<String>,
}

impl OwnOrder {
    pub fn intended(mut intent: NewOrder, client_order_id: impl Into<String>) -> Self {
        let client_order_id = client_order_id.into();
        intent.client_order_id = Some(client_order_id.clone());
        Self {
            intent,
            client_order_id,
            state: OwnOrderState::Intended,
            order_id: None,
            status: None,
            filled_qty: Decimal::ZERO,
            cumulative_quote: Decimal::ZERO,
            last_event_time: 0,
            trade_ids: BTreeSet::new(),
            reject_reason: None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        self.state == OwnOrderState::Done
    }

    pub fn is_working(&self) -> bool {
        matches!(
            self.state,
            OwnOrderState::Resting | OwnOrderState::Replacing
        )
    }

    pub fn average_price(&self) -> Option<Decimal> {
        if self.filled_qty.is_zero() {
            None
        } else {
            Some(self.cumulative_quote / self.filled_qty)
        }
    }

    pub fn mark_sent(&mut self) {
        if self.state == OwnOrderState::Intended {
            self.state = OwnOrderState::Sent;
        }
    }

    pub fn mark_unknown(&mut self) {
        if matches!(
            self.state,
            OwnOrderState::Sent | OwnOrderState::Resting | OwnOrderState::Replacing
        ) {
            self.state = OwnOrderState::Unknown;
        }
    }

    pub fn mark_replacing(&mut self) {
        if self.state == OwnOrderState::Resting {
            self.state = OwnOrderState::Replacing;
        }
    }

    pub fn apply_response(&mut self, report: &OrderReport) {
        if self.is_terminal() {
            return;
        }
        self.order_id = Some(report.order_id);
        self.absorb(
            report.executed_qty,
            report.cummulative_quote_qty,
            report.transact_time.unwrap_or(0),
        );
        for fill in &report.fills {
            self.trade_ids.insert(fill.trade_id);
        }
        self.settle(&report.status);
    }

    pub fn apply_ack(&mut self, ack: &OrderAck) {
        if self.is_terminal() {
            return;
        }
        self.order_id = Some(ack.order_id);
        self.last_event_time = self.last_event_time.max(ack.transact_time.unwrap_or(0));
    }

    pub fn apply_answer(&mut self, answer: &OrderAnswer) {
        match answer {
            OrderAnswer::Ack(ack) => self.apply_ack(ack),
            OrderAnswer::Report(report) => self.apply_response(report),
        }
    }

    pub fn apply_report(&mut self, report: &ExecutionReport) -> bool {
        if report.client_order_id != self.client_order_id
            && report.orig_client_order_id.as_deref()
                != Some(self.client_order_id.as_str())
        {
            return false;
        }
        if self.is_terminal() {
            return true;
        }
        self.order_id = Some(report.order_id);
        if let Some(trade_id) = report.trade_id
            && report.execution_type == ExecutionType::Trade
        {
            self.trade_ids.insert(trade_id);
        }
        if report.execution_type == ExecutionType::Rejected {
            self.reject_reason = Some(report.reject_reason.clone());
        }
        self.absorb(
            report.cumulative_qty,
            report.cumulative_quote,
            report.event_time,
        );
        self.settle(&report.status);
        true
    }

    pub fn resolve(&mut self, found: Option<&OrderReport>) {
        match found {
            Some(report) => {
                if self.state == OwnOrderState::Unknown {
                    self.state = OwnOrderState::Sent;
                }
                self.apply_response(report);
            }
            None => {
                if self.state == OwnOrderState::Unknown {
                    self.state = OwnOrderState::Intended;
                }
            }
        }
    }

    pub fn apply_replace(
        &mut self,
        outcome: &CancelReplaceOutcome,
        new_client_order_id: &str,
    ) -> Option<OwnOrder> {
        match &outcome.cancel {
            HalfOutcome::Success(report) => {
                if self.state == OwnOrderState::Replacing {
                    self.state = OwnOrderState::Resting;
                }
                self.apply_response(report);
            }
            HalfOutcome::Failure(_) | HalfOutcome::NotAttempted => {
                if self.state == OwnOrderState::Replacing {
                    self.state = OwnOrderState::Resting;
                }
            }
        }
        match &outcome.new_order {
            HalfOutcome::Success(answer) => {
                let mut replacement =
                    OwnOrder::intended(self.intent.clone(), new_client_order_id);
                replacement.state = OwnOrderState::Sent;
                replacement.apply_answer(answer);
                Some(replacement)
            }
            _ => None,
        }
    }

    fn absorb(
        &mut self,
        cumulative_qty: Decimal,
        cumulative_quote: Decimal,
        event_time: u64,
    ) {
        if cumulative_qty >= self.filled_qty {
            self.filled_qty = cumulative_qty;
            self.cumulative_quote = cumulative_quote.max(self.cumulative_quote);
        }
        self.last_event_time = self.last_event_time.max(event_time);
    }

    fn settle(&mut self, status: &OrderStatus) {
        self.status = Some(status.clone());
        if status.is_terminal() {
            self.state = OwnOrderState::Done;
        } else if status.is_working() && self.state != OwnOrderState::Replacing {
            self.state = OwnOrderState::Resting;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountStateKind {
    Unknown,
    Snapshotted,
    Live,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceDrift {
    pub asset: String,
    pub derived: AssetBalance,
    pub observed: AssetBalance,
    pub difference: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Consistency {
    pub comparable: bool,
    pub snapshot_time: Option<u64>,
    pub derived_time: u64,
    pub compared: usize,
    pub skipped: Vec<String>,
    pub drifts: Vec<BalanceDrift>,
    pub incident: bool,
}

impl Consistency {
    fn not_comparable(snapshot_time: Option<u64>, derived_time: u64) -> Self {
        Self {
            comparable: false,
            snapshot_time,
            derived_time,
            compared: 0,
            skipped: Vec::new(),
            drifts: Vec::new(),
            incident: false,
        }
    }

    pub fn is_consistent(&self) -> bool {
        self.comparable && self.drifts.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountState {
    pub kind: AccountStateKind,
    pub balances: BTreeMap<String, AssetBalance>,
    pub snapshot_time: Option<u64>,
    pub last_event_time: u64,
    pub last_update_time: u64,
    pub dirty_assets: BTreeSet<String>,
    pub maker_commission: Option<Decimal>,
    pub taker_commission: Option<Decimal>,
    pub incidents: u64,
}

impl Default for AccountState {
    fn default() -> Self {
        Self {
            kind: AccountStateKind::Unknown,
            balances: BTreeMap::new(),
            snapshot_time: None,
            last_event_time: 0,
            last_update_time: 0,
            dirty_assets: BTreeSet::new(),
            maker_commission: None,
            taker_commission: None,
            incidents: 0,
        }
    }
}

fn zero_balance(asset: &str) -> AssetBalance {
    AssetBalance {
        asset: asset.to_string(),
        free: Decimal::ZERO,
        locked: Decimal::ZERO,
    }
}

impl AccountState {
    pub fn apply_snapshot(&mut self, snapshot: &AccountSnapshot, subscribed: bool) {
        self.balances = snapshot
            .balances
            .iter()
            .map(|b| {
                (
                    b.asset.clone(),
                    AssetBalance {
                        asset: b.asset.clone(),
                        free: b.free,
                        locked: b.locked,
                    },
                )
            })
            .collect();
        self.snapshot_time = snapshot.update_time;
        self.last_update_time = snapshot.update_time.unwrap_or(0);
        self.maker_commission = snapshot.maker_commission.or(self.maker_commission);
        self.taker_commission = snapshot.taker_commission.or(self.taker_commission);
        self.dirty_assets.clear();
        self.kind = if subscribed {
            AccountStateKind::Live
        } else {
            AccountStateKind::Snapshotted
        };
    }

    pub fn apply_event(&mut self, event: &AccountEvent) {
        match event {
            AccountEvent::Position(position) => {
                if self.kind != AccountStateKind::Live {
                    return;
                }
                if let Some(snapshot_time) = self.snapshot_time
                    && position.update_time < snapshot_time
                {
                    return;
                }
                for balance in &position.balances {
                    self.balances.insert(balance.asset.clone(), balance.clone());
                    self.dirty_assets.remove(&balance.asset);
                }
                self.last_event_time = self.last_event_time.max(position.event_time);
                self.last_update_time = self.last_update_time.max(position.update_time);
            }
            AccountEvent::BalanceDelta(delta) | AccountEvent::ExternalLock(delta) => {
                if self.kind == AccountStateKind::Live {
                    self.dirty_assets.insert(delta.asset.clone());
                    self.last_event_time = self.last_event_time.max(delta.event_time);
                }
            }
            AccountEvent::StreamTerminated { .. }
            | AccountEvent::ListenKeyExpired { .. } => {
                self.mark_stale();
            }
            AccountEvent::Execution(_)
            | AccountEvent::ListStatus(_)
            | AccountEvent::Other(_) => {}
        }
    }

    pub fn mark_stale(&mut self) {
        if matches!(
            self.kind,
            AccountStateKind::Live | AccountStateKind::Snapshotted
        ) {
            self.kind = AccountStateKind::Stale;
        }
    }

    pub fn apply_session_state(&mut self, state: SessionState) -> bool {
        if state == SessionState::Subscribed {
            return false;
        }
        let before = self.kind;
        self.mark_stale();
        before != self.kind
    }

    pub fn balance(&self, asset: &str) -> Option<&AssetBalance> {
        self.balances.get(asset)
    }

    pub fn trusted_balance(&self, asset: &str) -> Option<&AssetBalance> {
        if self.kind != AccountStateKind::Live || self.dirty_assets.contains(asset) {
            return None;
        }
        self.balances.get(asset)
    }

    pub fn within_residual(&self, asset: &str, bound: Decimal) -> Option<bool> {
        let balance = self.trusted_balance(asset)?;
        Some(balance.locked.is_zero() && balance.free + balance.locked <= bound)
    }

    pub fn check_consistency(
        &mut self,
        fresh: &AccountSnapshot,
        bound_for: impl Fn(&str) -> Decimal,
    ) -> Consistency {
        let comparable = self.kind == AccountStateKind::Live
            && fresh
                .update_time
                .is_none_or(|taken| taken >= self.last_update_time);
        if !comparable {
            return Consistency::not_comparable(fresh.update_time, self.last_update_time);
        }
        let assets: BTreeSet<String> = self
            .balances
            .keys()
            .cloned()
            .chain(fresh.balances.iter().map(|b| b.asset.clone()))
            .collect();
        let mut skipped = Vec::new();
        let mut drifts = Vec::new();
        let mut compared = 0;
        for asset in assets {
            if self.dirty_assets.contains(&asset) {
                skipped.push(asset);
                continue;
            }
            let derived = self
                .balances
                .get(&asset)
                .cloned()
                .unwrap_or_else(|| zero_balance(&asset));
            let observed = fresh
                .balance(&asset)
                .map(|b| AssetBalance {
                    asset: b.asset.clone(),
                    free: b.free,
                    locked: b.locked,
                })
                .unwrap_or_else(|| zero_balance(&asset));
            compared += 1;
            let difference = (derived.free - observed.free).abs()
                + (derived.locked - observed.locked).abs();
            if difference > bound_for(&asset) {
                drifts.push(BalanceDrift {
                    asset,
                    derived,
                    observed,
                    difference,
                });
            }
        }
        let incident = !drifts.is_empty();
        if incident {
            self.incidents += 1;
            self.kind = AccountStateKind::Stale;
        }
        Consistency {
            comparable: true,
            snapshot_time: fresh.update_time,
            derived_time: self.last_update_time,
            compared,
            skipped,
            drifts,
            incident,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::private::request::{Balance, TimeInForce};
    use serde_json::json;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn report_json(
        x: &str,
        status: &str,
        l: &str,
        z: &str,
        last_price: &str,
        trade_id: i64,
        event_time: u64,
    ) -> Value {
        json!({
            "e": "executionReport", "E": event_time, "s": "ETHBTC", "c": "mUvoqJxFIILMdfAW5iGSOW",
            "S": "BUY", "o": "LIMIT", "f": "GTC", "q": "1.00000000", "p": "0.10264410", "P": "0.00000000",
            "F": "0.00000000", "g": -1, "C": "", "x": x, "X": status, "r": "NONE", "i": 4293153,
            "l": l, "z": z, "L": last_price, "n": "0", "N": null, "T": event_time - 1, "t": trade_id,
            "I": 8641984, "w": true, "m": false, "M": false, "O": 1499405658657u64,
            "Z": "0.00000000", "Y": "0.00000000", "Q": "0.00000000", "W": 1499405658657u64, "V": "NONE"
        })
    }

    #[test]
    fn the_documented_execution_report_parses() {
        let event = AccountEvent::parse_value(&report_json(
            "NEW",
            "NEW",
            "0.00000000",
            "0.00000000",
            "0.00000000",
            -1,
            1499405658658,
        ))
        .unwrap();
        let AccountEvent::Execution(report) = event else {
            panic!("expected an execution report");
        };
        assert_eq!(report.symbol, "ETHBTC");
        assert_eq!(report.client_order_id, "mUvoqJxFIILMdfAW5iGSOW");
        assert_eq!(report.orig_client_order_id, None);
        assert_eq!(report.side, Some(Side::Buy));
        assert_eq!(report.execution_type, ExecutionType::New);
        assert_eq!(report.status, OrderStatus::New);
        assert_eq!(report.order_id, 4293153);
        assert_eq!(report.trade_id, None);
        assert!(report.working && !report.maker);
        assert_eq!(report.price, d("0.1026441"));
        assert_eq!(report.average_price(), None);
    }

    #[test]
    fn position_delta_and_termination_events_parse() {
        let position = AccountEvent::parse_value(&json!({
            "e": "outboundAccountPosition", "E": 1564034571105u64, "u": 1564034571073u64,
            "B": [{"a": "ETH", "f": "10000.000000", "l": "0.000000"}]
        }))
        .unwrap();
        let AccountEvent::Position(position) = position else {
            panic!("expected a position");
        };
        assert_eq!(position.update_time, 1564034571073);
        assert_eq!(position.balances[0].free, d("10000"));

        let delta = AccountEvent::parse_value(&json!({
            "e": "balanceUpdate", "E": 1573200697110u64, "a": "BTC", "d": "100.00000000", "T": 1573200697068u64
        }))
        .unwrap();
        assert!(
            matches!(delta, AccountEvent::BalanceDelta(ref b) if b.delta == d("100"))
        );

        let no_delta = AccountEvent::parse_value(&json!({
            "e": "balanceUpdate", "E": 1573200697110u64, "a": "BTC", "T": 1573200697068u64
        }))
        .unwrap_err();
        assert_eq!(no_delta.0, "d");

        let full = report_json("NEW", "NEW", "0", "0", "0.10264410", -1, 10);
        let AccountEvent::Execution(report) = AccountEvent::parse_value(&full).unwrap()
        else {
            panic!("expected an execution report");
        };
        assert_eq!(report.commission, Some(d("0")));
        assert_eq!(report.stop_price, Some(d("0")));
        let mut bare = full.clone();
        bare.as_object_mut().unwrap().remove("n");
        bare.as_object_mut().unwrap().remove("P");
        let AccountEvent::Execution(report) = AccountEvent::parse_value(&bare).unwrap()
        else {
            panic!("expected an execution report");
        };
        assert_eq!((report.commission, report.stop_price), (None, None));
        for key in ["q", "p", "l", "z", "L", "Z", "Y"] {
            let mut broken = full.clone();
            broken.as_object_mut().unwrap().remove(key);
            assert_eq!(AccountEvent::parse_value(&broken).unwrap_err().0, key);
        }

        let ended = AccountEvent::parse_value(
            &json!({"e": "eventStreamTerminated", "E": 1728973001334u64}),
        )
        .unwrap();
        assert_eq!(
            ended,
            AccountEvent::StreamTerminated {
                event_time: 1728973001334
            }
        );
        assert!(matches!(
            AccountEvent::parse_value(&json!({"e": "somethingNew", "E": 1})).unwrap(),
            AccountEvent::Other(_)
        ));
        assert!(AccountEvent::parse_value(&json!({"E": 1})).is_err());
    }

    fn intent() -> NewOrder {
        NewOrder::limit(
            "ETHBTC",
            Side::Buy,
            d("1"),
            d("0.1026441"),
            TimeInForce::Gtc,
        )
        .with_client_order_id("mUvoqJxFIILMdfAW5iGSOW")
    }

    fn execution(
        x: &str,
        status: &str,
        l: &str,
        z: &str,
        trade_id: i64,
        event_time: u64,
    ) -> ExecutionReport {
        let AccountEvent::Execution(report) = AccountEvent::parse_value(&report_json(
            x,
            status,
            l,
            z,
            "0.10264410",
            trade_id,
            event_time,
        ))
        .unwrap() else {
            panic!("expected an execution report");
        };
        report
    }

    #[test]
    fn an_own_order_walks_from_intent_to_done_with_monotone_fills() {
        let mut order = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        assert_eq!(order.state, OwnOrderState::Intended);
        order.mark_sent();
        assert_eq!(order.state, OwnOrderState::Sent);

        assert!(order.apply_report(&execution("NEW", "NEW", "0", "0", -1, 10)));
        assert_eq!(order.state, OwnOrderState::Resting);
        assert_eq!(order.order_id, Some(4293153));

        assert!(order.apply_report(&execution(
            "TRADE",
            "PARTIALLY_FILLED",
            "0.4",
            "0.4",
            100,
            20
        )));
        assert_eq!(order.filled_qty, d("0.4"));
        assert!(order.trade_ids.contains(&100));

        assert!(order.apply_report(&execution(
            "TRADE",
            "PARTIALLY_FILLED",
            "0.2",
            "0.2",
            99,
            15
        )));
        assert_eq!(
            order.filled_qty,
            d("0.4"),
            "a stale report never lowers the fill"
        );
        assert_eq!(order.last_event_time, 20);

        assert!(order.apply_report(&execution("TRADE", "FILLED", "0.6", "1", 101, 30)));
        assert_eq!(order.state, OwnOrderState::Done);
        assert!(order.is_terminal());
        assert_eq!(order.trade_ids.len(), 3);

        assert!(order.apply_report(&execution("CANCELED", "CANCELED", "0", "1", -1, 40)));
        assert_eq!(
            order.status,
            Some(OrderStatus::Filled),
            "terminal states absorb"
        );

        let mut other = execution("NEW", "NEW", "0", "0", -1, 1);
        other.client_order_id = "someone-else".into();
        assert!(!order.apply_report(&other));
    }

    #[test]
    fn an_unknown_outcome_resolves_by_query_or_returns_to_intent() {
        let mut order = OwnOrder::intended(intent(), "c-1");
        order.mark_sent();
        order.mark_unknown();
        assert_eq!(order.state, OwnOrderState::Unknown);
        order.resolve(None);
        assert_eq!(order.state, OwnOrderState::Intended);

        order.mark_sent();
        order.mark_unknown();
        let found = OrderReport::parse(&json!({
            "symbol": "ETHBTC", "orderId": 7, "clientOrderId": "c-1", "status": "PARTIALLY_FILLED",
            "executedQty": "0.25", "cummulativeQuoteQty": "0.025", "price": "0.1", "origQty": "1"
        }))
        .unwrap();
        order.resolve(Some(&found));
        assert_eq!(order.state, OwnOrderState::Resting);
        assert_eq!(order.order_id, Some(7));
        assert_eq!(order.filled_qty, d("0.25"));
        assert_eq!(order.average_price(), Some(d("0.1")));
    }

    fn answer_json(order_id: u64, client_order_id: &str, status: &str) -> Value {
        json!({
            "symbol": "ETHBTC", "orderId": order_id, "orderListId": -1,
            "clientOrderId": client_order_id, "transactTime": 12, "price": "0.10264410",
            "origQty": "1.00000000", "executedQty": "0.00000000",
            "cummulativeQuoteQty": "0.00000000", "status": status
        })
    }

    fn ack_json(order_id: u64, client_order_id: &str) -> Value {
        json!({
            "symbol": "ETHBTC", "orderId": order_id, "orderListId": -1,
            "clientOrderId": client_order_id, "transactTime": 12
        })
    }

    #[test]
    fn an_own_order_writes_its_id_into_its_intent() {
        let bare = NewOrder::limit(
            "ETHBTC",
            Side::Buy,
            d("1"),
            d("0.1026441"),
            TimeInForce::Gtc,
        );
        assert!(bare.require_client_order_id().is_err());
        let order = OwnOrder::intended(bare, "c-9");
        assert_eq!(order.client_order_id, "c-9");
        assert_eq!(order.intent.require_client_order_id(), Ok("c-9"));
        assert_eq!(order.intent.params().unwrap()["newClientOrderId"], "c-9");

        let renamed = OwnOrder::intended(intent(), "c-10");
        assert_eq!(renamed.intent.client_order_id.as_deref(), Some("c-10"));
    }

    #[test]
    fn an_acknowledged_order_keeps_its_ids_and_waits_for_its_execution_report() {
        let acked =
            OrderAnswer::parse(&ack_json(4293153, "mUvoqJxFIILMdfAW5iGSOW")).unwrap();
        assert!(matches!(acked, OrderAnswer::Ack(_)));

        let mut order = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        order.mark_sent();
        order.apply_answer(&acked);
        assert_eq!(order.state, OwnOrderState::Sent);
        assert_eq!(order.order_id, Some(4293153));
        assert_eq!(order.status, None);
        assert_eq!(order.filled_qty, Decimal::ZERO);
        assert_eq!(order.last_event_time, 12);
        assert!(order.apply_report(&execution("NEW", "NEW", "0", "0", -1, 20)));
        assert_eq!(order.state, OwnOrderState::Resting);
        assert_eq!(order.status, Some(OrderStatus::New));

        let mut event_first = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        event_first.mark_sent();
        assert!(event_first.apply_report(&execution("NEW", "NEW", "0", "0", -1, 20)));
        event_first.apply_answer(&acked);
        assert_eq!(event_first.state, OwnOrderState::Resting);
        assert_eq!(event_first.last_event_time, 20);

        let mut expired = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        expired.mark_sent();
        assert!(expired.apply_report(&execution("EXPIRED", "EXPIRED", "0", "0", -1, 20)));
        expired.order_id = None;
        expired.apply_answer(&acked);
        assert_eq!(expired.state, OwnOrderState::Done);
        assert_eq!(expired.order_id, None, "terminal states absorb");

        let reported = OrderAnswer::parse(&answer_json(7, "c-1", "NEW")).unwrap();
        let mut full = OwnOrder::intended(intent(), "c-1");
        full.mark_sent();
        full.apply_answer(&reported);
        assert_eq!(full.state, OwnOrderState::Resting);
        assert_eq!(full.order_id, Some(7));
    }

    #[test]
    fn a_cancel_replace_closes_the_old_instance_and_opens_the_new_one_only_on_success() {
        let mut order = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        order.mark_sent();
        order.apply_report(&execution("NEW", "NEW", "0", "0", -1, 10));
        order.mark_replacing();
        assert_eq!(order.state, OwnOrderState::Replacing);

        let both = CancelReplaceOutcome::parse(
            200,
            &json!({
                "cancelResult": "SUCCESS",
                "newOrderResult": "SUCCESS",
                "cancelResponse": answer_json(4293153, "c-1", "CANCELED"),
                "newOrderResponse": answer_json(8, "c-2", "NEW")
            }),
        )
        .unwrap();
        let replacement = order.apply_replace(&both, "c-2").expect("new instance");
        assert_eq!(order.state, OwnOrderState::Done);
        assert_eq!(replacement.state, OwnOrderState::Resting);
        assert_eq!(replacement.order_id, Some(8));
        assert_eq!(replacement.client_order_id, "c-2");
        assert_eq!(replacement.intent.client_order_id.as_deref(), Some("c-2"));

        let mut acked = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        acked.mark_sent();
        acked.apply_report(&execution("NEW", "NEW", "0", "0", -1, 10));
        acked.mark_replacing();
        let with_ack = CancelReplaceOutcome::parse(
            200,
            &json!({
                "cancelResult": "SUCCESS",
                "newOrderResult": "SUCCESS",
                "cancelResponse": answer_json(4293153, "c-1", "CANCELED"),
                "newOrderResponse": ack_json(9, "c-3")
            }),
        )
        .unwrap();
        let waiting = acked.apply_replace(&with_ack, "c-3").expect("new instance");
        assert_eq!(acked.state, OwnOrderState::Done);
        assert_eq!(waiting.state, OwnOrderState::Sent);
        assert_eq!(waiting.order_id, Some(9));
        assert_eq!(waiting.status, None);

        let mut second = OwnOrder::intended(intent(), "mUvoqJxFIILMdfAW5iGSOW");
        second.mark_sent();
        second.apply_report(&execution("NEW", "NEW", "0", "0", -1, 10));
        second.mark_replacing();
        let failed = CancelReplaceOutcome::parse(
            409,
            &json!({
                "cancelResult": "FAILURE",
                "newOrderResult": "NOT_ATTEMPTED",
                "cancelResponse": {"code": -2011, "msg": "Unknown order sent."},
                "newOrderResponse": null
            }),
        )
        .unwrap();
        assert!(second.apply_replace(&failed, "c-4").is_none());
        assert_eq!(second.state, OwnOrderState::Resting);
    }

    fn snapshot(update_time: u64) -> AccountSnapshot {
        AccountSnapshot {
            balances: vec![
                Balance {
                    asset: "BTC".into(),
                    free: d("1"),
                    locked: d("0"),
                },
                Balance {
                    asset: "USDT".into(),
                    free: d("100"),
                    locked: d("0"),
                },
            ],
            maker_commission: Some(d("0.001")),
            taker_commission: Some(d("0.001")),
            can_trade: true,
            permissions: vec!["SPOT".into()],
            uid: Some(1),
            update_time: Some(update_time),
        }
    }

    fn position(update_time: u64, asset: &str, free: &str, locked: &str) -> AccountEvent {
        AccountEvent::Position(AccountPosition {
            event_time: update_time + 1,
            update_time,
            balances: vec![AssetBalance {
                asset: asset.into(),
                free: d(free),
                locked: d(locked),
            }],
        })
    }

    #[test]
    fn account_state_trusts_balances_only_live_and_after_the_snapshot() {
        let mut account = AccountState::default();
        assert_eq!(account.kind, AccountStateKind::Unknown);
        account.apply_snapshot(&snapshot(1000), false);
        assert_eq!(account.kind, AccountStateKind::Snapshotted);
        assert_eq!(account.trusted_balance("BTC"), None);

        account.apply_event(&position(1500, "BTC", "0.5", "0.5"));
        assert_eq!(
            account.balance("BTC").unwrap().free,
            d("1"),
            "events are ignored before Live"
        );

        account.apply_snapshot(&snapshot(1000), true);
        assert_eq!(account.kind, AccountStateKind::Live);
        account.apply_event(&position(900, "BTC", "9", "9"));
        assert_eq!(
            account.balance("BTC").unwrap().free,
            d("1"),
            "older than the snapshot"
        );
        account.apply_event(&position(1500, "BTC", "0.5", "0.5"));
        assert_eq!(account.trusted_balance("BTC").unwrap().locked, d("0.5"));

        account.apply_event(&AccountEvent::BalanceDelta(BalanceDelta {
            event_time: 1600,
            asset: "USDT".into(),
            delta: d("10"),
            clear_time: 1600,
        }));
        assert_eq!(
            account.trusted_balance("USDT"),
            None,
            "a delta alone is not trusted"
        );
        assert_eq!(account.balance("USDT").unwrap().free, d("100"));
        account.apply_event(&position(1700, "USDT", "110", "0"));
        assert_eq!(account.trusted_balance("USDT").unwrap().free, d("110"));

        assert_eq!(account.within_residual("BTC", d("0.001")), Some(false));
        account.apply_event(&position(1800, "BTC", "0.0005", "0"));
        assert_eq!(account.within_residual("BTC", d("0.001")), Some(true));

        account.apply_event(&AccountEvent::StreamTerminated { event_time: 1900 });
        assert_eq!(account.kind, AccountStateKind::Stale);
        assert_eq!(account.trusted_balance("BTC"), None);
        assert_eq!(account.within_residual("BTC", d("0.001")), None);
    }

    #[test]
    fn a_session_leaving_subscribed_marks_the_account_stale() {
        let mut account = AccountState::default();
        assert!(!account.apply_session_state(SessionState::Disconnected));
        assert_eq!(account.kind, AccountStateKind::Unknown);

        account.apply_snapshot(&snapshot(1000), true);
        assert!(!account.apply_session_state(SessionState::Subscribed));
        assert_eq!(account.kind, AccountStateKind::Live);

        assert!(account.apply_session_state(SessionState::LoggedOn));
        assert_eq!(account.kind, AccountStateKind::Stale);
        assert_eq!(account.trusted_balance("BTC"), None);
        assert!(!account.apply_session_state(SessionState::Disconnected));

        account.apply_snapshot(&snapshot(2000), true);
        assert_eq!(account.trusted_balance("BTC").unwrap().free, d("1"));
    }

    #[test]
    fn a_consistent_snapshot_measures_clean_and_leaves_the_state_live() {
        let mut account = AccountState::default();
        assert!(
            !account
                .check_consistency(&snapshot(1000), |_| Decimal::ZERO)
                .comparable,
            "an unknown state is not comparable"
        );
        account.apply_snapshot(&snapshot(1000), true);
        account.apply_event(&position(1500, "BTC", "0.5", "0.5"));

        let older = account.check_consistency(&snapshot(1200), |_| Decimal::ZERO);
        assert!(
            !older.comparable,
            "a snapshot older than the last event is not compared"
        );
        assert_eq!(account.incidents, 0);
        assert_eq!(account.kind, AccountStateKind::Live);

        let mut fresh = snapshot(1500);
        fresh.balances[0].free = d("0.5");
        fresh.balances[0].locked = d("0.5");
        let clean = account.check_consistency(&fresh, |_| Decimal::ZERO);
        assert!(
            clean.is_consistent(),
            "the push time E 1501 runs ahead of the update time u 1500: {clean:?}"
        );
        assert_eq!(clean.snapshot_time, Some(1500));
        assert_eq!(clean.derived_time, 1500);
        assert_eq!(clean.compared, 2);
        assert!(clean.skipped.is_empty());
        assert!(!clean.incident);
        assert_eq!(account.kind, AccountStateKind::Live);
        assert_eq!(account.incidents, 0);
    }

    #[test]
    fn a_drift_beyond_the_bound_is_a_counted_incident_that_forces_stale() {
        let mut account = AccountState::default();
        account.apply_snapshot(&snapshot(1000), true);

        let mut fresh = snapshot(2000);
        fresh.balances[1].free = d("99.9");
        let measured = account.check_consistency(&fresh, |_| Decimal::ZERO);
        assert!(measured.comparable && measured.incident, "{measured:?}");
        assert_eq!(measured.drifts.len(), 1);
        let drift = &measured.drifts[0];
        assert_eq!(drift.asset, "USDT");
        assert_eq!(drift.derived.free, d("100"));
        assert_eq!(drift.observed.free, d("99.9"));
        assert_eq!(drift.difference, d("0.1"));
        assert_eq!(account.kind, AccountStateKind::Stale);
        assert_eq!(account.incidents, 1);
        assert_eq!(
            account.balance("USDT").unwrap().free,
            d("100"),
            "no silent correction"
        );
        assert_eq!(account.trusted_balance("USDT"), None);

        account.apply_snapshot(&fresh, true);
        assert_eq!(account.kind, AccountStateKind::Live);
        assert_eq!(account.trusted_balance("USDT").unwrap().free, d("99.9"));
        assert_eq!(account.incidents, 1, "the count survives the recovery");
    }

    #[test]
    fn a_drift_within_the_bound_a_dirty_asset_and_an_omitted_zero_are_not_incidents() {
        let mut account = AccountState::default();
        account.apply_snapshot(&snapshot(1000), true);
        account.apply_event(&AccountEvent::BalanceDelta(BalanceDelta {
            event_time: 1100,
            asset: "BTC".into(),
            delta: d("0.2"),
            clear_time: 1100,
        }));
        account.apply_event(&position(1200, "ETH", "0", "0"));

        let mut fresh = snapshot(2000);
        fresh.balances[1].free = d("100.05");
        let measured = account.check_consistency(&fresh, |asset| {
            if asset == "USDT" {
                d("0.1")
            } else {
                Decimal::ZERO
            }
        });
        assert!(measured.comparable, "{measured:?}");
        assert!(!measured.incident, "{measured:?}");
        assert_eq!(measured.skipped, vec!["BTC".to_string()]);
        assert_eq!(
            measured.compared, 2,
            "USDT and the zero ETH the snapshot omits"
        );
        assert_eq!(account.kind, AccountStateKind::Live);
        assert_eq!(account.incidents, 0);
    }
}
