use std::collections::HashMap;

use super::lists::OrderListReport;
use super::request::OrderAnswer;
use super::status::{AccountEvent, ExecutionReport, OwnOrder};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnOrders {
    orders: Vec<OwnOrder>,
    index: HashMap<String, usize>,
}

impl OwnOrders {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_orders(orders: impl IntoIterator<Item = OwnOrder>) -> Self {
        let mut own = Self::default();
        for order in orders {
            own.insert(order);
        }
        own
    }

    pub fn len(&self) -> usize {
        self.orders.len()
    }

    pub fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    pub fn as_slice(&self) -> &[OwnOrder] {
        &self.orders
    }

    pub fn as_mut_slice(&mut self) -> &mut [OwnOrder] {
        &mut self.orders
    }

    pub fn into_orders(self) -> Vec<OwnOrder> {
        self.orders
    }

    pub fn iter(&self) -> impl Iterator<Item = &OwnOrder> {
        self.orders.iter()
    }

    pub fn open(&self) -> impl Iterator<Item = &OwnOrder> {
        self.orders.iter().filter(|order| !order.is_terminal())
    }

    pub fn open_on(&self, symbol: &str) -> usize {
        self.open()
            .filter(|order| order.intent.symbol == symbol)
            .count()
    }

    pub fn get(&self, client_order_id: &str) -> Option<&OwnOrder> {
        self.index
            .get(client_order_id)
            .and_then(|at| self.orders.get(*at))
    }

    pub fn get_mut(&mut self, client_order_id: &str) -> Option<&mut OwnOrder> {
        let at = *self.index.get(client_order_id)?;
        self.orders.get_mut(at)
    }

    pub fn insert(&mut self, order: OwnOrder) -> Option<OwnOrder> {
        match self.index.get(&order.client_order_id).copied() {
            Some(at) => self
                .orders
                .get_mut(at)
                .map(|slot| std::mem::replace(slot, order)),
            None => {
                self.index
                    .insert(order.client_order_id.clone(), self.orders.len());
                self.orders.push(order);
                None
            }
        }
    }

    pub fn apply_answer(&mut self, answer: &OrderAnswer) -> bool {
        match self.get_mut(answer.client_order_id()) {
            Some(order) => {
                order.apply_answer(answer);
                true
            }
            None => false,
        }
    }

    pub fn apply_list(&mut self, report: &OrderListReport) -> usize {
        report
            .order_reports
            .iter()
            .filter(|answer| self.apply_answer(answer))
            .count()
    }

    pub fn apply_report(&mut self, report: &ExecutionReport) -> Option<&OwnOrder> {
        let at = self
            .index
            .get(&report.client_order_id)
            .or_else(|| {
                report
                    .orig_client_order_id
                    .as_ref()
                    .and_then(|id| self.index.get(id))
            })
            .copied()?;
        let order = self.orders.get_mut(at)?;
        if order.apply_report(report) {
            Some(order)
        } else {
            None
        }
    }

    pub fn apply_event(&mut self, event: &AccountEvent) -> Option<&OwnOrder> {
        match event {
            AccountEvent::Execution(report) => self.apply_report(report),
            _ => None,
        }
    }

    pub fn remove_done(&mut self) -> Vec<OwnOrder> {
        let (done, kept): (Vec<OwnOrder>, Vec<OwnOrder>) =
            std::mem::take(&mut self.orders)
                .into_iter()
                .partition(OwnOrder::is_terminal);
        self.orders = kept;
        self.index = self
            .orders
            .iter()
            .enumerate()
            .map(|(at, order)| (order.client_order_id.clone(), at))
            .collect();
        done
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use rust_decimal::Decimal;
    use serde_json::{Value, json};

    use crate::framework::private::request::{NewOrder, Side, TimeInForce};
    use crate::framework::private::status::OwnOrderState;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn sent(id: &str, symbol: &str) -> OwnOrder {
        let intent =
            NewOrder::limit(symbol, Side::Buy, d("1"), d("100"), TimeInForce::Gtc);
        let mut order = OwnOrder::intended(intent, id);
        order.mark_sent();
        order
    }

    fn execution(
        client: &str,
        original: &str,
        kind: &str,
        status: &str,
        order_id: u64,
        cumulative: &str,
    ) -> AccountEvent {
        AccountEvent::parse_value(&json!({
            "e": "executionReport", "E": 1_700_000_000_500u64, "s": "BTCUSDT",
            "c": client, "C": original, "S": "BUY", "o": "LIMIT", "f": "GTC",
            "q": "1", "p": "100", "P": "0", "x": kind, "X": status, "r": "NONE",
            "i": order_id, "l": "0", "z": cumulative, "L": "0", "n": "0",
            "T": 1_700_000_000_400u64, "t": -1, "w": true, "m": false,
            "Z": "0", "Y": "0"
        }))
        .unwrap()
    }

    fn answer(id: &str, order_id: u64, status: &str) -> Value {
        json!({
            "symbol": "BTCUSDT", "orderId": order_id, "orderListId": -1,
            "clientOrderId": id, "transactTime": 1_700_000_000_100u64,
            "price": "100", "origQty": "1", "executedQty": "0",
            "cummulativeQuoteQty": "0", "status": status, "type": "LIMIT", "side": "BUY"
        })
    }

    #[test]
    fn a_report_reaches_its_order_by_either_client_id() {
        let mut own =
            OwnOrders::from_orders([sent("a", "BTCUSDT"), sent("b", "BTCUSDT")]);
        assert_eq!(own.len(), 2);
        let touched = own
            .apply_event(&execution("b", "", "NEW", "NEW", 11, "0"))
            .unwrap();
        assert_eq!(touched.client_order_id, "b");
        assert_eq!(own.get("b").unwrap().state, OwnOrderState::Resting);
        assert_eq!(own.get("a").unwrap().state, OwnOrderState::Sent);

        let canceled = own
            .apply_event(&execution("cancel1", "b", "CANCELED", "CANCELED", 11, "0"))
            .unwrap();
        assert!(canceled.is_terminal());
        assert!(
            own.apply_event(&execution("zz", "", "NEW", "NEW", 12, "0"))
                .is_none()
        );
        assert!(
            own.apply_event(&AccountEvent::StreamTerminated { event_time: 1 })
                .is_none()
        );
        assert_eq!(own.open().count(), 1);
        assert_eq!(own.open_on("BTCUSDT"), 1);
        assert_eq!(own.open_on("ETHUSDT"), 0);
    }

    #[test]
    fn answers_and_list_reports_are_applied_by_client_id() {
        let mut own = OwnOrders::new();
        assert!(own.is_empty());
        assert!(own.insert(sent("a", "BTCUSDT")).is_none());
        assert!(own.insert(sent("b", "BTCUSDT")).is_none());
        let reply = OrderAnswer::parse(&answer("a", 5, "NEW")).unwrap();
        assert!(own.apply_answer(&reply));
        assert_eq!(own.get("a").unwrap().order_id, Some(5));
        let stranger = OrderAnswer::parse(&answer("q", 6, "NEW")).unwrap();
        assert!(!own.apply_answer(&stranger));

        let list = OrderListReport::parse(&json!({
            "orderListId": 2, "contingencyType": "OTO", "listStatusType": "EXEC_STARTED",
            "listOrderStatus": "EXECUTING", "listClientOrderId": "l1",
            "transactionTime": 1, "symbol": "BTCUSDT",
            "orders": [
                {"symbol": "BTCUSDT", "orderId": 5, "clientOrderId": "a"},
                {"symbol": "BTCUSDT", "orderId": 6, "clientOrderId": "b"},
                {"symbol": "BTCUSDT", "orderId": 7, "clientOrderId": "c"}
            ],
            "orderReports": [
                answer("a", 5, "NEW"),
                answer("b", 6, "PENDING_NEW"),
                answer("c", 7, "PENDING_NEW")
            ]
        }))
        .unwrap();
        assert_eq!(own.apply_list(&list), 2);
        assert_eq!(own.get("b").unwrap().order_id, Some(6));
        assert_eq!(own.get("b").unwrap().state, OwnOrderState::Sent);
    }

    #[test]
    fn an_insert_replaces_the_same_id_and_done_orders_are_removed() {
        let mut own = OwnOrders::from_orders([
            sent("a", "BTCUSDT"),
            sent("b", "ETHUSDT"),
            sent("c", "BTCUSDT"),
        ]);
        let replaced = own.insert(OwnOrder::intended(
            NewOrder::limit("BTCUSDT", Side::Sell, d("2"), d("101"), TimeInForce::Gtc),
            "a",
        ));
        assert_eq!(replaced.unwrap().state, OwnOrderState::Sent);
        assert_eq!(own.len(), 3);
        assert_eq!(own.get("a").unwrap().state, OwnOrderState::Intended);

        own.apply_event(&execution("b", "", "CANCELED", "CANCELED", 21, "0"));
        let done = own.remove_done();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].client_order_id, "b");
        assert_eq!(own.len(), 2);
        assert!(own.get("b").is_none());
        assert_eq!(own.get("c").unwrap().client_order_id, "c");
        own.get_mut("c").unwrap().mark_unknown();
        assert_eq!(own.as_slice()[1].state, OwnOrderState::Unknown);
        assert_eq!(own.as_mut_slice().len(), 2);
        assert_eq!(own.iter().count(), 2);
        assert_eq!(own.into_orders().len(), 2);
    }
}
