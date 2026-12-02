use std::collections::BTreeSet;

use rust_decimal::Decimal;

use super::events::{FuturesEvent, OrderUpdate};
use super::order::{FuturesOrder, FuturesOrderReport};
use crate::framework::private::request::OrderStatus;
use crate::framework::private::status::OwnOrderState;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesOwnOrder {
    pub intent: FuturesOrder,
    pub client_order_id: String,
    pub state: OwnOrderState,
    pub order_id: Option<u64>,
    pub status: Option<OrderStatus>,
    pub price: Option<Decimal>,
    pub filled_qty: Decimal,
    pub avg_price: Option<Decimal>,
    pub last_event_time: u64,
    pub trade_ids: BTreeSet<u64>,
}

impl FuturesOwnOrder {
    pub fn intended(
        mut intent: FuturesOrder,
        client_order_id: impl Into<String>,
    ) -> Self {
        let client_order_id = client_order_id.into();
        intent.client_order_id = Some(client_order_id.clone());
        Self {
            intent,
            client_order_id,
            state: OwnOrderState::Intended,
            order_id: None,
            status: None,
            price: None,
            filled_qty: Decimal::ZERO,
            avg_price: None,
            last_event_time: 0,
            trade_ids: BTreeSet::new(),
        }
    }

    pub fn is_terminal(&self) -> bool {
        self.state == OwnOrderState::Done
    }

    pub fn is_working(&self) -> bool {
        self.state == OwnOrderState::Resting
    }

    pub fn mark_sent(&mut self) {
        if self.state == OwnOrderState::Intended {
            self.state = OwnOrderState::Sent;
        }
    }

    pub fn mark_unknown(&mut self) {
        if matches!(self.state, OwnOrderState::Sent | OwnOrderState::Resting) {
            self.state = OwnOrderState::Unknown;
        }
    }

    pub fn apply_report(&mut self, report: &FuturesOrderReport) -> bool {
        if report.client_order_id != self.client_order_id {
            return false;
        }
        if self.is_terminal() {
            return true;
        }
        self.order_id = Some(report.order_id);
        self.absorb(
            &report.status,
            report.price,
            report.executed_qty,
            report.avg_price,
            report.update_time.unwrap_or(0),
        );
        true
    }

    pub fn apply_update(&mut self, update: &OrderUpdate) -> bool {
        if update.client_order_id != self.client_order_id {
            return false;
        }
        if let Some(trade_id) = update.trade_id {
            self.trade_ids.insert(trade_id);
        }
        if self.is_terminal() {
            return true;
        }
        self.order_id = Some(update.order_id);
        self.absorb(
            &update.status,
            update.price,
            update.filled_qty,
            update.avg_price,
            update.transaction_time,
        );
        true
    }

    pub fn apply_event(&mut self, event: &FuturesEvent) -> bool {
        match event {
            FuturesEvent::Order(update) => self.apply_update(update),
            _ => false,
        }
    }

    pub fn resolve(&mut self, found: Option<&FuturesOrderReport>) {
        match found {
            Some(report) if report.client_order_id == self.client_order_id => {
                if self.state == OwnOrderState::Unknown {
                    self.state = OwnOrderState::Sent;
                }
                self.apply_report(report);
            }
            Some(_) => {}
            None => {
                if self.state == OwnOrderState::Unknown {
                    self.state = OwnOrderState::Intended;
                }
            }
        }
    }

    fn absorb(
        &mut self,
        status: &OrderStatus,
        price: Decimal,
        filled: Decimal,
        avg_price: Option<Decimal>,
        time: u64,
    ) {
        let newer = time >= self.last_event_time;
        if filled >= self.filled_qty {
            self.filled_qty = filled;
            if !filled.is_zero()
                && let Some(avg) = avg_price.filter(|avg| !avg.is_zero())
            {
                self.avg_price = Some(avg);
            }
        }
        if status.is_terminal() {
            self.status = Some(status.clone());
            self.state = OwnOrderState::Done;
        } else if newer && status.is_working() {
            self.status = Some(status.clone());
            self.state = OwnOrderState::Resting;
        }
        if newer {
            self.price = Some(price);
            self.last_event_time = time;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use serde_json::{Value, json};

    use super::*;
    use crate::framework::private::request::Side;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn intended(id: &str) -> FuturesOwnOrder {
        FuturesOwnOrder::intended(
            FuturesOrder::post_only("SOLUSDC", Side::Buy, d("0.5"), d("150")),
            id,
        )
    }

    fn report(id: &str, status: &str, executed: &str, time: u64) -> FuturesOrderReport {
        FuturesOrderReport::parse(&json!({
            "orderId": 77u64, "symbol": "SOLUSDC", "status": status,
            "clientOrderId": id, "price": "150", "origQty": "0.5",
            "executedQty": executed, "type": "LIMIT", "side": "BUY",
            "updateTime": time
        }))
        .unwrap()
    }

    fn event(
        id: &str,
        execution: &str,
        status: &str,
        time: u64,
        body: Value,
    ) -> FuturesEvent {
        let mut order = json!({
            "s": "SOLUSDC", "c": id, "S": "BUY", "o": "LIMIT", "f": "GTX",
            "q": "0.5", "p": "150", "ap": "0", "x": execution, "X": status,
            "i": 77u64, "l": "0", "z": "0", "L": "0", "T": time, "t": 0
        });
        for (key, value) in body.as_object().unwrap() {
            order[key] = value.clone();
        }
        FuturesEvent::parse(&json!({
            "e": "ORDER_TRADE_UPDATE", "E": time + 1, "T": time, "o": order
        }))
    }

    #[test]
    fn an_order_goes_from_intended_to_resting_to_done_through_its_fills() {
        let mut own = intended("order-1");
        assert_eq!(own.intent.client_order_id.as_deref(), Some("order-1"));
        assert_eq!(own.state, OwnOrderState::Intended);
        own.mark_sent();
        assert_eq!(own.state, OwnOrderState::Sent);
        assert!(!own.is_working() && !own.is_terminal());

        assert!(own.apply_report(&report("order-1", "NEW", "0", 1_000)));
        assert!(own.is_working());
        assert_eq!(own.order_id, Some(77));
        assert_eq!(own.status, Some(OrderStatus::New));
        assert_eq!(own.price, Some(d("150")));
        assert!(own.avg_price.is_none());

        let partial = event(
            "order-1",
            "TRADE",
            "PARTIALLY_FILLED",
            2_000,
            json!({"l": "0.2", "z": "0.2", "L": "149.9", "ap": "149.9", "t": 501}),
        );
        assert!(own.apply_event(&partial));
        assert!(own.is_working());
        assert_eq!(own.filled_qty, d("0.2"));
        assert_eq!(own.avg_price, Some(d("149.9")));
        assert_eq!(own.status, Some(OrderStatus::PartiallyFilled));

        let filled = event(
            "order-1",
            "TRADE",
            "FILLED",
            3_000,
            json!({"l": "0.3", "z": "0.5", "L": "150", "ap": "149.96", "t": 502}),
        );
        assert!(own.apply_event(&filled));
        assert!(own.is_terminal());
        assert_eq!(own.filled_qty, d("0.5"));
        assert_eq!(own.avg_price, Some(d("149.96")));
        assert_eq!(
            own.trade_ids.iter().copied().collect::<Vec<_>>(),
            [501, 502]
        );
        assert_eq!(own.last_event_time, 3_000);
    }

    #[test]
    fn an_event_may_come_before_the_answer_and_an_amendment_moves_the_price() {
        let mut own = intended("order-2");
        own.mark_sent();
        assert!(own.apply_event(&event("order-2", "NEW", "NEW", 1_000, json!({}))));
        assert!(own.is_working());
        assert!(own.apply_report(&report("order-2", "NEW", "0", 1_000)));
        assert!(own.is_working());

        let amended = event("order-2", "AMENDMENT", "NEW", 2_000, json!({"p": "149.5"}));
        assert!(own.apply_event(&amended));
        assert_eq!(own.price, Some(d("149.5")));
        assert!(own.apply_report(&report("order-2", "NEW", "0", 1_500)));
        assert_eq!(own.price, Some(d("149.5")));
        assert_eq!(own.last_event_time, 2_000);
    }

    #[test]
    fn nothing_moves_backwards_and_a_terminal_status_absorbs() {
        let mut own = intended("order-3");
        own.mark_sent();
        let partial = event(
            "order-3",
            "TRADE",
            "PARTIALLY_FILLED",
            2_000,
            json!({"l": "0.3", "z": "0.3", "L": "150", "ap": "150", "t": 9}),
        );
        assert!(own.apply_event(&partial));
        assert!(own.apply_report(&report("order-3", "NEW", "0", 1_000)));
        assert_eq!(own.filled_qty, d("0.3"));
        assert_eq!(own.status, Some(OrderStatus::PartiallyFilled));

        assert!(own.apply_report(&report("order-3", "CANCELED", "0.3", 3_000)));
        assert!(own.is_terminal());
        assert_eq!(own.status, Some(OrderStatus::Canceled));
        let late = event(
            "order-3",
            "TRADE",
            "PARTIALLY_FILLED",
            2_500,
            json!({"l": "0.1", "z": "0.4", "L": "150", "ap": "150", "t": 10}),
        );
        assert!(own.apply_event(&late));
        assert!(own.is_terminal());
        assert_eq!(own.filled_qty, d("0.3"));
        assert_eq!(own.status, Some(OrderStatus::Canceled));
        assert!(own.trade_ids.contains(&10));
        own.mark_unknown();
        assert!(own.is_terminal());
    }

    #[test]
    fn an_event_or_an_answer_for_another_order_is_refused() {
        let mut own = intended("order-4");
        own.mark_sent();
        let before = own.clone();
        assert!(!own.apply_event(&event("other", "NEW", "NEW", 1_000, json!({}))));
        assert!(!own.apply_report(&report("autoclose-1", "FILLED", "0.5", 1_000)));
        assert!(!own.apply_event(&FuturesEvent::ListenKeyExpired { event_time: 5 }));
        assert_eq!(own, before);
    }

    #[test]
    fn an_unknown_outcome_is_left_by_a_query_result_or_by_an_event() {
        let mut own = intended("order-5");
        own.mark_unknown();
        assert_eq!(own.state, OwnOrderState::Intended);
        own.mark_sent();
        own.mark_unknown();
        assert_eq!(own.state, OwnOrderState::Unknown);
        own.resolve(None);
        assert_eq!(own.state, OwnOrderState::Intended);

        own.mark_sent();
        own.mark_unknown();
        own.resolve(Some(&report("someone-else", "NEW", "0", 1_000)));
        assert_eq!(own.state, OwnOrderState::Unknown);
        own.resolve(Some(&report("order-5", "NEW", "0", 1_000)));
        assert!(own.is_working());

        own.mark_unknown();
        assert_eq!(own.state, OwnOrderState::Unknown);
        assert!(own.apply_event(&event(
            "order-5",
            "CANCELED",
            "CANCELED",
            2_000,
            json!({})
        )));
        assert!(own.is_terminal());
    }

    #[test]
    fn an_expired_post_only_order_is_done_without_a_fill() {
        let mut own = intended("order-6");
        own.mark_sent();
        assert!(own.apply_event(&event("order-6", "NEW", "NEW", 1_000, json!({}))));
        assert!(own.apply_event(&event(
            "order-6",
            "EXPIRED",
            "EXPIRED",
            1_001,
            json!({"er": "0"})
        )));
        assert!(own.is_terminal());
        assert_eq!(own.status, Some(OrderStatus::Expired));
        assert!(own.filled_qty.is_zero() && own.avg_price.is_none());
        assert!(own.trade_ids.is_empty());
    }
}
