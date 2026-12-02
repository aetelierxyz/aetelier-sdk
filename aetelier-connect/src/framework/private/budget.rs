use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{Map, Value};

use super::api::RateLimit;
use super::session::now_ms;
use crate::framework::venue_http::penalty_gate;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LimitKind {
    RequestWeight,
    Orders,
    RawRequests,
}

impl LimitKind {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "REQUEST_WEIGHT" => Some(Self::RequestWeight),
            "ORDERS" => Some(Self::Orders),
            "RAW_REQUESTS" => Some(Self::RawRequests),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Interval {
    Second,
    Minute,
    Hour,
    Day,
}

impl Interval {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "SECOND" => Some(Self::Second),
            "MINUTE" => Some(Self::Minute),
            "HOUR" => Some(Self::Hour),
            "DAY" => Some(Self::Day),
            _ => None,
        }
    }

    pub fn millis(self) -> u64 {
        match self {
            Self::Second => 1_000,
            Self::Minute => 60_000,
            Self::Hour => 3_600_000,
            Self::Day => 86_400_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WindowKey {
    pub kind: LimitKind,
    pub interval: Interval,
    pub interval_num: u32,
}

impl WindowKey {
    pub fn from_rate_limit(limit: &RateLimit) -> Option<Self> {
        Some(Self {
            kind: LimitKind::parse(&limit.rate_limit_type)?,
            interval: Interval::parse(&limit.interval)?,
            interval_num: limit.interval_num.max(1),
        })
    }

    pub fn length_ms(&self) -> u64 {
        self.interval.millis() * u64::from(self.interval_num)
    }

    pub fn window_start(&self, now_ms: u64) -> u64 {
        now_ms - now_ms % self.length_ms()
    }

    pub fn window_end(&self, now_ms: u64) -> u64 {
        self.window_start(now_ms) + self.length_ms()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Window {
    pub key: WindowKey,
    pub limit: u64,
    pub venue_count: u64,
    pub venue_window_start: Option<u64>,
    pub local_count: u64,
    pub local_window_start: Option<u64>,
}

impl Window {
    fn new(key: WindowKey, limit: u64) -> Self {
        Self {
            key,
            limit,
            venue_count: 0,
            venue_window_start: None,
            local_count: 0,
            local_window_start: None,
        }
    }

    pub fn used(&self, now_ms: u64) -> u64 {
        let start = self.key.window_start(now_ms);
        let venue = if self.venue_window_start == Some(start) {
            self.venue_count
        } else {
            0
        };
        let local = if self.local_window_start == Some(start) {
            self.local_count
        } else {
            0
        };
        venue + local
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Cost {
    pub weight: u64,
    pub orders: u64,
}

impl Cost {
    pub const fn new(weight: u64, orders: u64) -> Self {
        Self { weight, orders }
    }

    fn for_kind(&self, kind: LimitKind) -> u64 {
        match kind {
            LimitKind::RequestWeight => self.weight,
            LimitKind::Orders => self.orders,
            LimitKind::RawRequests => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Now,
    Wait(Duration),
}

pub async fn admit_within(
    venue: &str,
    bound: Duration,
    mut admit: impl FnMut() -> Admission,
) -> Result<(), Duration> {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let wait = match penalty_gate(venue).remaining() {
            Some(wait) => wait,
            None => match admit() {
                Admission::Now => return Ok(()),
                Admission::Wait(wait) => wait,
            },
        };
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if wait > left {
            return Err(wait);
        }
        tokio::time::sleep(wait).await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowUsage {
    pub key: WindowKey,
    pub limit: u64,
    pub used: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestBudget {
    windows: BTreeMap<WindowKey, Window>,
}

#[derive(Debug, Default)]
struct Shared {
    budget: Mutex<RequestBudget>,
    clock_offset_ms: AtomicI64,
}

#[derive(Debug, Clone, Default)]
pub struct SharedBudget(Arc<Shared>);

impl SharedBudget {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, RequestBudget> {
        self.0
            .budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn clock_offset_ms(&self) -> i64 {
        self.0.clock_offset_ms.load(Ordering::Relaxed)
    }

    pub fn set_clock_offset_ms(&self, offset: i64) {
        self.0.clock_offset_ms.store(offset, Ordering::Relaxed);
    }

    pub fn venue_time_ms(&self) -> u64 {
        let local = i64::try_from(now_ms()).unwrap_or(i64::MAX);
        u64::try_from(local.saturating_add(self.clock_offset_ms())).unwrap_or(0)
    }

    pub fn declare(&self, limits: &[RateLimit]) {
        self.lock().declare(limits);
    }

    pub fn observe(&self, limits: &[RateLimit], now_ms: u64) {
        self.lock().observe(limits, now_ms);
    }

    pub fn observe_counts(&self, counts: &[(WindowKey, u64)], now_ms: u64) {
        self.lock().observe_counts(counts, now_ms);
    }

    pub fn admit(&self, cost: &Cost, now_ms: u64) -> Admission {
        self.lock().admit(cost, now_ms)
    }

    pub fn charge(&self, cost: &Cost, now_ms: u64) {
        self.lock().charge(cost, now_ms);
    }

    pub fn snapshot(&self, now_ms: u64) -> Vec<WindowUsage> {
        self.lock().snapshot(now_ms)
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

impl RequestBudget {
    pub fn declare(&mut self, limits: &[RateLimit]) {
        for limit in limits {
            let Some(key) = WindowKey::from_rate_limit(limit) else {
                continue;
            };
            self.windows
                .entry(key)
                .and_modify(|w| w.limit = limit.limit)
                .or_insert_with(|| Window::new(key, limit.limit));
        }
    }

    pub fn observe(&mut self, limits: &[RateLimit], now_ms: u64) {
        for limit in limits {
            let Some(key) = WindowKey::from_rate_limit(limit) else {
                continue;
            };
            self.observe_window(key, Some(limit.limit), limit.count, now_ms);
        }
    }

    pub fn observe_counts(&mut self, counts: &[(WindowKey, u64)], now_ms: u64) {
        for (key, count) in counts {
            self.observe_window(*key, None, *count, now_ms);
        }
    }

    fn observe_window(
        &mut self,
        key: WindowKey,
        limit: Option<u64>,
        count: u64,
        now_ms: u64,
    ) {
        let start = key.window_start(now_ms);
        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| Window::new(key, limit.unwrap_or(0)));
        if let Some(limit) = limit {
            window.limit = limit;
        }
        if window.venue_window_start == Some(start) && count <= window.venue_count {
            return;
        }
        window.venue_count = count;
        window.venue_window_start = Some(start);
        window.local_count = 0;
        window.local_window_start = Some(start);
    }

    pub fn admit(&self, cost: &Cost, now_ms: u64) -> Admission {
        let mut wait = Duration::ZERO;
        for window in self.windows.values() {
            if window.limit == 0 {
                continue;
            }
            let needed = cost.for_kind(window.key.kind);
            if needed == 0 {
                continue;
            }
            if window.used(now_ms) + needed > window.limit {
                let until = window.key.window_end(now_ms).saturating_sub(now_ms) + 1;
                wait = wait.max(Duration::from_millis(until));
            }
        }
        if wait.is_zero() {
            Admission::Now
        } else {
            Admission::Wait(wait)
        }
    }

    pub fn charge(&mut self, cost: &Cost, now_ms: u64) {
        for window in self.windows.values_mut() {
            let needed = cost.for_kind(window.key.kind);
            if needed == 0 {
                continue;
            }
            let start = window.key.window_start(now_ms);
            if window.local_window_start != Some(start) {
                window.local_window_start = Some(start);
                window.local_count = 0;
            }
            window.local_count += needed;
        }
    }

    pub fn snapshot(&self, now_ms: u64) -> Vec<WindowUsage> {
        self.windows
            .values()
            .map(|w| WindowUsage {
                key: w.key,
                limit: w.limit,
                used: w.used(now_ms),
            })
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.windows.is_empty()
    }
}

pub fn method_cost(method: &str, params: &Map<String, Value>) -> Cost {
    let has = |key: &str| params.get(key).is_some();
    match method {
        "order.place" | "sor.order.place" => Cost::new(1, 1),
        "order.test" | "sor.order.test" => Cost::new(1, 0),
        "order.cancel" | "openOrders.cancelAll" | "orderList.cancel" => Cost::new(1, 0),
        "order.cancelReplace" => Cost::new(1, 1),
        "orderList.place.oco" | "orderList.place.oto" => Cost::new(1, 2),
        "orderList.place.otoco" => Cost::new(1, 3),
        "orderList.status" => Cost::new(4, 0),
        "openOrderLists.status" => Cost::new(6, 0),
        "order.amend.keepPriority" => Cost::new(4, 0),
        "order.status" => Cost::new(4, 0),
        "openOrders.status" => Cost::new(if has("symbol") { 6 } else { 80 }, 0),
        "allOrders" | "allOrderLists" | "myAllocations" | "myPreventedMatches" => {
            Cost::new(20, 0)
        }
        "order.amendments" => Cost::new(4, 0),
        "myTrades" => Cost::new(if has("orderId") { 5 } else { 20 }, 0),
        "account.status" | "account.commission" => Cost::new(20, 0),
        "account.rateLimits.orders" | "myFilters" => Cost::new(40, 0),
        "exchangeInfo" => Cost::new(20, 0),
        "ticker.price" | "ticker.book" => Cost::new(if has("symbol") { 2 } else { 4 }, 0),
        "session.logon"
        | "session.status"
        | "session.logout"
        | "session.subscriptions" => Cost::new(2, 0),
        "userDataStream.subscribe"
        | "userDataStream.subscribe.signature"
        | "userDataStream.unsubscribe" => Cost::new(2, 0),
        "time" | "ping" => Cost::new(1, 0),
        _ => Cost::new(1, 0),
    }
}

pub fn futures_method_cost(method: &str, params: &Map<String, Value>) -> Cost {
    let has = |key: &str| params.get(key).is_some();
    match method {
        "order.place" | "order.modify" | "algoOrder.place" => Cost::new(0, 1),
        "order.cancel" | "order.status" | "algoOrder.cancel" => Cost::new(1, 0),
        "account.status"
        | "v2/account.status"
        | "account.balance"
        | "v2/account.balance"
        | "account.position"
        | "v2/account.position" => Cost::new(5, 0),
        "userDataStream.start" | "userDataStream.ping" | "userDataStream.stop" => {
            Cost::new(1, 0)
        }
        "session.logon" | "session.status" | "session.logout" => Cost::new(2, 0),
        "ticker.price" => Cost::new(if has("symbol") { 1 } else { 2 }, 0),
        "ticker.book" => Cost::new(if has("symbol") { 2 } else { 5 }, 0),
        "depth" => Cost::new(20, 0),
        _ => Cost::new(1, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(kind: &str, interval: &str, num: u32, limit: u64, count: u64) -> RateLimit {
        RateLimit {
            rate_limit_type: kind.into(),
            interval: interval.into(),
            interval_num: num,
            limit,
            count,
        }
    }

    const T0: u64 = 1_700_000_040_000;

    #[test]
    fn windows_start_on_the_venue_boundaries() {
        let ten_s = WindowKey {
            kind: LimitKind::Orders,
            interval: Interval::Second,
            interval_num: 10,
        };
        assert_eq!(ten_s.length_ms(), 10_000);
        assert_eq!(ten_s.window_start(T0 + 12_345), T0 + 10_000);
        assert_eq!(ten_s.window_end(T0 + 12_345), T0 + 20_000);
        let minute = WindowKey {
            kind: LimitKind::RequestWeight,
            interval: Interval::Minute,
            interval_num: 1,
        };
        assert_eq!(minute.window_start(T0 + 59_999), T0);
        assert_eq!(minute.window_start(T0 + 60_000), T0 + 60_000);
        let day = WindowKey {
            kind: LimitKind::Orders,
            interval: Interval::Day,
            interval_num: 1,
        };
        assert_eq!(day.window_start(T0) % 86_400_000, 0);
        assert_eq!(day.window_end(T0) - day.window_start(T0), 86_400_000);
    }

    #[test]
    fn local_charges_block_at_the_limit_until_the_window_turns() {
        let mut budget = RequestBudget::default();
        budget.declare(&[limit("ORDERS", "SECOND", 10, 3, 0)]);
        let now = T0 + 11_000;
        let order = Cost::new(1, 1);
        assert_eq!(budget.admit(&order, now), Admission::Now);
        budget.charge(&order, now);
        budget.charge(&order, now);
        budget.charge(&order, now);
        assert_eq!(
            budget.admit(&order, now),
            Admission::Wait(Duration::from_millis(9_001))
        );
        assert_eq!(budget.admit(&Cost::new(20, 0), now), Admission::Now);
        assert_eq!(budget.admit(&order, T0 + 20_000), Admission::Now);
        assert_eq!(budget.snapshot(now)[0].used, 3);
        assert_eq!(budget.snapshot(T0 + 20_000)[0].used, 0);
    }

    #[test]
    fn a_venue_count_supersedes_the_local_estimate() {
        let mut budget = RequestBudget::default();
        budget.declare(&[limit("ORDERS", "SECOND", 10, 50, 0)]);
        let now = T0 + 11_000;
        let order = Cost::new(1, 1);
        for _ in 0..10 {
            budget.charge(&order, now);
        }
        assert_eq!(budget.snapshot(now)[0].used, 10);
        budget.observe(&[limit("ORDERS", "SECOND", 10, 50, 48)], now + 100);
        assert_eq!(budget.snapshot(now + 100)[0].used, 48);
        budget.charge(&order, now + 200);
        assert_eq!(budget.snapshot(now + 200)[0].used, 49);
        assert_eq!(budget.admit(&order, now + 200), Admission::Now);
        budget.charge(&order, now + 300);
        assert!(matches!(
            budget.admit(&order, now + 300),
            Admission::Wait(_)
        ));
        assert_eq!(budget.admit(&order, T0 + 20_000), Admission::Now);
    }

    #[test]
    fn weight_and_order_windows_are_charged_separately() {
        let mut budget = RequestBudget::default();
        budget.declare(&[
            limit("REQUEST_WEIGHT", "MINUTE", 1, 6000, 0),
            limit("ORDERS", "SECOND", 10, 50, 0),
            limit("CONNECTIONS", "MINUTE", 5, 300, 0),
        ]);
        let now = T0 + 5_000;
        budget.charge(&Cost::new(20, 0), now);
        budget.charge(&Cost::new(1, 1), now);
        let usage = budget.snapshot(now);
        assert_eq!(usage.len(), 2);
        let weight = usage
            .iter()
            .find(|u| u.key.kind == LimitKind::RequestWeight)
            .unwrap();
        let orders = usage
            .iter()
            .find(|u| u.key.kind == LimitKind::Orders)
            .unwrap();
        assert_eq!(weight.used, 21);
        assert_eq!(orders.used, 1);
        assert_eq!(
            budget.admit(&Cost::new(6000, 0), now),
            Admission::Wait(Duration::from_millis(55_001))
        );
    }

    #[test]
    fn the_method_table_prices_the_documented_requests() {
        let mut with_symbol = Map::new();
        with_symbol.insert("symbol".into(), Value::String("BTCUSDT".into()));
        let mut with_order = with_symbol.clone();
        with_order.insert("orderId".into(), Value::from(1));
        let empty = Map::new();
        assert_eq!(method_cost("order.place", &with_symbol), Cost::new(1, 1));
        assert_eq!(method_cost("order.test", &with_symbol), Cost::new(1, 0));
        assert_eq!(
            method_cost("order.cancelReplace", &with_symbol),
            Cost::new(1, 1)
        );
        assert_eq!(
            method_cost("order.amend.keepPriority", &with_symbol),
            Cost::new(4, 0)
        );
        assert_eq!(
            method_cost("openOrders.status", &with_symbol),
            Cost::new(6, 0)
        );
        assert_eq!(method_cost("openOrders.status", &empty), Cost::new(80, 0));
        assert_eq!(method_cost("myTrades", &with_order), Cost::new(5, 0));
        assert_eq!(method_cost("myTrades", &with_symbol), Cost::new(20, 0));
        assert_eq!(method_cost("account.status", &empty), Cost::new(20, 0));
        assert_eq!(
            method_cost("account.rateLimits.orders", &empty),
            Cost::new(40, 0)
        );
        assert_eq!(method_cost("ticker.price", &with_symbol), Cost::new(2, 0));
        assert_eq!(method_cost("session.logon", &empty), Cost::new(2, 0));
        assert_eq!(method_cost("time", &empty), Cost::new(1, 0));
        assert_eq!(method_cost("something.new", &empty), Cost::new(1, 0));
    }

    #[test]
    fn order_lists_are_priced_by_their_order_count() {
        let none = Map::new();
        assert_eq!(method_cost("orderList.place.oco", &none), Cost::new(1, 2));
        assert_eq!(method_cost("orderList.place.oto", &none), Cost::new(1, 2));
        assert_eq!(method_cost("orderList.place.otoco", &none), Cost::new(1, 3));
        assert_eq!(method_cost("orderList.cancel", &none), Cost::new(1, 0));
        assert_eq!(method_cost("orderList.status", &none), Cost::new(4, 0));
        assert_eq!(method_cost("openOrderLists.status", &none), Cost::new(6, 0));
        assert_eq!(method_cost("allOrderLists", &none), Cost::new(20, 0));
        assert_eq!(method_cost("sor.order.place", &none), Cost::new(1, 1));
    }

    #[test]
    fn header_counts_keep_the_declared_limit_and_open_unknown_windows() {
        let mut budget = RequestBudget::default();
        budget.declare(&[limit("REQUEST_WEIGHT", "MINUTE", 1, 2400, 0)]);
        let weight = WindowKey {
            kind: LimitKind::RequestWeight,
            interval: Interval::Minute,
            interval_num: 1,
        };
        let orders = WindowKey {
            kind: LimitKind::Orders,
            interval: Interval::Second,
            interval_num: 10,
        };
        budget.charge(&Cost::new(7, 0), T0);
        budget.observe_counts(&[(weight, 2399), (orders, 4)], T0);
        let usage = budget.snapshot(T0);
        assert_eq!(usage.len(), 2);
        let by_key = |key: WindowKey| usage.iter().find(|u| u.key == key).unwrap();
        assert_eq!(by_key(weight).limit, 2400);
        assert_eq!(by_key(weight).used, 2399);
        assert_eq!(by_key(orders).limit, 0);
        assert_eq!(by_key(orders).used, 4);
        assert!(matches!(
            budget.admit(&Cost::new(2, 0), T0),
            Admission::Wait(_)
        ));
        assert_eq!(budget.admit(&Cost::new(1, 5), T0), Admission::Now);
    }

    #[test]
    fn the_futures_table_prices_orders_by_count_and_reads_by_weight() {
        let none = Map::new();
        let mut one = Map::new();
        one.insert("symbol".into(), serde_json::json!("BTCUSDT"));
        assert_eq!(futures_method_cost("order.place", &none), Cost::new(0, 1));
        assert_eq!(futures_method_cost("order.modify", &none), Cost::new(0, 1));
        assert_eq!(
            futures_method_cost("algoOrder.place", &none),
            Cost::new(0, 1)
        );
        assert_eq!(futures_method_cost("order.cancel", &none), Cost::new(1, 0));
        assert_eq!(futures_method_cost("order.status", &none), Cost::new(1, 0));
        assert_eq!(
            futures_method_cost("v2/account.position", &none),
            Cost::new(5, 0)
        );
        assert_eq!(
            futures_method_cost("userDataStream.start", &none),
            Cost::new(1, 0)
        );
        assert_eq!(
            futures_method_cost("session.status", &none),
            Cost::new(2, 0)
        );
        assert_eq!(futures_method_cost("ticker.price", &one), Cost::new(1, 0));
        assert_eq!(futures_method_cost("ticker.price", &none), Cost::new(2, 0));
        assert_eq!(futures_method_cost("ticker.book", &one), Cost::new(2, 0));
        assert_eq!(futures_method_cost("ticker.book", &none), Cost::new(5, 0));
    }

    #[tokio::test]
    async fn admission_waits_inside_the_bound_and_refuses_beyond_it() {
        let mut calls = 0;
        let outcome = admit_within("budget_test_now", Duration::from_millis(50), || {
            calls += 1;
            Admission::Now
        })
        .await;
        assert_eq!((outcome, calls), (Ok(()), 1));

        let mut asked = 0;
        let outcome =
            admit_within("budget_test_short", Duration::from_millis(500), || {
                asked += 1;
                if asked == 1 {
                    Admission::Wait(Duration::from_millis(10))
                } else {
                    Admission::Now
                }
            })
            .await;
        assert_eq!((outcome, asked), (Ok(()), 2));

        let outcome = admit_within("budget_test_long", Duration::from_millis(20), || {
            Admission::Wait(Duration::from_secs(60))
        })
        .await;
        assert_eq!(outcome, Err(Duration::from_secs(60)));

        penalty_gate("budget_test_gate").penalize(Duration::from_secs(30));
        let refused = admit_within("budget_test_gate", Duration::from_millis(20), || {
            Admission::Now
        })
        .await;
        assert!(refused.unwrap_err() > Duration::from_secs(29));
    }
}
