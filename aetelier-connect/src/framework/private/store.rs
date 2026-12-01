use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::request::{OrderRef, OrderReport};
use super::session::{ApiFailure, ApiSession, OrderFailure, now_ms};
use super::status::OwnOrder;

pub const FORMAT: &str = "own_orders.v1";
pub const ORDER_NOT_FOUND: i64 = -2013;

#[derive(Debug)]
pub enum StoreError {
    Io(io::Error),
    Format(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "own order store io: {e}"),
            Self::Format(why) => write!(f, "own order store format: {why}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<io::Error> for StoreError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(e: serde_json::Error) -> Self {
        Self::Format(e.to_string())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Document {
    format: String,
    written_ms: u64,
    orders: Vec<OwnOrder>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnOrderStore {
    path: PathBuf,
}

impl OwnOrderStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> Result<Vec<OwnOrder>, StoreError> {
        let text = match fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let document: Document = serde_json::from_str(&text)?;
        if document.format != FORMAT {
            return Err(StoreError::Format(format!(
                "{} is not {FORMAT}",
                document.format
            )));
        }
        Ok(document.orders)
    }

    pub fn save(&self, orders: &[OwnOrder]) -> Result<(), StoreError> {
        let document = Document {
            format: FORMAT.to_string(),
            written_ms: now_ms(),
            orders: orders.to_vec(),
        };
        let text = serde_json::to_string_pretty(&document)?;
        let temp = self.path.with_extension("tmp");
        {
            let mut file = fs::File::create(&temp)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&temp, &self.path)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Recovery {
    pub resolved: usize,
    pub returned: Vec<String>,
    pub orphans: Vec<OrderReport>,
}

fn order_not_found(failure: &OrderFailure) -> bool {
    matches!(
        failure,
        OrderFailure::Api(ApiFailure::Rejected(error)) if error.code == Some(ORDER_NOT_FOUND)
    )
}

impl ApiSession {
    pub async fn recover_orders(
        &self,
        orders: &mut [OwnOrder],
    ) -> Result<Recovery, OrderFailure> {
        let mut recovery = Recovery::default();
        let symbols: BTreeSet<String> = orders
            .iter()
            .filter(|order| !order.is_terminal())
            .map(|order| order.intent.symbol.clone())
            .collect();
        for symbol in symbols {
            let open = self.open_orders(Some(&symbol)).await?;
            for order in orders
                .iter_mut()
                .filter(|order| !order.is_terminal() && order.intent.symbol == symbol)
            {
                order.mark_unknown();
                let resting = open
                    .iter()
                    .find(|report| report.client_order_id == order.client_order_id);
                if let Some(report) = resting {
                    order.resolve(Some(report));
                    recovery.resolved += 1;
                    continue;
                }
                let by = OrderRef::ClientId(order.client_order_id.clone());
                match self.order_status(&symbol, &by).await {
                    Ok(report) => {
                        order.resolve(Some(&report));
                        recovery.resolved += 1;
                    }
                    Err(failure) if order_not_found(&failure) => {
                        order.resolve(None);
                        recovery.returned.push(order.client_order_id.clone());
                    }
                    Err(failure) => return Err(failure),
                }
            }
            recovery.orphans.extend(open.into_iter().filter(|report| {
                !orders
                    .iter()
                    .any(|order| order.client_order_id == report.client_order_id)
            }));
        }
        Ok(recovery)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::private::request::{NewOrder, OrderStatus, Side, TimeInForce};
    use crate::framework::private::status::OwnOrderState;
    use rust_decimal::Decimal;

    fn d(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    fn order(id: &str, state: OwnOrderState) -> OwnOrder {
        let intent = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("0.001"),
            d("50000"),
            TimeInForce::Gtc,
        )
        .with_client_order_id(id);
        let mut own = OwnOrder::intended(intent, id);
        own.state = state;
        own
    }

    #[test]
    fn a_missing_file_loads_as_no_orders() {
        let dir = tempfile::tempdir().unwrap();
        let store = OwnOrderStore::new(dir.path().join("own_orders.json"));
        assert!(store.load().unwrap().is_empty());
        assert_eq!(store.path(), dir.path().join("own_orders.json"));
    }

    #[test]
    fn orders_round_trip_through_the_file_and_the_temp_file_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let store = OwnOrderStore::new(dir.path().join("own_orders.json"));
        let mut resting = order("a-1", OwnOrderState::Resting);
        resting.order_id = Some(42);
        resting.status = Some(OrderStatus::PartiallyFilled);
        resting.filled_qty = d("0.0004");
        resting.cumulative_quote = d("20.1");
        resting.last_event_time = 1_700_000_000_000;
        resting.trade_ids.extend([7, 9]);
        let mut done = order("a-2", OwnOrderState::Done);
        done.status = Some(OrderStatus::Other("HELD".into()));
        done.reject_reason = Some("NONE".into());
        let orders = vec![
            order("a-0", OwnOrderState::Intended),
            resting,
            order("a-3", OwnOrderState::Sent),
            order("a-4", OwnOrderState::Unknown),
            order("a-5", OwnOrderState::Replacing),
            done,
        ];

        store.save(&orders).unwrap();
        assert!(!dir.path().join("own_orders.tmp").exists());
        let text = fs::read_to_string(store.path()).unwrap();
        assert!(text.contains(FORMAT));
        assert_eq!(store.load().unwrap(), orders);

        store.save(&orders[..2]).unwrap();
        assert_eq!(store.load().unwrap().len(), 2);
    }

    #[test]
    fn a_foreign_format_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("own_orders.json");
        fs::write(
            &path,
            r#"{"format":"own_orders.v0","written_ms":1,"orders":[]}"#,
        )
        .unwrap();
        let store = OwnOrderStore::new(&path);
        let failure = store.load().unwrap_err();
        assert!(
            matches!(failure, StoreError::Format(ref why) if why.contains("own_orders.v0"))
        );

        fs::write(&path, "not json").unwrap();
        assert!(matches!(store.load().unwrap_err(), StoreError::Format(_)));
    }
}
