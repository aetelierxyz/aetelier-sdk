use std::collections::BTreeMap;

use rust_decimal::Decimal;

use super::account::{FuturesBalance, Position};
use super::events::{AccountUpdate, FuturesEvent};
use super::order::PositionSide;
use super::stream::StreamState;
use crate::framework::private::status::AccountStateKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceState {
    pub asset: String,
    pub wallet_balance: Decimal,
    pub cross_wallet_balance: Option<Decimal>,
    pub last_change: Option<Decimal>,
    pub as_of: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionState {
    pub symbol: String,
    pub position_side: PositionSide,
    pub position_amt: Decimal,
    pub entry_price: Option<Decimal>,
    pub break_even_price: Option<Decimal>,
    pub unrealized_profit: Option<Decimal>,
    pub accumulated_realized: Option<Decimal>,
    pub margin_type: Option<String>,
    pub isolated_wallet: Option<Decimal>,
    pub as_of: u64,
}

impl PositionState {
    pub fn is_flat(&self) -> bool {
        self.position_amt.is_zero()
    }

    pub fn is_long(&self) -> bool {
        self.position_amt > Decimal::ZERO
    }
}

pub type PositionKey = (String, PositionSide);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesAccountState {
    pub kind: AccountStateKind,
    pub balances: BTreeMap<String, BalanceState>,
    pub positions: BTreeMap<PositionKey, PositionState>,
    pub last_event_time: u64,
    pub unapplied_events: u64,
}

impl Default for FuturesAccountState {
    fn default() -> Self {
        Self {
            kind: AccountStateKind::Unknown,
            balances: BTreeMap::new(),
            positions: BTreeMap::new(),
            last_event_time: 0,
            unapplied_events: 0,
        }
    }
}

impl FuturesAccountState {
    pub fn apply_snapshot(
        &mut self,
        balances: &[FuturesBalance],
        positions: &[Position],
        live: bool,
    ) {
        self.balances = balances
            .iter()
            .map(|balance| {
                (
                    balance.asset.clone(),
                    BalanceState {
                        asset: balance.asset.clone(),
                        wallet_balance: balance.balance,
                        cross_wallet_balance: balance.cross_wallet_balance,
                        last_change: None,
                        as_of: balance.update_time.unwrap_or(0),
                    },
                )
            })
            .collect();
        self.positions = positions
            .iter()
            .map(|position| {
                let side = position.position_side.unwrap_or(PositionSide::Both);
                (
                    (position.symbol.clone(), side),
                    PositionState {
                        symbol: position.symbol.clone(),
                        position_side: side,
                        position_amt: position.position_amt,
                        entry_price: position.entry_price,
                        break_even_price: position.break_even_price,
                        unrealized_profit: position.unrealized_profit,
                        accumulated_realized: None,
                        margin_type: None,
                        isolated_wallet: position.isolated_wallet,
                        as_of: position.update_time.unwrap_or(0),
                    },
                )
            })
            .collect();
        self.kind = if live {
            AccountStateKind::Live
        } else {
            AccountStateKind::Snapshotted
        };
    }

    pub fn apply_event(&mut self, event: &FuturesEvent) -> bool {
        match event {
            FuturesEvent::Account(update) => self.apply_update(update),
            FuturesEvent::ListenKeyExpired { .. } => self.mark_stale(),
            _ => false,
        }
    }

    fn apply_update(&mut self, update: &AccountUpdate) -> bool {
        if self.kind != AccountStateKind::Live {
            self.unapplied_events += 1;
            return false;
        }
        let at = update.transaction_time;
        let mut changed = false;
        for balance in &update.balances {
            let held = self.balances.get(&balance.asset);
            if held.is_some_and(|held| held.as_of > at) {
                continue;
            }
            let cross = balance
                .cross_wallet_balance
                .or(held.and_then(|held| held.cross_wallet_balance));
            self.balances.insert(
                balance.asset.clone(),
                BalanceState {
                    asset: balance.asset.clone(),
                    wallet_balance: balance.wallet_balance,
                    cross_wallet_balance: cross,
                    last_change: balance.balance_change,
                    as_of: at,
                },
            );
            changed = true;
        }
        for position in &update.positions {
            let side = position.position_side.unwrap_or(PositionSide::Both);
            let key = (position.symbol.clone(), side);
            if self.positions.get(&key).is_some_and(|held| held.as_of > at) {
                continue;
            }
            self.positions.insert(
                key,
                PositionState {
                    symbol: position.symbol.clone(),
                    position_side: side,
                    position_amt: position.position_amt,
                    entry_price: position.entry_price,
                    break_even_price: position.break_even_price,
                    unrealized_profit: position.unrealized_profit,
                    accumulated_realized: position.accumulated_realized,
                    margin_type: position.margin_type.clone(),
                    isolated_wallet: position.isolated_wallet,
                    as_of: at,
                },
            );
            changed = true;
        }
        self.last_event_time = self.last_event_time.max(update.event_time);
        changed
    }

    pub fn mark_stale(&mut self) -> bool {
        if matches!(
            self.kind,
            AccountStateKind::Live | AccountStateKind::Snapshotted
        ) {
            self.kind = AccountStateKind::Stale;
            return true;
        }
        false
    }

    pub fn apply_stream_state(&mut self, state: StreamState) -> bool {
        if state == StreamState::Live {
            return false;
        }
        self.mark_stale()
    }

    pub fn is_live(&self) -> bool {
        self.kind == AccountStateKind::Live
    }

    pub fn balance(&self, asset: &str) -> Option<&BalanceState> {
        self.balances.get(asset)
    }

    pub fn trusted_balance(&self, asset: &str) -> Option<&BalanceState> {
        self.balance(asset).filter(|_| self.is_live())
    }

    pub fn position(&self, symbol: &str, side: PositionSide) -> Option<&PositionState> {
        self.positions.get(&(symbol.to_string(), side))
    }

    pub fn trusted_position(
        &self,
        symbol: &str,
        side: PositionSide,
    ) -> Option<&PositionState> {
        self.position(symbol, side).filter(|_| self.is_live())
    }

    pub fn open_positions(&self) -> impl Iterator<Item = &PositionState> {
        self.positions.values().filter(|held| !held.is_flat())
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use serde_json::{Value, json};

    use super::*;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn balances() -> Vec<FuturesBalance> {
        FuturesBalance::parse_list(&json!([
            {"asset": "USDC", "balance": "100", "availableBalance": "90",
             "crossWalletBalance": "100", "updateTime": 1_000u64},
            {"asset": "BNB", "balance": "0", "availableBalance": "0"}
        ]))
        .unwrap()
    }

    fn positions() -> Vec<Position> {
        Position::parse_list(&json!([
            {"symbol": "SOLUSDC", "positionSide": "BOTH", "positionAmt": "0.5",
             "entryPrice": "150", "breakEvenPrice": "150.1", "unRealizedProfit": "0.2",
             "isolatedWallet": "0", "updateTime": 1_000u64}
        ]))
        .unwrap()
    }

    fn update(time: u64, body: Value) -> FuturesEvent {
        FuturesEvent::parse(&json!({
            "e": "ACCOUNT_UPDATE", "E": time + 1, "T": time, "a": body
        }))
    }

    fn live() -> FuturesAccountState {
        let mut state = FuturesAccountState::default();
        state.apply_snapshot(&balances(), &positions(), true);
        state
    }

    #[test]
    fn a_snapshot_taken_before_the_stream_is_live_takes_no_event() {
        let mut state = FuturesAccountState::default();
        assert_eq!(state.kind, AccountStateKind::Unknown);
        let event = update(
            2_000,
            json!({"m": "ORDER", "B": [{"a": "USDC", "wb": "50", "cw": "50"}]}),
        );
        assert!(!state.apply_event(&event));
        assert_eq!(state.unapplied_events, 1);

        state.apply_snapshot(&balances(), &positions(), false);
        assert_eq!(state.kind, AccountStateKind::Snapshotted);
        assert!(!state.apply_event(&event));
        assert_eq!(state.unapplied_events, 2);
        assert_eq!(state.balance("USDC").unwrap().wallet_balance, d("100"));
        assert!(state.trusted_balance("USDC").is_none());
        assert!(
            state
                .trusted_position("SOLUSDC", PositionSide::Both)
                .is_none()
        );

        state.apply_snapshot(&balances(), &positions(), true);
        assert!(state.is_live());
        assert_eq!(
            state.trusted_balance("USDC").unwrap().wallet_balance,
            d("100")
        );
        assert_eq!(state.balance("USDC").unwrap().as_of, 1_000);
        assert_eq!(state.balance("BNB").unwrap().as_of, 0);
    }

    #[test]
    fn an_update_replaces_what_it_lists_and_keeps_the_rest() {
        let mut state = live();
        let event = update(
            2_000,
            json!({
                "m": "ORDER",
                "B": [{"a": "USDC", "wb": "99.5", "cw": "99.5", "bc": "0"}],
                "P": [
                    {"s": "SOLUSDC", "pa": "0", "ep": "0", "bep": "0", "cr": "1.5",
                     "up": "0", "mt": "cross", "iw": "0", "ps": "BOTH"},
                    {"s": "BTCUSDC", "pa": "-0.001", "ep": "60000", "bep": "59990",
                     "cr": "0", "up": "-0.1", "mt": "cross", "iw": "0", "ps": "BOTH"}
                ]
            }),
        );
        assert!(state.apply_event(&event));
        let usdc = state.trusted_balance("USDC").unwrap();
        assert_eq!(usdc.wallet_balance, d("99.5"));
        assert_eq!(usdc.cross_wallet_balance, Some(d("99.5")));
        assert_eq!(usdc.last_change, Some(d("0")));
        assert_eq!(usdc.as_of, 2_000);
        assert_eq!(state.balance("BNB").unwrap().wallet_balance, d("0"));

        let sol = state
            .trusted_position("SOLUSDC", PositionSide::Both)
            .unwrap();
        assert!(sol.is_flat());
        assert_eq!(sol.accumulated_realized, Some(d("1.5")));
        assert_eq!(sol.margin_type.as_deref(), Some("cross"));
        let btc = state.position("BTCUSDC", PositionSide::Both).unwrap();
        assert_eq!(btc.position_amt, d("-0.001"));
        assert!(!btc.is_long());
        assert_eq!(btc.entry_price, Some(d("60000")));
        assert_eq!(state.positions.len(), 2);
        assert_eq!(
            state
                .open_positions()
                .map(|held| held.symbol.as_str())
                .collect::<Vec<_>>(),
            vec!["BTCUSDC"]
        );
        assert_eq!(state.last_event_time, 2_001);
        assert_eq!(state.unapplied_events, 0);
    }

    #[test]
    fn a_funding_fee_changes_a_balance_and_no_position() {
        let mut state = live();
        let event = update(
            3_000,
            json!({"m": "FUNDING_FEE", "S": "SOLUSDC",
                   "B": [{"a": "USDC", "wb": "99.99", "bc": "-0.01"}]}),
        );
        assert!(state.apply_event(&event));
        let usdc = state.balance("USDC").unwrap();
        assert_eq!(usdc.wallet_balance, d("99.99"));
        assert_eq!(usdc.cross_wallet_balance, Some(d("100")));
        assert_eq!(usdc.last_change, Some(d("-0.01")));
        let sol = state.position("SOLUSDC", PositionSide::Both).unwrap();
        assert_eq!(sol.position_amt, d("0.5"));
        assert_eq!(sol.as_of, 1_000);
    }

    #[test]
    fn an_update_older_than_what_is_held_changes_nothing() {
        let mut state = live();
        let old = update(
            500,
            json!({
                "m": "ORDER",
                "B": [{"a": "USDC", "wb": "1", "cw": "1"},
                      {"a": "BNB", "wb": "2", "cw": "2"}],
                "P": [{"s": "SOLUSDC", "pa": "9", "ps": "BOTH"}]
            }),
        );
        assert!(state.apply_event(&old));
        assert_eq!(state.balance("USDC").unwrap().wallet_balance, d("100"));
        assert_eq!(state.balance("BNB").unwrap().wallet_balance, d("2"));
        assert_eq!(
            state
                .position("SOLUSDC", PositionSide::Both)
                .unwrap()
                .position_amt,
            d("0.5")
        );

        let same_time = update(
            1_000,
            json!({"m": "ORDER", "P": [{"s": "SOLUSDC", "pa": "0.7", "ps": "BOTH"}]}),
        );
        assert!(state.apply_event(&same_time));
        assert_eq!(
            state
                .position("SOLUSDC", PositionSide::Both)
                .unwrap()
                .position_amt,
            d("0.7")
        );
    }

    #[test]
    fn positions_are_kept_per_side_in_hedge_mode() {
        let mut state = live();
        let event = update(
            2_000,
            json!({
                "m": "ORDER",
                "P": [{"s": "SOLUSDC", "pa": "1", "ps": "LONG"},
                      {"s": "SOLUSDC", "pa": "-2", "ps": "SHORT"}]
            }),
        );
        assert!(state.apply_event(&event));
        assert_eq!(state.positions.len(), 3);
        assert!(
            state
                .position("SOLUSDC", PositionSide::Long)
                .unwrap()
                .is_long()
        );
        assert_eq!(
            state
                .position("SOLUSDC", PositionSide::Short)
                .unwrap()
                .position_amt,
            d("-2")
        );
        assert_eq!(
            state
                .position("SOLUSDC", PositionSide::Both)
                .unwrap()
                .position_amt,
            d("0.5")
        );
    }

    #[test]
    fn an_expired_key_or_a_stream_that_leaves_live_makes_the_state_stale() {
        let mut state = live();
        assert!(!state.apply_stream_state(StreamState::Live));
        assert!(state.apply_event(&FuturesEvent::ListenKeyExpired { event_time: 9 }));
        assert_eq!(state.kind, AccountStateKind::Stale);
        assert!(state.trusted_balance("USDC").is_none());
        assert!(state.balance("USDC").is_some());
        let event = update(
            4_000,
            json!({"m": "ORDER", "B": [{"a": "USDC", "wb": "5", "cw": "5"}]}),
        );
        assert!(!state.apply_event(&event));
        assert_eq!(state.unapplied_events, 1);
        assert_eq!(state.balance("USDC").unwrap().wallet_balance, d("100"));

        state.apply_snapshot(&balances(), &positions(), true);
        assert!(state.is_live());
        for gone in [
            StreamState::Stale,
            StreamState::Starting,
            StreamState::Stopped,
        ] {
            let mut state = live();
            assert!(state.apply_stream_state(gone));
            assert_eq!(state.kind, AccountStateKind::Stale);
            assert!(!state.apply_stream_state(gone));
        }
        let mut unknown = FuturesAccountState::default();
        assert!(!unknown.apply_stream_state(StreamState::Stale));
        assert_eq!(unknown.kind, AccountStateKind::Unknown);
    }

    #[test]
    fn other_events_leave_the_state_alone() {
        let mut state = live();
        let before = state.clone();
        let order = FuturesEvent::parse(&json!({"e": "STRATEGY_UPDATE", "E": 9u64}));
        assert!(!state.apply_event(&order));
        assert_eq!(state, before);
    }
}
