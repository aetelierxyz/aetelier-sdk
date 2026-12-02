use rust_decimal::Decimal;
use serde_json::Value;

use super::order::PositionSide;
use crate::framework::private::request::{
    ParseError, Side, count, dec, flag, integer, required, text,
};

fn list<T>(
    value: &Value,
    parse: fn(&Value) -> Result<T, ParseError>,
) -> Result<Vec<T>, ParseError> {
    required(value.as_array(), "array")?
        .iter()
        .map(parse)
        .collect()
}

fn side_of(v: &Value) -> Option<PositionSide> {
    text(v, "positionSide")
        .as_deref()
        .and_then(PositionSide::parse)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesBalance {
    pub asset: String,
    pub balance: Decimal,
    pub available_balance: Decimal,
    pub cross_wallet_balance: Option<Decimal>,
    pub cross_un_pnl: Option<Decimal>,
    pub max_withdraw_amount: Option<Decimal>,
    pub margin_available: bool,
    pub update_time: Option<u64>,
}

impl FuturesBalance {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            asset: required(text(v, "asset"), "asset")?,
            balance: required(dec(v.get("balance")), "balance")?,
            available_balance: required(
                dec(v.get("availableBalance")),
                "availableBalance",
            )?,
            cross_wallet_balance: dec(v.get("crossWalletBalance")),
            cross_un_pnl: dec(v.get("crossUnPnl")),
            max_withdraw_amount: dec(v.get("maxWithdrawAmount")),
            margin_available: flag(v, "marginAvailable"),
            update_time: integer(v, "updateTime"),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesAsset {
    pub asset: String,
    pub wallet_balance: Decimal,
    pub available_balance: Decimal,
    pub unrealized_profit: Option<Decimal>,
    pub margin_balance: Option<Decimal>,
    pub initial_margin: Option<Decimal>,
    pub maint_margin: Option<Decimal>,
    pub cross_wallet_balance: Option<Decimal>,
    pub cross_un_pnl: Option<Decimal>,
    pub max_withdraw_amount: Option<Decimal>,
    pub update_time: Option<u64>,
}

impl FuturesAsset {
    fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            asset: required(text(v, "asset"), "asset")?,
            wallet_balance: required(dec(v.get("walletBalance")), "walletBalance")?,
            available_balance: required(
                dec(v.get("availableBalance")),
                "availableBalance",
            )?,
            unrealized_profit: dec(v.get("unrealizedProfit")),
            margin_balance: dec(v.get("marginBalance")),
            initial_margin: dec(v.get("initialMargin")),
            maint_margin: dec(v.get("maintMargin")),
            cross_wallet_balance: dec(v.get("crossWalletBalance")),
            cross_un_pnl: dec(v.get("crossUnPnl")),
            max_withdraw_amount: dec(v.get("maxWithdrawAmount")),
            update_time: integer(v, "updateTime"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountPosition {
    pub symbol: String,
    pub position_side: Option<PositionSide>,
    pub position_amt: Decimal,
    pub unrealized_profit: Option<Decimal>,
    pub notional: Option<Decimal>,
    pub initial_margin: Option<Decimal>,
    pub maint_margin: Option<Decimal>,
    pub isolated_margin: Option<Decimal>,
    pub isolated_wallet: Option<Decimal>,
    pub update_time: Option<u64>,
}

impl AccountPosition {
    fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            position_side: side_of(v),
            position_amt: required(dec(v.get("positionAmt")), "positionAmt")?,
            unrealized_profit: dec(v.get("unrealizedProfit")),
            notional: dec(v.get("notional")),
            initial_margin: dec(v.get("initialMargin")),
            maint_margin: dec(v.get("maintMargin")),
            isolated_margin: dec(v.get("isolatedMargin")),
            isolated_wallet: dec(v.get("isolatedWallet")),
            update_time: integer(v, "updateTime"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesAccount {
    pub total_wallet_balance: Decimal,
    pub total_margin_balance: Decimal,
    pub available_balance: Decimal,
    pub total_initial_margin: Option<Decimal>,
    pub total_maint_margin: Option<Decimal>,
    pub total_cross_un_pnl: Option<Decimal>,
    pub max_withdraw_amount: Option<Decimal>,
    pub assets: Vec<FuturesAsset>,
    pub positions: Vec<AccountPosition>,
}

impl FuturesAccount {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let section = |key: &str| v.get(key).filter(|found| found.is_array());
        Ok(Self {
            total_wallet_balance: required(
                dec(v.get("totalWalletBalance")),
                "totalWalletBalance",
            )?,
            total_margin_balance: required(
                dec(v.get("totalMarginBalance")),
                "totalMarginBalance",
            )?,
            available_balance: required(
                dec(v.get("availableBalance")),
                "availableBalance",
            )?,
            total_initial_margin: dec(v.get("totalInitialMargin")),
            total_maint_margin: dec(v.get("totalMaintMargin")),
            total_cross_un_pnl: dec(v.get("totalCrossUnPnl")),
            max_withdraw_amount: dec(v.get("maxWithdrawAmount")),
            assets: match section("assets") {
                Some(assets) => list(assets, FuturesAsset::parse)?,
                None => Vec::new(),
            },
            positions: match section("positions") {
                Some(positions) => list(positions, AccountPosition::parse)?,
                None => Vec::new(),
            },
        })
    }

    pub fn asset(&self, asset: &str) -> Option<&FuturesAsset> {
        self.assets.iter().find(|held| held.asset == asset)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub symbol: String,
    pub position_side: Option<PositionSide>,
    pub position_amt: Decimal,
    pub entry_price: Option<Decimal>,
    pub break_even_price: Option<Decimal>,
    pub mark_price: Option<Decimal>,
    pub unrealized_profit: Option<Decimal>,
    pub liquidation_price: Option<Decimal>,
    pub notional: Option<Decimal>,
    pub initial_margin: Option<Decimal>,
    pub maint_margin: Option<Decimal>,
    pub isolated_margin: Option<Decimal>,
    pub isolated_wallet: Option<Decimal>,
    pub margin_asset: Option<String>,
    pub update_time: Option<u64>,
}

impl Position {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            position_side: side_of(v),
            position_amt: required(dec(v.get("positionAmt")), "positionAmt")?,
            entry_price: dec(v.get("entryPrice")),
            break_even_price: dec(v.get("breakEvenPrice")),
            mark_price: dec(v.get("markPrice")),
            unrealized_profit: dec(v.get("unRealizedProfit")),
            liquidation_price: dec(v.get("liquidationPrice")),
            notional: dec(v.get("notional")),
            initial_margin: dec(v.get("initialMargin")),
            maint_margin: dec(v.get("maintMargin")),
            isolated_margin: dec(v.get("isolatedMargin")),
            isolated_wallet: dec(v.get("isolatedWallet")),
            margin_asset: text(v, "marginAsset"),
            update_time: integer(v, "updateTime"),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }

    pub fn is_flat(&self) -> bool {
        self.position_amt.is_zero()
    }

    pub fn is_long(&self) -> bool {
        self.position_amt > Decimal::ZERO
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesCommission {
    pub symbol: String,
    pub maker: Decimal,
    pub taker: Decimal,
    pub rpi: Option<Decimal>,
}

impl FuturesCommission {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            maker: required(dec(v.get("makerCommissionRate")), "makerCommissionRate")?,
            taker: required(dec(v.get("takerCommissionRate")), "takerCommissionRate")?,
            rpi: dec(v.get("rpiCommissionRate")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeverageBracket {
    pub bracket: u32,
    pub initial_leverage: u32,
    pub notional_floor: Decimal,
    pub notional_cap: Decimal,
    pub maint_margin_ratio: Decimal,
    pub cum: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolBrackets {
    pub symbol: String,
    pub brackets: Vec<LeverageBracket>,
}

impl SymbolBrackets {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let brackets =
            required(v.get("brackets").and_then(|b| b.as_array()), "brackets")?
                .iter()
                .map(|b| {
                    Ok(LeverageBracket {
                        bracket: required(count(b, "bracket"), "bracket")?,
                        initial_leverage: required(
                            count(b, "initialLeverage"),
                            "initialLeverage",
                        )?,
                        notional_floor: required(
                            dec(b.get("notionalFloor")),
                            "notionalFloor",
                        )?,
                        notional_cap: required(dec(b.get("notionalCap")), "notionalCap")?,
                        maint_margin_ratio: required(
                            dec(b.get("maintMarginRatio")),
                            "maintMarginRatio",
                        )?,
                        cum: dec(b.get("cum")),
                    })
                })
                .collect::<Result<Vec<_>, ParseError>>()?;
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            brackets,
        })
    }

    pub fn parse_any(v: &Value) -> Result<Vec<Self>, ParseError> {
        match v.as_array() {
            Some(_) => list(v, Self::parse),
            None => Ok(vec![Self::parse(v)?]),
        }
    }

    pub fn max_leverage(&self) -> Option<u32> {
        self.brackets.iter().map(|b| b.initial_leverage).max()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountConfig {
    pub fee_tier: Option<u32>,
    pub can_trade: bool,
    pub dual_side_position: bool,
    pub multi_assets_margin: bool,
    pub update_time: Option<u64>,
}

impl AccountConfig {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        required(v.as_object(), "object")?;
        Ok(Self {
            fee_tier: count(v, "feeTier"),
            can_trade: flag(v, "canTrade"),
            dual_side_position: required(
                v.get("dualSidePosition").and_then(|d| d.as_bool()),
                "dualSidePosition",
            )?,
            multi_assets_margin: required(
                v.get("multiAssetsMargin").and_then(|m| m.as_bool()),
                "multiAssetsMargin",
            )?,
            update_time: integer(v, "updateTime"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolConfig {
    pub symbol: String,
    pub margin_type: String,
    pub leverage: u32,
    pub auto_add_margin: bool,
    pub max_notional_value: Option<Decimal>,
}

impl SymbolConfig {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            margin_type: required(text(v, "marginType"), "marginType")?,
            leverage: required(count(v, "leverage"), "leverage")?,
            auto_add_margin: flag(v, "isAutoAddMargin"),
            max_notional_value: dec(v.get("maxNotionalValue")),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }

    pub fn is_cross(&self) -> bool {
        self.margin_type.eq_ignore_ascii_case("CROSSED")
            || self.margin_type.eq_ignore_ascii_case("CROSS")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesTrade {
    pub id: u64,
    pub order_id: u64,
    pub symbol: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub time: u64,
    pub side: Option<Side>,
    pub position_side: Option<PositionSide>,
    pub quote_qty: Option<Decimal>,
    pub commission: Option<Decimal>,
    pub commission_asset: Option<String>,
    pub realized_pnl: Option<Decimal>,
    pub maker: bool,
    pub buyer: bool,
}

impl FuturesTrade {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            id: required(integer(v, "id"), "id")?,
            order_id: required(integer(v, "orderId"), "orderId")?,
            symbol: required(text(v, "symbol"), "symbol")?,
            price: required(dec(v.get("price")), "price")?,
            qty: required(dec(v.get("qty")), "qty")?,
            time: required(integer(v, "time"), "time")?,
            side: text(v, "side").as_deref().and_then(Side::parse),
            position_side: side_of(v),
            quote_qty: dec(v.get("quoteQty")),
            commission: dec(v.get("commission")),
            commission_asset: text(v, "commissionAsset"),
            realized_pnl: dec(v.get("realizedPnl")),
            maker: flag(v, "maker"),
            buyer: flag(v, "buyer"),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>, ParseError> {
        list(v, Self::parse)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkPrice {
    pub symbol: String,
    pub mark_price: Decimal,
    pub index_price: Option<Decimal>,
    pub last_funding_rate: Option<Decimal>,
    pub next_funding_time: Option<u64>,
    pub time: Option<u64>,
}

impl MarkPrice {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            mark_price: required(dec(v.get("markPrice")), "markPrice")?,
            index_price: dec(v.get("indexPrice")),
            last_funding_rate: dec(v.get("lastFundingRate")),
            next_funding_time: integer(v, "nextFundingTime"),
            time: integer(v, "time"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Countdown {
    pub symbol: String,
    pub countdown_ms: u64,
}

impl Countdown {
    pub fn parse(v: &Value) -> Result<Self, ParseError> {
        let countdown = v.get("countdownTime");
        let countdown_ms = countdown.and_then(|c| c.as_u64()).or_else(|| {
            countdown
                .and_then(|c| c.as_str())
                .and_then(|c| c.parse::<u64>().ok())
        });
        Ok(Self {
            symbol: required(text(v, "symbol"), "symbol")?,
            countdown_ms: required(countdown_ms, "countdownTime")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use serde_json::json;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[test]
    fn the_account_answer_parses_with_its_assets_and_positions() {
        let account = FuturesAccount::parse(&json!({
            "totalInitialMargin": "0.00000000",
            "totalMaintMargin": "0.00000000",
            "totalWalletBalance": "103.12345678",
            "totalMarginBalance": "103.12345678",
            "totalCrossUnPnl": "0.00000000",
            "availableBalance": "103.12345678",
            "maxWithdrawAmount": "103.12345678",
            "assets": [{
                "asset": "USDC", "walletBalance": "103.12345678", "unrealizedProfit": "0.00000000",
                "marginBalance": "103.12345678", "maintMargin": "0.00000000", "initialMargin": "0.00000000",
                "crossWalletBalance": "103.12345678", "crossUnPnl": "0.00000000",
                "availableBalance": "103.12345678", "maxWithdrawAmount": "103.12345678",
                "marginAvailable": true, "updateTime": 1625474304765u64
            }],
            "positions": [{
                "symbol": "SOLUSDC", "positionSide": "BOTH", "positionAmt": "-0.5",
                "unrealizedProfit": "0.1", "isolatedMargin": "0", "notional": "-75.2",
                "isolatedWallet": "0", "initialMargin": "15.04", "maintMargin": "0.376",
                "updateTime": 1625474304765u64
            }]
        }))
        .unwrap();
        assert_eq!(account.total_wallet_balance, d("103.12345678"));
        assert_eq!(
            account.asset("USDC").unwrap().wallet_balance,
            d("103.12345678")
        );
        assert!(account.asset("USDT").is_none());
        assert_eq!(account.positions[0].position_amt, d("-0.5"));
        assert_eq!(account.positions[0].position_side, Some(PositionSide::Both));

        let bare = FuturesAccount::parse(&json!({
            "totalWalletBalance": "1", "totalMarginBalance": "1", "availableBalance": "1"
        }))
        .unwrap();
        assert!(bare.assets.is_empty() && bare.positions.is_empty());
        assert_eq!(
            FuturesAccount::parse(&json!({"totalWalletBalance": "1"}))
                .unwrap_err()
                .what,
            "totalMarginBalance"
        );
    }

    #[test]
    fn balances_and_positions_parse_and_keep_absent_values_absent() {
        let balances = FuturesBalance::parse_list(&json!([{
            "accountAlias": "SgsR", "asset": "USDC", "balance": "122607.35137903",
            "crossWalletBalance": "23.72469206", "crossUnPnl": "0.00000000",
            "availableBalance": "23.72469206", "maxWithdrawAmount": "23.72469206",
            "marginAvailable": true, "updateTime": 1617939110373u64
        }]))
        .unwrap();
        assert_eq!(balances[0].balance, d("122607.35137903"));
        assert!(balances[0].margin_available);
        assert_eq!(
            FuturesBalance::parse(&json!({"asset": "USDC", "balance": "1"}))
                .unwrap_err()
                .what,
            "availableBalance"
        );

        let positions = Position::parse_list(&json!([{
            "symbol": "SOLUSDC", "positionSide": "BOTH", "positionAmt": "1.5",
            "entryPrice": "150.2", "breakEvenPrice": "150.26", "markPrice": "151.0",
            "unRealizedProfit": "1.2", "liquidationPrice": "0", "isolatedMargin": "0",
            "notional": "226.5", "marginAsset": "USDC", "isolatedWallet": "0",
            "initialMargin": "45.3", "maintMargin": "1.13", "adl": 2,
            "updateTime": 1720736417660u64
        }, {"symbol": "BTCUSDC", "positionAmt": "0"}]))
        .unwrap();
        assert!(positions[0].is_long() && !positions[0].is_flat());
        assert_eq!(positions[0].entry_price, Some(d("150.2")));
        assert_eq!(positions[0].unrealized_profit, Some(d("1.2")));
        assert!(positions[1].is_flat());
        assert_eq!(positions[1].entry_price, None);
        assert_eq!(
            Position::parse(&json!({"symbol": "SOLUSDC"}))
                .unwrap_err()
                .what,
            "positionAmt"
        );
    }

    #[test]
    fn commission_brackets_configuration_and_modes_parse() {
        let rates = FuturesCommission::parse(&json!({
            "symbol": "SOLUSDC", "makerCommissionRate": "0.000000",
            "takerCommissionRate": "0.000400", "rpiCommissionRate": "0.00005"
        }))
        .unwrap();
        assert_eq!(rates.maker, d("0"));
        assert_eq!(rates.taker, d("0.0004"));
        assert_eq!(rates.rpi, Some(d("0.00005")));
        assert_eq!(
            FuturesCommission::parse(
                &json!({"symbol": "SOLUSDC", "makerCommissionRate": "0"})
            )
            .unwrap_err()
            .what,
            "takerCommissionRate"
        );

        let bracket = json!({
            "symbol": "SOLUSDC", "notionalCoef": 1.5,
            "brackets": [
                {"bracket": 1, "initialLeverage": 75, "notionalCap": 10000, "notionalFloor": 0, "maintMarginRatio": 0.005, "cum": 0.0},
                {"bracket": 2, "initialLeverage": 50, "notionalCap": 50000, "notionalFloor": 10000, "maintMarginRatio": 0.0065, "cum": 15.0}
            ]
        });
        let one = SymbolBrackets::parse_any(&bracket).unwrap();
        let many = SymbolBrackets::parse_any(&json!([bracket])).unwrap();
        assert_eq!(one, many);
        assert_eq!(one[0].max_leverage(), Some(75));
        assert_eq!(one[0].brackets[1].maint_margin_ratio, d("0.0065"));
        assert_eq!(one[0].brackets[1].notional_floor, d("10000"));

        let config = AccountConfig::parse(&json!({
            "feeTier": 0, "canTrade": true, "canDeposit": true, "canWithdraw": true,
            "dualSidePosition": false, "updateTime": 0, "multiAssetsMargin": false, "tradeGroupId": -1
        }))
        .unwrap();
        assert!(
            config.can_trade && !config.dual_side_position && !config.multi_assets_margin
        );
        assert_eq!(
            AccountConfig::parse(&json!({"canTrade": true}))
                .unwrap_err()
                .what,
            "dualSidePosition"
        );

        let symbols = SymbolConfig::parse_list(&json!([{
            "symbol": "SOLUSDC", "marginType": "CROSSED", "isAutoAddMargin": false,
            "leverage": 5, "maxNotionalValue": "1000000"
        }]))
        .unwrap();
        assert!(symbols[0].is_cross());
        assert_eq!(symbols[0].leverage, 5);
    }

    #[test]
    fn trades_mark_price_and_countdown_parse() {
        let trades = FuturesTrade::parse_list(&json!([{
            "buyer": false, "commission": "-0.07819010", "commissionAsset": "USDC",
            "id": 698759, "maker": true, "orderId": 25851813, "price": "150.30",
            "qty": "1", "quoteQty": "150.30", "realizedPnl": "-0.91539999",
            "side": "SELL", "positionSide": "BOTH", "symbol": "SOLUSDC", "time": 1569514978020u64
        }]))
        .unwrap();
        assert_eq!(trades[0].commission, Some(d("-0.0781901")));
        assert_eq!(trades[0].realized_pnl, Some(d("-0.91539999")));
        assert!(trades[0].maker && !trades[0].buyer);
        let lean = FuturesTrade::parse(&json!({
            "id": 1, "orderId": 2, "symbol": "SOLUSDC", "price": "1", "qty": "1", "time": 3
        }))
        .unwrap();
        assert_eq!(lean.commission, None);
        assert_eq!(
            FuturesTrade::parse(
                &json!({"id": 1, "orderId": 2, "symbol": "S", "price": "1"})
            )
            .unwrap_err()
            .what,
            "qty"
        );

        let mark = MarkPrice::parse(&json!({
            "symbol": "SOLUSDC", "markPrice": "150.71", "indexPrice": "150.69",
            "lastFundingRate": "0.0001", "nextFundingTime": 1597392000000u64, "time": 1597370495002u64
        }))
        .unwrap();
        assert_eq!(mark.mark_price, d("150.71"));

        assert_eq!(
            Countdown::parse(&json!({"symbol": "SOLUSDC", "countdownTime": "120000"}))
                .unwrap()
                .countdown_ms,
            120_000
        );
        assert_eq!(
            Countdown::parse(&json!({"symbol": "SOLUSDC", "countdownTime": 0}))
                .unwrap()
                .countdown_ms,
            0
        );
        assert_eq!(
            Countdown::parse(&json!({"symbol": "SOLUSDC"}))
                .unwrap_err()
                .what,
            "countdownTime"
        );
    }
}
