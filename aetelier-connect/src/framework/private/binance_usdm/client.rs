use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, watch};

use super::account::{
    AccountConfig, Countdown, FuturesAccount, FuturesBalance, FuturesCommission,
    FuturesTrade, MarkPrice, Position, SymbolBrackets, SymbolConfig,
};
use super::events::FuturesEvent;
use super::order::{
    AlgoCancel, AlgoOrder, AlgoRef, AlgoReport, FuturesOrder, FuturesOrderReport,
    ModifyOrder, order_ref_params,
};
use super::stream::{
    EventStream, KEEPALIVE_INTERVAL, STREAM_BASE, StreamConfig, TESTNET_STREAM_BASE,
};
use super::symbol::{FuturesFilters, FuturesSymbol};
use crate::clients::disconnect::WssExitReason;
use crate::framework::private::api::RateLimit;
use crate::framework::private::budget::{SharedBudget, WindowUsage, futures_method_cost};
use crate::framework::private::request::{
    HistoryQuery, OrderRef, ParseError, RequestError, required, text,
};
use crate::framework::private::rest::{RestConfig, RestSecurity, SignedRest};
use crate::framework::private::session::{
    ApiFailure, ApiSession, CLOSE_ALL_ATTEMPTS, OrderFailure, REQUEST_TIMEOUT, Security,
    SessionConfig, SessionState, accepted_unread,
};
use crate::framework::private::sign::KeyMaterial;
use crate::framework::private::symbol::{BookTicker, PriceTicker};

pub const VENUE: &str = "binance-usdm";
pub const WS_ENDPOINT: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
pub const REST_BASE: &str = "https://fapi.binance.com";
pub const TESTNET_WS_ENDPOINT: &str = "wss://testnet.binancefuture.com/ws-fapi/v1";
pub const TESTNET_REST_BASE: &str = "https://demo-fapi.binance.com";
pub const CLOCK_METHOD: &str = "session.status";
pub const NOTHING_TO_CANCEL: i64 = -2011;

#[derive(Debug, Clone)]
pub struct FuturesConfig {
    pub ws_endpoint: String,
    pub rest_base: String,
    pub stream_base: String,
    pub venue: String,
    pub request_timeout: Duration,
    pub recv_window_ms: Option<u64>,
    pub keepalive_interval: Duration,
}

impl FuturesConfig {
    pub fn new(
        ws_endpoint: impl Into<String>,
        rest_base: impl Into<String>,
        stream_base: impl Into<String>,
    ) -> Self {
        Self {
            ws_endpoint: ws_endpoint.into(),
            rest_base: rest_base.into(),
            stream_base: stream_base.into(),
            venue: VENUE.to_string(),
            request_timeout: REQUEST_TIMEOUT,
            recv_window_ms: None,
            keepalive_interval: KEEPALIVE_INTERVAL,
        }
    }

    pub fn production() -> Self {
        Self::new(WS_ENDPOINT, REST_BASE, STREAM_BASE)
    }

    pub fn testnet() -> Self {
        Self::new(TESTNET_WS_ENDPOINT, TESTNET_REST_BASE, TESTNET_STREAM_BASE)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FuturesCloseAll {
    pub orders: Result<(), OrderFailure>,
    pub algo_orders: Result<(), OrderFailure>,
    pub remaining: Result<Vec<FuturesOrderReport>, OrderFailure>,
    pub remaining_algo: Result<Vec<AlgoReport>, OrderFailure>,
    pub attempts: u8,
}

impl FuturesCloseAll {
    pub fn is_clean(&self) -> bool {
        matches!(&self.remaining, Ok(left) if left.is_empty())
            && matches!(&self.remaining_algo, Ok(left) if left.is_empty())
    }
}

pub struct FuturesClient {
    ws: ApiSession,
    rest: SignedRest,
    stream: StreamConfig,
}

impl fmt::Debug for FuturesClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FuturesClient")
            .field("ws", &self.ws)
            .field("rest", &self.rest)
            .field("stream", &self.stream)
            .finish()
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn with_symbol(symbol: Option<&str>) -> Vec<(&'static str, String)> {
    symbol
        .map(|symbol| vec![("symbol", symbol.to_string())])
        .unwrap_or_default()
}

fn nothing_to_cancel(failure: &ApiFailure) -> bool {
    matches!(failure, ApiFailure::Rejected(error) if error.code == Some(NOTHING_TO_CANCEL))
}

impl FuturesClient {
    pub fn connect(
        config: FuturesConfig,
        material: KeyMaterial,
    ) -> Result<Self, ApiFailure> {
        let material = Arc::new(material);
        let mut session = SessionConfig::new(config.ws_endpoint);
        session.venue = config.venue.clone();
        session.request_timeout = config.request_timeout;
        session.recv_window_ms = config.recv_window_ms;
        session.clock_method = CLOCK_METHOD.to_string();
        session.cost = futures_method_cost;
        let mut stream = StreamConfig::new(config.stream_base, config.venue.clone());
        stream.keepalive_interval = config.keepalive_interval;
        let mut rest_config = RestConfig::new(config.rest_base, config.venue);
        rest_config.request_timeout = config.request_timeout;
        rest_config.recv_window_ms = config.recv_window_ms;
        let budget = SharedBudget::new();
        let rest =
            SignedRest::with_budget(rest_config, Arc::clone(&material), budget.clone())?;
        let (ws, mut events) = ApiSession::connect_with_budget(session, material, budget);
        tokio::spawn(async move { while events.recv().await.is_some() {} });
        Ok(Self { ws, rest, stream })
    }

    pub fn subscribe_events(&self) -> (EventStream, mpsc::Receiver<FuturesEvent>) {
        EventStream::open(self.stream.clone(), self.ws.caller())
    }

    pub fn rest(&self) -> &SignedRest {
        &self.rest
    }

    pub fn state(&self) -> SessionState {
        self.ws.state()
    }

    pub fn state_changes(&self) -> watch::Receiver<SessionState> {
        self.ws.state_changes()
    }

    pub fn is_logged_on(&self) -> bool {
        self.ws.is_logged_on()
    }

    pub async fn ws_call(
        &self,
        method: &str,
        params: Map<String, Value>,
        security: Security,
    ) -> Result<Value, ApiFailure> {
        self.ws.call(method, params, security).await
    }

    pub fn venue_time_ms(&self) -> u64 {
        self.rest.venue_time_ms()
    }

    pub fn budget(&self) -> Vec<WindowUsage> {
        self.ws.budget()
    }

    pub async fn sync_clock(&self) -> Result<i64, ApiFailure> {
        self.rest.sync_clock("/fapi/v1/time").await
    }

    pub async fn logon(&self) -> Result<Value, ApiFailure> {
        self.ws.logon().await
    }

    pub async fn drain(self) -> WssExitReason {
        self.ws.drain().await
    }

    async fn exchange_info(&self) -> Result<Value, ApiFailure> {
        let info = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/exchangeInfo",
                &[],
                RestSecurity::Public,
                1,
            )
            .await?;
        let limits: Vec<RateLimit> = info
            .get("rateLimits")
            .and_then(|limits| serde_json::from_value(limits.clone()).ok())
            .unwrap_or_default();
        self.rest.declare(&limits);
        self.ws.declare_rate_limits(&limits);
        Ok(info)
    }

    pub async fn symbols(&self) -> Result<Vec<FuturesSymbol>, OrderFailure> {
        let info = self.exchange_info().await?;
        Ok(FuturesSymbol::parse_exchange_info(&info)?)
    }

    pub async fn symbol(&self, symbol: &str) -> Result<FuturesSymbol, OrderFailure> {
        self.symbols()
            .await?
            .into_iter()
            .find(|found| found.symbol == symbol)
            .ok_or_else(|| OrderFailure::Parse(ParseError::new("symbols")))
    }

    pub async fn price(&self, symbol: &str) -> Result<PriceTicker, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self
            .ws
            .call("ticker.price", params, Security::Public)
            .await?;
        Ok(PriceTicker::parse(&result)?)
    }

    pub async fn book_ticker(&self, symbol: &str) -> Result<BookTicker, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self
            .ws
            .call("ticker.book", params, Security::Public)
            .await?;
        Ok(BookTicker::parse(&result)?)
    }

    pub async fn mark_price(&self, symbol: &str) -> Result<MarkPrice, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/premiumIndex",
                &with_symbol(Some(symbol)),
                RestSecurity::Public,
                1,
            )
            .await?;
        Ok(MarkPrice::parse(&result)?)
    }

    pub async fn place_order(
        &self,
        order: &FuturesOrder,
        filters: Option<&FuturesFilters>,
        mark_price: Option<Decimal>,
    ) -> Result<FuturesOrderReport, OrderFailure> {
        let client_id = order.require_client_order_id()?;
        if let Some(filters) = filters {
            filters
                .check(order, mark_price)
                .map_err(RequestError::Filter)?;
        }
        let params = order.params()?;
        let result = self
            .ws
            .call("order.place", params, Security::Signed)
            .await?;
        FuturesOrderReport::parse(&result).map_err(accepted_unread(client_id))
    }

    pub async fn test_order(&self, order: &FuturesOrder) -> Result<Value, OrderFailure> {
        let params = order.params()?;
        let owned: Vec<(String, String)> = params
            .iter()
            .map(|(key, value)| (key.clone(), scalar(value)))
            .collect();
        let pairs: Vec<(&str, String)> = owned
            .iter()
            .map(|(key, value)| (key.as_str(), value.clone()))
            .collect();
        Ok(self
            .rest
            .send(
                Method::POST,
                "/fapi/v1/order/test",
                &pairs,
                RestSecurity::Signed,
                1,
            )
            .await?)
    }

    pub async fn modify_order(
        &self,
        modify: &ModifyOrder,
    ) -> Result<FuturesOrderReport, OrderFailure> {
        let result = self
            .ws
            .call("order.modify", modify.params(), Security::Signed)
            .await?;
        Ok(FuturesOrderReport::parse(&result)?)
    }

    pub async fn cancel_order(
        &self,
        symbol: &str,
        by: &OrderRef,
    ) -> Result<FuturesOrderReport, OrderFailure> {
        let result = self
            .ws
            .call(
                "order.cancel",
                order_ref_params(symbol, by),
                Security::Signed,
            )
            .await?;
        Ok(FuturesOrderReport::parse(&result)?)
    }

    pub async fn order_status(
        &self,
        symbol: &str,
        by: &OrderRef,
    ) -> Result<FuturesOrderReport, OrderFailure> {
        let result = self
            .ws
            .call(
                "order.status",
                order_ref_params(symbol, by),
                Security::Signed,
            )
            .await?;
        Ok(FuturesOrderReport::parse(&result)?)
    }

    pub async fn open_orders(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<FuturesOrderReport>, OrderFailure> {
        let weight = if symbol.is_some() { 1 } else { 40 };
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/openOrders",
                &with_symbol(symbol),
                RestSecurity::Signed,
                weight,
            )
            .await?;
        Ok(FuturesOrderReport::parse_list(&result)?)
    }

    pub async fn cancel_all(&self, symbol: &str) -> Result<(), OrderFailure> {
        let outcome = self
            .rest
            .send(
                Method::DELETE,
                "/fapi/v1/allOpenOrders",
                &with_symbol(Some(symbol)),
                RestSecurity::Signed,
                1,
            )
            .await;
        match outcome {
            Ok(_) => Ok(()),
            Err(failure) if nothing_to_cancel(&failure) => Ok(()),
            Err(failure) => Err(failure.into()),
        }
    }

    pub async fn place_algo_order(
        &self,
        order: &AlgoOrder,
    ) -> Result<AlgoReport, OrderFailure> {
        let client_id = order.require_client_algo_id()?;
        let params = order.params()?;
        let result = self
            .ws
            .call("algoOrder.place", params, Security::Signed)
            .await?;
        AlgoReport::parse(&result).map_err(accepted_unread(client_id))
    }

    pub async fn cancel_algo_order(
        &self,
        by: &AlgoRef,
    ) -> Result<AlgoCancel, OrderFailure> {
        let mut params = Map::new();
        by.insert(&mut params);
        let result = self
            .ws
            .call("algoOrder.cancel", params, Security::Signed)
            .await?;
        Ok(AlgoCancel::parse(&result)?)
    }

    pub async fn open_algo_orders(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<AlgoReport>, OrderFailure> {
        let weight = if symbol.is_some() { 1 } else { 40 };
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/openAlgoOrders",
                &with_symbol(symbol),
                RestSecurity::Signed,
                weight,
            )
            .await?;
        Ok(AlgoReport::parse_list(&result)?)
    }

    pub async fn cancel_all_algo_orders(&self, symbol: &str) -> Result<(), OrderFailure> {
        let outcome = self
            .rest
            .send(
                Method::DELETE,
                "/fapi/v1/algoOpenOrders",
                &with_symbol(Some(symbol)),
                RestSecurity::Signed,
                1,
            )
            .await;
        match outcome {
            Ok(_) => Ok(()),
            Err(failure) if nothing_to_cancel(&failure) => Ok(()),
            Err(failure) => Err(failure.into()),
        }
    }

    pub async fn close_all_orders(&self, symbol: &str) -> FuturesCloseAll {
        let mut attempts = 0u8;
        loop {
            attempts += 1;
            let orders = self.cancel_all(symbol).await;
            let algo_orders = self.cancel_all_algo_orders(symbol).await;
            let remaining = self.open_orders(Some(symbol)).await;
            let remaining_algo = self.open_algo_orders(Some(symbol)).await;
            let swept = FuturesCloseAll {
                orders,
                algo_orders,
                remaining,
                remaining_algo,
                attempts,
            };
            if swept.is_clean() || attempts >= CLOSE_ALL_ATTEMPTS {
                return swept;
            }
        }
    }

    pub async fn countdown_cancel(
        &self,
        symbol: &str,
        countdown_ms: u64,
    ) -> Result<Countdown, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::POST,
                "/fapi/v1/countdownCancelAll",
                &[
                    ("symbol", symbol.to_string()),
                    ("countdownTime", countdown_ms.to_string()),
                ],
                RestSecurity::Signed,
                10,
            )
            .await?;
        Ok(Countdown::parse(&result)?)
    }

    pub async fn account(&self) -> Result<FuturesAccount, OrderFailure> {
        let result = self
            .ws
            .call("v2/account.status", Map::new(), Security::Signed)
            .await?;
        Ok(FuturesAccount::parse(&result)?)
    }

    pub async fn balances(&self) -> Result<Vec<FuturesBalance>, OrderFailure> {
        let result = self
            .ws
            .call("v2/account.balance", Map::new(), Security::Signed)
            .await?;
        Ok(FuturesBalance::parse_list(&result)?)
    }

    pub async fn positions(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<Position>, OrderFailure> {
        let mut params = Map::new();
        if let Some(symbol) = symbol {
            params.insert("symbol".into(), json!(symbol));
        }
        let result = self
            .ws
            .call("v2/account.position", params, Security::Signed)
            .await?;
        Ok(Position::parse_list(&result)?)
    }

    pub async fn user_trades(
        &self,
        symbol: &str,
        order_id: Option<u64>,
        query: &HistoryQuery,
    ) -> Result<Vec<FuturesTrade>, OrderFailure> {
        let mut pairs = vec![("symbol", symbol.to_string())];
        if let Some(order_id) = order_id {
            pairs.push(("orderId", order_id.to_string()));
        }
        if let Some(from) = query.from_id {
            pairs.push(("fromId", from.to_string()));
        }
        if let Some(start) = query.start_time {
            pairs.push(("startTime", start.to_string()));
        }
        if let Some(end) = query.end_time {
            pairs.push(("endTime", end.to_string()));
        }
        if let Some(limit) = query.limit {
            pairs.push(("limit", limit.to_string()));
        }
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/userTrades",
                &pairs,
                RestSecurity::Signed,
                5,
            )
            .await?;
        Ok(FuturesTrade::parse_list(&result)?)
    }

    pub async fn commission_rate(
        &self,
        symbol: &str,
    ) -> Result<FuturesCommission, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/commissionRate",
                &with_symbol(Some(symbol)),
                RestSecurity::Signed,
                20,
            )
            .await?;
        Ok(FuturesCommission::parse(&result)?)
    }

    pub async fn leverage_brackets(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<SymbolBrackets>, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/leverageBracket",
                &with_symbol(symbol),
                RestSecurity::Signed,
                1,
            )
            .await?;
        Ok(SymbolBrackets::parse_any(&result)?)
    }

    pub async fn account_config(&self) -> Result<AccountConfig, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/accountConfig",
                &[],
                RestSecurity::Signed,
                5,
            )
            .await?;
        Ok(AccountConfig::parse(&result)?)
    }

    pub async fn symbol_config(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<SymbolConfig>, OrderFailure> {
        let result = self
            .rest
            .send(
                Method::GET,
                "/fapi/v1/symbolConfig",
                &with_symbol(symbol),
                RestSecurity::Signed,
                5,
            )
            .await?;
        Ok(SymbolConfig::parse_list(&result)?)
    }

    pub async fn start_user_stream(&self) -> Result<String, OrderFailure> {
        let result = self
            .ws
            .call("userDataStream.start", Map::new(), Security::ApiKey)
            .await?;
        Ok(required(text(&result, "listenKey"), "listenKey")?)
    }

    pub async fn keepalive_user_stream(&self) -> Result<String, OrderFailure> {
        let result = self
            .ws
            .call("userDataStream.ping", Map::new(), Security::ApiKey)
            .await?;
        Ok(required(text(&result, "listenKey"), "listenKey")?)
    }

    pub async fn close_user_stream(&self) -> Result<(), OrderFailure> {
        self.ws
            .call("userDataStream.stop", Map::new(), Security::ApiKey)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::protocol::Message;

    use crate::framework::private::binance_usdm::order::{
        AlgoKind, AlgoSize, AlgoStatus, FuturesTimeInForce,
    };
    use crate::framework::private::budget::LimitKind;
    use crate::framework::private::request::{OrderStatus, Side};
    use crate::framework::private::session::now_ms;
    use crate::framework::private::sign::{ApiKey, Ed25519Signer, HmacSigner, Signer};

    const SEED: [u8; 32] = [9u8; 32];

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn ed25519() -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Ed25519(Ed25519Signer::from_seed(&SEED)),
        }
    }

    fn hmac() -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Hmac(HmacSigner::new(b"secret".to_vec())),
        }
    }

    fn reply(id: &Value, result: Value) -> String {
        json!({
            "id": id,
            "status": 200,
            "result": result,
            "rateLimits": [
                { "rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 2400, "count": 20 },
                { "rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 300, "count": 1 }
            ]
        })
        .to_string()
    }

    fn rejection(id: &Value, status: u16, code: i64, msg: &str) -> String {
        json!({ "id": id, "status": status, "error": { "code": code, "msg": msg } })
            .to_string()
    }

    fn order_answer(params: &Value, order_id: u64, status: &str) -> Value {
        json!({
            "orderId": params.get("orderId").cloned().unwrap_or(json!(order_id)),
            "symbol": params.get("symbol").cloned().unwrap_or(json!("SOLUSDC")),
            "status": status,
            "clientOrderId": params
                .get("newClientOrderId")
                .or_else(|| params.get("origClientOrderId"))
                .cloned()
                .unwrap_or(json!("srv-1")),
            "price": params.get("price").cloned().unwrap_or(json!("148.50")),
            "avgPrice": "0.00",
            "origQty": params.get("quantity").cloned().unwrap_or(json!("0.05")),
            "executedQty": "0",
            "cumQty": "0",
            "cumQuote": "0",
            "timeInForce": params.get("timeInForce").cloned().unwrap_or(json!("GTX")),
            "type": params.get("type").cloned().unwrap_or(json!("LIMIT")),
            "reduceOnly": false,
            "closePosition": false,
            "side": params.get("side").cloned().unwrap_or(json!("BUY")),
            "positionSide": "BOTH",
            "stopPrice": "0",
            "workingType": "CONTRACT_PRICE",
            "priceProtect": false,
            "origType": "LIMIT",
            "priceMatch": "NONE",
            "selfTradePreventionMode": "NONE",
            "goodTillDate": 0,
            "updateTime": now_ms()
        })
    }

    async fn mock_ws() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    let mut logged_on = false;
                    while let Some(Ok(message)) = ws.next().await {
                        let Message::Text(text) = message else {
                            continue;
                        };
                        let v: Value = serde_json::from_str(&text).unwrap();
                        let id = v["id"].clone();
                        let method = v["method"].as_str().unwrap_or_default().to_string();
                        let params = v.get("params").cloned().unwrap_or(json!({}));
                        let signed = params.get("signature").is_some()
                            && params.get("apiKey").is_some()
                            && params.get("timestamp").is_some();
                        let keyed = logged_on || params.get("apiKey").is_some();
                        let allowed = if logged_on {
                            params.get("signature").is_none()
                                && params.get("timestamp").is_some()
                        } else {
                            signed
                        };
                        let out = match method.as_str() {
                            "session.status" => reply(
                                &id,
                                json!({ "apiKey": Value::Null, "serverTime": now_ms() + 2_000 }),
                            ),
                            "session.logon" => {
                                if signed {
                                    logged_on = true;
                                    reply(
                                        &id,
                                        json!({
                                            "apiKey": params["apiKey"],
                                            "authorizedSince": now_ms(),
                                            "connectedSince": now_ms(),
                                            "returnRateLimits": true,
                                            "serverTime": now_ms()
                                        }),
                                    )
                                } else {
                                    rejection(&id, 400, -1102, "signature missing")
                                }
                            }
                            "ticker.price" => reply(
                                &id,
                                json!({ "symbol": params["symbol"], "price": "150.00", "time": now_ms() }),
                            ),
                            "ticker.book" => reply(
                                &id,
                                json!({
                                    "lastUpdateId": 1, "symbol": params["symbol"],
                                    "bidPrice": "149.99", "bidQty": "12", "askPrice": "150.01",
                                    "askQty": "9", "time": now_ms()
                                }),
                            ),
                            "userDataStream.start" | "userDataStream.ping" => {
                                if keyed && params.get("signature").is_none() {
                                    reply(&id, json!({ "listenKey": "lk-1" }))
                                } else {
                                    rejection(&id, 401, -2015, "key missing or signed")
                                }
                            }
                            "userDataStream.stop" => reply(&id, json!({})),
                            _ if !allowed => rejection(
                                &id,
                                401,
                                -2015,
                                "Invalid API-key, IP, or permissions for action.",
                            ),
                            "order.place" => {
                                if params["symbol"] == "UNREAD" {
                                    reply(
                                        &id,
                                        json!({
                                            "orderId": 502, "symbol": "UNREAD",
                                            "clientOrderId": params["newClientOrderId"],
                                            "status": "NEW"
                                        }),
                                    )
                                } else {
                                    reply(&id, order_answer(&params, 501, "NEW"))
                                }
                            }
                            "algoOrder.place" if params["symbol"] == "UNREAD" => reply(
                                &id,
                                json!({ "clientAlgoId": params["clientAlgoId"] }),
                            ),
                            "order.modify" => {
                                reply(&id, order_answer(&params, 501, "NEW"))
                            }
                            "order.status" => {
                                reply(&id, order_answer(&params, 501, "PARTIALLY_FILLED"))
                            }
                            "order.cancel" => {
                                reply(&id, order_answer(&params, 501, "CANCELED"))
                            }
                            "algoOrder.place" => reply(
                                &id,
                                json!({
                                    "algoId": 77, "clientAlgoId": params["clientAlgoId"],
                                    "algoType": "CONDITIONAL", "orderType": params["type"],
                                    "symbol": params["symbol"], "side": params["side"],
                                    "positionSide": "BOTH", "timeInForce": "GTC",
                                    "quantity": params.get("quantity").cloned().unwrap_or(json!("0")),
                                    "algoStatus": "NEW", "triggerPrice": params["triggerPrice"],
                                    "price": "0", "workingType": params.get("workingType").cloned().unwrap_or(json!("CONTRACT_PRICE")),
                                    "closePosition": params.get("closePosition").is_some(),
                                    "priceProtect": false, "reduceOnly": false,
                                    "createTime": now_ms(), "updateTime": now_ms(), "triggerTime": 0
                                }),
                            ),
                            "algoOrder.cancel" => reply(
                                &id,
                                json!({
                                    "algoId": params.get("algoId").cloned().unwrap_or(json!(77)),
                                    "clientAlgoId": params.get("clientAlgoId").cloned().unwrap_or(json!("stop-1")),
                                    "code": "200", "msg": "success"
                                }),
                            ),
                            "v2/account.status" => reply(
                                &id,
                                json!({
                                    "totalWalletBalance": "100.5", "totalMarginBalance": "100.5",
                                    "availableBalance": "90.25", "totalInitialMargin": "10.25",
                                    "assets": [{ "asset": "USDC", "walletBalance": "100.5", "availableBalance": "90.25" }],
                                    "positions": [{ "symbol": "SOLUSDC", "positionSide": "BOTH", "positionAmt": "0.05" }]
                                }),
                            ),
                            "v2/account.balance" => reply(
                                &id,
                                json!([{ "asset": "USDC", "balance": "100.5", "availableBalance": "90.25", "marginAvailable": true }]),
                            ),
                            "v2/account.position" => reply(
                                &id,
                                json!([{
                                    "symbol": params.get("symbol").cloned().unwrap_or(json!("SOLUSDC")),
                                    "positionSide": "BOTH", "positionAmt": "0.05", "entryPrice": "148.5",
                                    "markPrice": "150", "unRealizedProfit": "0.075"
                                }]),
                            ),
                            _ => rejection(&id, 400, -1100, "unknown method"),
                        };
                        if ws.send(Message::Text(out.into())).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        format!("ws://{addr}")
    }

    #[derive(Default)]
    struct RestState {
        requests: Mutex<Vec<String>>,
        sweeps: AtomicUsize,
        algo_sweeps: AtomicUsize,
    }

    impl RestState {
        fn seen(&self, needle: &str) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line.contains(needle))
                .cloned()
                .collect()
        }
    }

    fn open_order(symbol: &str, order_id: u64) -> Value {
        order_answer(
            &json!({ "symbol": symbol, "newClientOrderId": format!("open-{order_id}") }),
            order_id,
            "NEW",
        )
    }

    fn rest_answer(
        method: &str,
        path: &str,
        query: &str,
        state: &RestState,
    ) -> (u16, Value) {
        let symbol = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("symbol="))
            .unwrap_or("SOLUSDC")
            .to_string();
        let sweeps = state.sweeps.load(Ordering::Relaxed);
        match (method, path) {
            ("GET", "/fapi/v1/time") => (200, json!({ "serverTime": now_ms() + 2_000 })),
            ("GET", "/fapi/v1/exchangeInfo") => (
                200,
                json!({
                    "rateLimits": [
                        { "rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 2400 },
                        { "rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 300 },
                        { "rateLimitType": "ORDERS", "interval": "MINUTE", "intervalNum": 1, "limit": 1200 }
                    ],
                    "symbols": [{
                        "symbol": "SOLUSDC", "pair": "SOLUSDC", "contractType": "PERPETUAL",
                        "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "USDC", "marginAsset": "USDC",
                        "pricePrecision": 4, "quantityPrecision": 2, "triggerProtect": "0.0500",
                        "orderTypes": ["LIMIT", "MARKET"], "timeInForce": ["GTC", "GTX"],
                        "filters": [
                            { "filterType": "PRICE_FILTER", "minPrice": "0.42", "maxPrice": "6857", "tickSize": "0.01" },
                            { "filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "1000000", "stepSize": "0.01" },
                            { "filterType": "MIN_NOTIONAL", "notional": "5" },
                            { "filterType": "PERCENT_PRICE", "multiplierUp": "1.05", "multiplierDown": "0.95", "multiplierDecimal": "4" },
                            { "filterType": "MAX_NUM_ORDERS", "limit": 200 }
                        ]
                    }]
                }),
            ),
            ("GET", "/fapi/v1/premiumIndex") => (
                200,
                json!({ "symbol": symbol, "markPrice": "150.10", "indexPrice": "150.05", "lastFundingRate": "0.0001", "nextFundingTime": 1, "time": 2 }),
            ),
            ("GET", "/fapi/v1/openOrders") => {
                let open = match symbol.as_str() {
                    "RESIDUAL" if sweeps >= 2 => json!([]),
                    "RESIDUAL" => json!([open_order("RESIDUAL", 9)]),
                    "NOCANCEL" => json!([open_order("NOCANCEL", 7)]),
                    _ if sweeps >= 1 => json!([]),
                    _ => json!([open_order(&symbol, 1), open_order(&symbol, 2)]),
                };
                (200, open)
            }
            ("DELETE", "/fapi/v1/allOpenOrders") => {
                state.sweeps.fetch_add(1, Ordering::Relaxed);
                if symbol == "EMPTY" {
                    (400, json!({ "code": -2011, "msg": "Unknown order sent." }))
                } else if symbol == "NOCANCEL" {
                    (400, json!({ "code": -1121, "msg": "Invalid symbol." }))
                } else {
                    (
                        200,
                        json!({ "code": 200, "msg": "The operation of cancel all open order is done." }),
                    )
                }
            }
            ("GET", "/fapi/v1/openAlgoOrders") => {
                if state.algo_sweeps.load(Ordering::Relaxed) >= 1 {
                    (200, json!([]))
                } else {
                    (
                        200,
                        json!([{ "algoId": 77, "clientAlgoId": "stop-1", "symbol": symbol, "algoStatus": "NEW", "orderType": "STOP_MARKET", "closePosition": true }]),
                    )
                }
            }
            ("DELETE", "/fapi/v1/algoOpenOrders") => {
                state.algo_sweeps.fetch_add(1, Ordering::Relaxed);
                (200, json!({ "code": 200, "msg": "success" }))
            }
            ("GET", "/fapi/v1/userTrades") => (
                200,
                json!([{
                    "buyer": true, "commission": "0", "commissionAsset": "USDC", "id": 31, "maker": true,
                    "orderId": 501, "price": "148.50", "qty": "0.05", "quoteQty": "7.425",
                    "realizedPnl": "0", "side": "BUY", "positionSide": "BOTH", "symbol": symbol, "time": 5
                }]),
            ),
            ("GET", "/fapi/v1/commissionRate") => (
                200,
                json!({ "symbol": symbol, "makerCommissionRate": "0.000000", "takerCommissionRate": "0.000400" }),
            ),
            ("GET", "/fapi/v1/leverageBracket") => (
                200,
                json!([{ "symbol": symbol, "brackets": [
                    { "bracket": 1, "initialLeverage": 5, "notionalCap": 50000, "notionalFloor": 0, "maintMarginRatio": 0.005, "cum": 0.0 }
                ] }]),
            ),
            ("GET", "/fapi/v1/accountConfig") => (
                200,
                json!({ "feeTier": 0, "canTrade": true, "dualSidePosition": false, "multiAssetsMargin": false, "updateTime": 0 }),
            ),
            ("GET", "/fapi/v1/symbolConfig") => (
                200,
                json!([{ "symbol": symbol, "marginType": "CROSSED", "isAutoAddMargin": false, "leverage": 5, "maxNotionalValue": "50000" }]),
            ),
            ("POST", "/fapi/v1/countdownCancelAll") => {
                let countdown = query
                    .split('&')
                    .find_map(|pair| pair.strip_prefix("countdownTime="))
                    .unwrap_or("0")
                    .to_string();
                (200, json!({ "symbol": symbol, "countdownTime": countdown }))
            }
            ("POST", "/fapi/v1/order/test") => (200, json!({})),
            _ => (404, json!({ "code": -1, "msg": "no route" })),
        }
    }

    async fn mock_rest() -> (String, Arc<RestState>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(RestState::default());
        let served = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&served);
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 2048];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => head.extend_from_slice(&buf[..read]),
                        }
                    }
                    let request = String::from_utf8_lossy(&head).to_string();
                    let first = request.lines().next().unwrap_or_default().to_string();
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_string();
                    let target = parts.next().unwrap_or_default().to_string();
                    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                    let keyed = request
                        .to_ascii_lowercase()
                        .contains("x-mbx-apikey: test-key");
                    state
                        .requests
                        .lock()
                        .unwrap()
                        .push(format!("{method} {target} key={keyed}"));
                    let used = 10 + state.requests.lock().unwrap().len();
                    let (status, body) = rest_answer(&method, path, query, &state);
                    let body = body.to_string();
                    let answer = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\nX-MBX-USED-WEIGHT-1M: {used}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(answer.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), state)
    }

    async fn connected(
        material: KeyMaterial,
        venue: &str,
    ) -> (FuturesClient, Arc<RestState>) {
        let ws = mock_ws().await;
        let (rest, state) = mock_rest().await;
        let mut config = FuturesConfig::new(ws, rest, "ws://127.0.0.1:9");
        config.venue = venue.to_string();
        config.request_timeout = Duration::from_millis(1_500);
        (FuturesClient::connect(config, material).unwrap(), state)
    }

    #[tokio::test]
    async fn the_clock_and_the_rules_come_from_rest_and_feed_one_budget() {
        let (client, state) = connected(ed25519(), "futures_test_rules").await;
        let offset = client.sync_clock().await.unwrap();
        assert!((1_000..=3_000).contains(&offset), "offset {offset}");
        assert_eq!(client.ws.clock_offset_ms(), offset);
        assert_eq!(client.rest().clock_offset_ms(), offset);

        let sol = client.symbol("SOLUSDC").await.unwrap();
        assert!(sol.is_trading() && sol.is_perpetual());
        assert_eq!(sol.filters.max_num_orders, Some(200));
        assert!(matches!(
            client.symbol("NOPE").await.unwrap_err(),
            OrderFailure::Parse(_)
        ));
        let budget = client.budget();
        assert_eq!(budget.len(), 3);
        let weight = |usage: &[WindowUsage]| {
            usage
                .iter()
                .find(|w| w.key.kind == LimitKind::RequestWeight)
                .map(|w| (w.limit, w.used))
                .unwrap()
        };
        assert_eq!(weight(&budget), (2400, 13));
        client
            .ws_call("session.status", Map::new(), Security::Public)
            .await
            .unwrap();
        assert_eq!(weight(&client.budget()), (2400, 20));
        client.symbol("SOLUSDC").await.unwrap();
        assert_eq!(weight(&client.budget()), (2400, 21));

        let mark = client.mark_price("SOLUSDC").await.unwrap();
        assert_eq!(mark.mark_price, d("150.1"));
        let public = state.seen("/fapi/v1/time");
        assert!(public[0].ends_with("key=false") && !public[0].contains("signature"));
        client.drain().await;
    }

    #[tokio::test]
    async fn an_unread_placing_answer_is_accepted_with_its_client_id() {
        let (client, _state) = connected(ed25519(), "futures_test_unread").await;
        client.logon().await.unwrap();
        assert!(client.is_logged_on());

        let order = FuturesOrder::post_only("UNREAD", Side::Buy, d("0.05"), d("148.50"))
            .with_client_order_id("unread-1");
        match client.place_order(&order, None, None).await.unwrap_err() {
            OrderFailure::AcceptedUnread { client_id, error } => {
                assert_eq!(client_id, "unread-1");
                assert!(!error.what.is_empty());
            }
            other => panic!("expected an unread acceptance, got {other:?}"),
        }

        let stop = AlgoOrder::new(
            "UNREAD",
            Side::Sell,
            AlgoKind::StopMarket {
                trigger_price: d("120.5"),
            },
            AlgoSize::ClosePosition,
        )
        .with_client_algo_id("unread-2");
        match client.place_algo_order(&stop).await.unwrap_err() {
            OrderFailure::AcceptedUnread { client_id, .. } => {
                assert_eq!(client_id, "unread-2");
            }
            other => panic!("expected an unread acceptance, got {other:?}"),
        }

        let raw = client
            .ws_call("session.status", Map::new(), Security::Public)
            .await
            .unwrap();
        assert!(raw.is_object());
    }

    #[tokio::test]
    async fn orders_round_trip_over_the_websocket_api_after_a_logon() {
        let (client, _state) = connected(ed25519(), "futures_test_orders").await;
        client.logon().await.unwrap();
        assert_eq!(client.state(), SessionState::LoggedOn);
        let filters = client.symbol("SOLUSDC").await.unwrap().filters;
        let mark = Some(d("150"));

        let nameless =
            FuturesOrder::post_only("SOLUSDC", Side::Buy, d("0.05"), d("148.50"));
        assert_eq!(
            client.place_order(&nameless, None, None).await.unwrap_err(),
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );
        let order = nameless.with_client_order_id("order-1");
        let small = FuturesOrder::post_only("SOLUSDC", Side::Buy, d("0.01"), d("148.50"))
            .with_client_order_id("order-2");
        assert!(matches!(
            client
                .place_order(&small, Some(&filters), mark)
                .await
                .unwrap_err(),
            OrderFailure::Request(RequestError::Filter(_))
        ));

        let placed = client
            .place_order(&order, Some(&filters), mark)
            .await
            .unwrap();
        assert_eq!(placed.order_id, 501);
        assert_eq!(placed.client_order_id, "order-1");
        assert_eq!(placed.status, OrderStatus::New);
        assert_eq!(placed.time_in_force.as_deref(), Some("GTX"));
        assert_eq!(placed.price, d("148.5"));

        let modified = client
            .modify_order(&ModifyOrder {
                symbol: "SOLUSDC".into(),
                by: OrderRef::Id(501),
                side: Side::Buy,
                quantity: d("0.06"),
                price: d("148.40"),
            })
            .await
            .unwrap();
        assert_eq!(modified.orig_qty, d("0.06"));
        assert_eq!(modified.price, d("148.4"));

        let status = client
            .order_status("SOLUSDC", &OrderRef::ClientId("order-1".into()))
            .await
            .unwrap();
        assert_eq!(status.status, OrderStatus::PartiallyFilled);
        let canceled = client
            .cancel_order("SOLUSDC", &OrderRef::Id(501))
            .await
            .unwrap();
        assert_eq!(canceled.status, OrderStatus::Canceled);

        let backstop = AlgoOrder::new(
            "SOLUSDC",
            Side::Sell,
            AlgoKind::StopMarket {
                trigger_price: d("120.5"),
            },
            AlgoSize::ClosePosition,
        )
        .on_mark_price();
        assert_eq!(
            client.place_algo_order(&backstop).await.unwrap_err(),
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );
        let algo = client
            .place_algo_order(&backstop.with_client_algo_id("stop-1"))
            .await
            .unwrap();
        assert_eq!(algo.algo_id, 77);
        assert_eq!(algo.status, AlgoStatus::New);
        assert!(algo.close_position);
        assert_eq!(algo.working_type.as_deref(), Some("MARK_PRICE"));
        let gone = client.cancel_algo_order(&AlgoRef::Id(77)).await.unwrap();
        assert_eq!(gone.code.as_deref(), Some("200"));

        let account = client.account().await.unwrap();
        assert_eq!(account.available_balance, d("90.25"));
        assert_eq!(client.balances().await.unwrap()[0].asset, "USDC");
        let positions = client.positions(Some("SOLUSDC")).await.unwrap();
        assert!(positions[0].is_long());
        assert_eq!(positions[0].entry_price, Some(d("148.5")));

        assert_eq!(client.price("SOLUSDC").await.unwrap().price, d("150"));
        assert_eq!(
            client.book_ticker("SOLUSDC").await.unwrap().spread(),
            d("0.02")
        );
        assert_eq!(client.start_user_stream().await.unwrap(), "lk-1");
        assert_eq!(client.keepalive_user_stream().await.unwrap(), "lk-1");
        client.close_user_stream().await.unwrap();
        client.drain().await;
    }

    #[tokio::test]
    async fn an_hmac_key_signs_each_request_and_names_its_key_for_the_stream() {
        let (client, _state) = connected(hmac(), "futures_test_hmac").await;
        assert!(matches!(
            client.logon().await.unwrap_err(),
            ApiFailure::WrongKeyKind { .. }
        ));
        let order = FuturesOrder::limit(
            "SOLUSDC",
            Side::Sell,
            d("0.05"),
            d("151"),
            FuturesTimeInForce::Gtc,
        )
        .with_client_order_id("order-9");
        let placed = client.place_order(&order, None, None).await.unwrap();
        assert_eq!(placed.client_order_id, "order-9");
        assert_eq!(placed.side, Some(Side::Sell));
        assert_eq!(
            client.account().await.unwrap().total_wallet_balance,
            d("100.5")
        );
        assert_eq!(client.start_user_stream().await.unwrap(), "lk-1");
        client.drain().await;
    }

    #[tokio::test]
    async fn rest_calls_are_signed_keyed_and_typed() {
        let (client, state) = connected(hmac(), "futures_test_rest").await;
        let open = client.open_orders(Some("SOLUSDC")).await.unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(open[1].client_order_id, "open-2");

        let trades = client
            .user_trades(
                "SOLUSDC",
                Some(501),
                &HistoryQuery {
                    limit: Some(10),
                    ..HistoryQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(trades[0].order_id, 501);
        assert_eq!(trades[0].commission, Some(d("0")));

        let rates = client.commission_rate("SOLUSDC").await.unwrap();
        assert_eq!((rates.maker, rates.taker), (d("0"), d("0.0004")));
        let brackets = client.leverage_brackets(Some("SOLUSDC")).await.unwrap();
        assert_eq!(brackets[0].max_leverage(), Some(5));
        let config = client.account_config().await.unwrap();
        assert!(!config.dual_side_position && !config.multi_assets_margin);
        assert!(client.symbol_config(Some("SOLUSDC")).await.unwrap()[0].is_cross());
        assert_eq!(
            client
                .countdown_cancel("SOLUSDC", 120_000)
                .await
                .unwrap()
                .countdown_ms,
            120_000
        );
        let order = FuturesOrder::post_only("SOLUSDC", Side::Buy, d("0.05"), d("148.50"));
        assert_eq!(client.test_order(&order).await.unwrap(), json!({}));

        for path in [
            "/fapi/v1/openOrders",
            "/fapi/v1/userTrades",
            "/fapi/v1/commissionRate",
            "/fapi/v1/leverageBracket",
            "/fapi/v1/accountConfig",
            "/fapi/v1/symbolConfig",
            "/fapi/v1/countdownCancelAll",
            "/fapi/v1/order/test",
        ] {
            let seen = state.seen(path);
            assert_eq!(seen.len(), 1, "{path}");
            assert!(
                seen[0].contains("timestamp=") && seen[0].contains("&signature="),
                "{path}"
            );
            assert!(seen[0].ends_with("key=true"), "{path}");
        }
        assert!(state.seen("/fapi/v1/userTrades")[0].contains("orderId=501&limit=10"));
        assert!(state.seen("/fapi/v1/order/test")[0].contains("timeInForce=GTX"));
        assert!(state.seen("countdownCancelAll")[0].starts_with("POST "));
        client.drain().await;
    }

    #[tokio::test]
    async fn close_all_sweeps_orders_and_conditional_orders_and_confirms() {
        let (client, state) = connected(hmac(), "futures_test_sweep").await;
        assert_eq!(
            client
                .open_algo_orders(Some("SOLUSDC"))
                .await
                .unwrap()
                .len(),
            1
        );
        let swept = client.close_all_orders("SOLUSDC").await;
        assert!(swept.is_clean());
        assert!(swept.orders.is_ok() && swept.algo_orders.is_ok());
        assert_eq!(swept.attempts, 1);
        assert_eq!(state.seen("DELETE /fapi/v1/allOpenOrders").len(), 1);
        assert_eq!(state.seen("DELETE /fapi/v1/algoOpenOrders").len(), 1);
        client.drain().await;

        let (client, _state) = connected(hmac(), "futures_test_residual").await;
        let swept = client.close_all_orders("RESIDUAL").await;
        assert!(swept.is_clean());
        assert_eq!(swept.attempts, 2);
        client.drain().await;

        let (client, state) = connected(hmac(), "futures_test_nocancel").await;
        let swept = client.close_all_orders("NOCANCEL").await;
        assert!(matches!(
            swept.orders,
            Err(OrderFailure::Api(ApiFailure::Rejected(_)))
        ));
        assert!(swept.algo_orders.is_ok());
        assert_eq!(swept.attempts, CLOSE_ALL_ATTEMPTS);
        assert_eq!(
            state.seen("DELETE /fapi/v1/algoOpenOrders").len(),
            usize::from(CLOSE_ALL_ATTEMPTS)
        );
        assert!(!swept.is_clean());
        client.drain().await;

        let (client, _state) = connected(hmac(), "futures_test_empty").await;
        client.cancel_all("EMPTY").await.unwrap();
        client.drain().await;
    }
}
