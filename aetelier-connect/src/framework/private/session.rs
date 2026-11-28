use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::api::{ApiDecoder, ApiError, ApiEvent, ApiFrame, ApiHooks, ApiResponse};
use super::sign::{KeyKind, KeyMaterial, canonical_ws_payload};
use crate::clients::disconnect::WssExitReason;
use crate::framework::budget::SourceMetrics;
use crate::framework::protocol::DeclaredSet;
use crate::framework::transport::WssTransport;

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const OUTBOUND_DEPTH: usize = 64;
const FRAME_DEPTH: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    Disconnected,
    Connected,
    LoggedOn,
    Subscribed,
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Security {
    Public,
    Signed,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApiFailure {
    Rejected(ApiError),
    Unknown { method: String },
    Disconnected,
    Draining,
    NotLoggedOn,
    WrongKeyKind { needed: KeyKind, have: KeyKind },
    Malformed(String),
}

impl fmt::Display for ApiFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(e) => write!(f, "rejected: {e}"),
            Self::Unknown { method } => {
                write!(f, "outcome unknown: no response to {method}")
            }
            Self::Disconnected => f.write_str("session disconnected"),
            Self::Draining => f.write_str("session draining"),
            Self::NotLoggedOn => f.write_str("session not logged on"),
            Self::WrongKeyKind { needed, have } => {
                write!(f, "key kind {have:?} cannot do what needs {needed:?}")
            }
            Self::Malformed(what) => write!(f, "malformed response: {what}"),
        }
    }
}

impl std::error::Error for ApiFailure {}

#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub endpoint: String,
    pub request_timeout: Duration,
    pub recv_window_ms: Option<u64>,
}

impl SessionConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            request_timeout: REQUEST_TIMEOUT,
            recv_window_ms: None,
        }
    }
}

type Pending = Arc<Mutex<HashMap<String, oneshot::Sender<ApiResponse>>>>;

pub struct ApiSession {
    material: Arc<KeyMaterial>,
    config: SessionConfig,
    outbound: mpsc::Sender<Message>,
    pending: Pending,
    state: Arc<Mutex<SessionState>>,
    clock_offset_ms: AtomicI64,
    next_id: AtomicU64,
    shutdown: watch::Sender<bool>,
    transport: Mutex<Option<JoinHandle<WssExitReason>>>,
    id_prefix: String,
}

impl fmt::Debug for ApiSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiSession")
            .field("endpoint", &self.config.endpoint)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl ApiSession {
    pub fn connect(
        config: SessionConfig,
        material: KeyMaterial,
    ) -> (Self, mpsc::Receiver<ApiEvent>) {
        let (out_tx, out_rx) = mpsc::channel(OUTBOUND_DEPTH);
        let (frame_tx, mut frame_rx) = mpsc::channel::<(ApiFrame, u64)>(FRAME_DEPTH);
        let (event_tx, event_rx) = mpsc::channel(FRAME_DEPTH);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let pending: Pending = Arc::default();
        let state = Arc::new(Mutex::new(SessionState::Connected));

        let transport = WssTransport::<ApiHooks, ApiDecoder>::new(
            Arc::new(ApiHooks {
                endpoint: config.endpoint.clone(),
            }),
            Vec::new(),
            DeclaredSet::default(),
        )
        .with_outbound(out_rx);
        let handle = tokio::spawn(transport.run(
            frame_tx,
            Arc::new(AtomicU64::new(0)),
            SourceMetrics::default(),
            Some(shutdown_rx),
        ));

        let router_pending = pending.clone();
        let router_state = state.clone();
        tokio::spawn(async move {
            while let Some((frame, _receipt_us)) = frame_rx.recv().await {
                match frame {
                    ApiFrame::Response(resp) => {
                        let waiter = lock(&router_pending).remove(&resp.id);
                        if let Some(waiter) = waiter {
                            let _ = waiter.send(resp);
                        }
                    }
                    ApiFrame::Event(event) => {
                        if event_tx.send(event).await.is_err() {
                            break;
                        }
                    }
                }
            }
            *lock(&router_state) = SessionState::Disconnected;
            lock(&router_pending).clear();
        });

        let session = Self {
            material: Arc::new(material),
            config,
            outbound: out_tx,
            pending,
            state,
            clock_offset_ms: AtomicI64::new(0),
            next_id: AtomicU64::new(1),
            shutdown: shutdown_tx,
            transport: Mutex::new(Some(handle)),
            id_prefix: format!("s{:x}", now_ms() & 0xff_ffff),
        };
        (session, event_rx)
    }

    pub fn state(&self) -> SessionState {
        *lock(&self.state)
    }

    pub fn clock_offset_ms(&self) -> i64 {
        self.clock_offset_ms.load(Ordering::Relaxed)
    }

    pub fn venue_time_ms(&self) -> u64 {
        let adjusted = now_ms() as i64 + self.clock_offset_ms();
        u64::try_from(adjusted).unwrap_or(0)
    }

    fn set_state(&self, next: SessionState) {
        *lock(&self.state) = next;
    }

    pub async fn request(
        &self,
        method: &str,
        mut params: Map<String, Value>,
        security: Security,
    ) -> Result<ApiResponse, ApiFailure> {
        let state = self.state();
        match state {
            SessionState::Draining => return Err(ApiFailure::Draining),
            SessionState::Disconnected => return Err(ApiFailure::Disconnected),
            _ => {}
        }
        if security == Security::Signed {
            params.insert("timestamp".into(), json!(self.venue_time_ms()));
            if let Some(window) = self.config.recv_window_ms {
                params.insert("recvWindow".into(), json!(window));
            }
            if !matches!(state, SessionState::LoggedOn | SessionState::Subscribed) {
                params.insert("apiKey".into(), json!(self.material.api_key.expose()));
                let payload = canonical_ws_payload(&params);
                let signature = self.material.signer.sign(payload.as_bytes());
                params.insert("signature".into(), json!(signature));
            }
        }
        let id = format!(
            "{}-{}",
            self.id_prefix,
            self.next_id.fetch_add(1, Ordering::Relaxed)
        );
        let (tx, rx) = oneshot::channel();
        lock(&self.pending).insert(id.clone(), tx);
        let frame = json!({ "id": id, "method": method, "params": params });
        if self
            .outbound
            .send(Message::Text(frame.to_string().into()))
            .await
            .is_err()
        {
            lock(&self.pending).remove(&id);
            return Err(ApiFailure::Disconnected);
        }
        match tokio::time::timeout(self.config.request_timeout, rx).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Err(ApiFailure::Unknown {
                method: method.to_string(),
            }),
            Err(_) => {
                lock(&self.pending).remove(&id);
                Err(ApiFailure::Unknown {
                    method: method.to_string(),
                })
            }
        }
    }

    pub async fn call(
        &self,
        method: &str,
        params: Map<String, Value>,
        security: Security,
    ) -> Result<Value, ApiFailure> {
        self.request(method, params, security)
            .await?
            .into_result()
            .map_err(ApiFailure::Rejected)
    }

    pub async fn sync_clock(&self) -> Result<i64, ApiFailure> {
        let before = now_ms() as i64;
        let result = self.call("time", Map::new(), Security::Public).await?;
        let after = now_ms() as i64;
        let server = result
            .get("serverTime")
            .and_then(|t| t.as_i64())
            .ok_or_else(|| ApiFailure::Malformed("time.serverTime".into()))?;
        let offset = server - (before + after) / 2;
        self.clock_offset_ms.store(offset, Ordering::Relaxed);
        Ok(offset)
    }

    pub async fn logon(&self) -> Result<Value, ApiFailure> {
        let have = self.material.signer.kind();
        if have != KeyKind::Ed25519 {
            return Err(ApiFailure::WrongKeyKind {
                needed: KeyKind::Ed25519,
                have,
            });
        }
        let result = self
            .call("session.logon", Map::new(), Security::Signed)
            .await?;
        self.set_state(SessionState::LoggedOn);
        Ok(result)
    }

    pub async fn status(&self) -> Result<Value, ApiFailure> {
        self.call("session.status", Map::new(), Security::Public)
            .await
    }

    pub async fn logout(&self) -> Result<Value, ApiFailure> {
        let result = self
            .call("session.logout", Map::new(), Security::Public)
            .await?;
        if matches!(
            self.state(),
            SessionState::LoggedOn | SessionState::Subscribed
        ) {
            self.set_state(SessionState::Connected);
        }
        Ok(result)
    }

    pub async fn subscribe_events(
        &self,
        filter: Option<Value>,
    ) -> Result<u64, ApiFailure> {
        if !matches!(
            self.state(),
            SessionState::LoggedOn | SessionState::Subscribed
        ) {
            return Err(ApiFailure::NotLoggedOn);
        }
        let mut params = Map::new();
        if let Some(filter) = filter {
            params.insert("filter".into(), filter);
        }
        let result = self
            .call("userDataStream.subscribe", params, Security::Public)
            .await?;
        let id = result
            .get("subscriptionId")
            .and_then(|s| s.as_u64())
            .ok_or_else(|| {
                ApiFailure::Malformed("userDataStream.subscribe.subscriptionId".into())
            })?;
        self.set_state(SessionState::Subscribed);
        Ok(id)
    }

    pub async fn unsubscribe_events(
        &self,
        subscription_id: Option<u64>,
    ) -> Result<(), ApiFailure> {
        let mut params = Map::new();
        if let Some(id) = subscription_id {
            params.insert("subscriptionId".into(), json!(id));
        }
        self.call("userDataStream.unsubscribe", params, Security::Public)
            .await?;
        if self.state() == SessionState::Subscribed {
            self.set_state(SessionState::LoggedOn);
        }
        Ok(())
    }

    pub async fn drain(self) -> WssExitReason {
        self.set_state(SessionState::Draining);
        let _ = self.shutdown.send(true);
        let handle = lock(&self.transport).take();
        let Some(handle) = handle else {
            return WssExitReason::StreamEnded;
        };
        match tokio::time::timeout(self.config.request_timeout, handle).await {
            Ok(Ok(exit)) => exit,
            Ok(Err(_)) => WssExitReason::ConnectionFailed("transport task failed".into()),
            Err(_) => WssExitReason::ConnectionFailed("drain timed out".into()),
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::private::sign::{ApiKey, Ed25519Signer, HmacSigner, Signer};
    use futures_util::{SinkExt, StreamExt};

    const SEED: [u8; 32] = [7u8; 32];

    fn ed25519_material() -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Ed25519(Ed25519Signer::from_seed(&SEED)),
        }
    }

    fn reply(id: &Value, result: Value) -> String {
        json!({ "id": id, "status": 200, "result": result }).to_string()
    }

    fn rejection(id: &Value, status: u16, code: i64, msg: &str) -> String {
        json!({ "id": id, "status": status, "error": { "code": code, "msg": msg } })
            .to_string()
    }

    async fn mock_ws_api() -> String {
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
                        let params = v["params"].clone();
                        let signed = params.get("signature").is_some()
                            && params.get("apiKey").is_some()
                            && params.get("timestamp").is_some();
                        let out = match method.as_str() {
                            "time" => {
                                reply(&id, json!({ "serverTime": now_ms() + 5_000 }))
                            }
                            "session.logon" => {
                                if !signed {
                                    rejection(&id, 400, -1102, "signature missing")
                                } else {
                                    logged_on = true;
                                    reply(
                                        &id,
                                        json!({
                                            "apiKey": params["apiKey"],
                                            "authorizedSince": now_ms(),
                                            "connectedSince": now_ms(),
                                            "returnRateLimits": true,
                                            "serverTime": now_ms(),
                                            "userDataStream": false
                                        }),
                                    )
                                }
                            }
                            "session.status" => reply(
                                &id,
                                json!({ "apiKey": if logged_on { json!("test-key") } else { Value::Null } }),
                            ),
                            "session.logout" => {
                                logged_on = false;
                                reply(&id, json!({ "apiKey": Value::Null }))
                            }
                            "userDataStream.subscribe" => {
                                if !logged_on {
                                    rejection(&id, 400, -1002, "unauthorized")
                                } else {
                                    let ack = reply(&id, json!({ "subscriptionId": 0 }));
                                    ws.send(Message::Text(ack.into())).await.unwrap();
                                    json!({
                                        "subscriptionId": 0,
                                        "event": { "e": "outboundAccountPosition", "E": 1, "u": 1, "B": [] }
                                    })
                                    .to_string()
                                }
                            }
                            "order.place" => {
                                if params["symbol"] == "SILENT" {
                                    continue;
                                }
                                if logged_on && params.get("signature").is_some() {
                                    rejection(&id, 400, -1104, "signature after logon")
                                } else if !logged_on && !signed {
                                    rejection(&id, 400, -1002, "unauthorized")
                                } else if params.get("timestamp").is_none() {
                                    rejection(&id, 400, -1102, "timestamp missing")
                                } else {
                                    reply(
                                        &id,
                                        json!({ "orderId": 1, "clientOrderId": params["newClientOrderId"], "status": "NEW" }),
                                    )
                                }
                            }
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

    fn order_params(symbol: &str) -> Map<String, Value> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        params.insert("side".into(), json!("BUY"));
        params.insert("type".into(), json!("LIMIT"));
        params.insert("timeInForce".into(), json!("GTC"));
        params.insert("price".into(), json!("100.00"));
        params.insert("quantity".into(), json!("1.000"));
        params.insert("newClientOrderId".into(), json!("c-1"));
        params
    }

    #[tokio::test]
    async fn a_session_syncs_logs_on_subscribes_and_drains() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());

        let offset = session.sync_clock().await.unwrap();
        assert!((4_000..=6_000).contains(&offset), "offset {offset}");

        assert_eq!(session.status().await.unwrap()["apiKey"], Value::Null);

        let before = session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        assert_eq!(before["status"], "NEW");

        session.logon().await.unwrap();
        assert_eq!(session.state(), SessionState::LoggedOn);
        assert_eq!(session.status().await.unwrap()["apiKey"], "test-key");

        let after = session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        assert_eq!(after["clientOrderId"], "c-1");

        assert_eq!(session.subscribe_events(None).await.unwrap(), 0);
        assert_eq!(session.state(), SessionState::Subscribed);
        let pushed = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pushed.subscription_id, Some(0));
        assert_eq!(pushed.event["e"], "outboundAccountPosition");

        let unknown = session
            .call("order.place", order_params("SILENT"), Security::Signed)
            .await
            .unwrap_err();
        assert_eq!(
            unknown,
            ApiFailure::Unknown {
                method: "order.place".into()
            }
        );

        let rejected = session
            .call("no.such.method", Map::new(), Security::Public)
            .await
            .unwrap_err();
        let ApiFailure::Rejected(err) = rejected else {
            panic!("expected a rejection");
        };
        assert_eq!(err.code, Some(-1100));

        session.logout().await.unwrap();
        assert_eq!(session.state(), SessionState::Connected);

        let exit = session.drain().await;
        assert!(
            matches!(
                exit,
                WssExitReason::StreamEnded | WssExitReason::ServerClose(_)
            ),
            "unexpected exit {exit:?}"
        );
    }

    #[tokio::test]
    async fn an_hmac_key_cannot_log_on_and_subscribe_needs_a_logon() {
        let endpoint = mock_ws_api().await;
        let material = KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Hmac(HmacSigner::new(b"secret".to_vec())),
        };
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, _events) = ApiSession::connect(config, material);
        assert_eq!(
            session.logon().await.unwrap_err(),
            ApiFailure::WrongKeyKind {
                needed: KeyKind::Ed25519,
                have: KeyKind::Hmac
            }
        );
        assert_eq!(
            session.subscribe_events(None).await.unwrap_err(),
            ApiFailure::NotLoggedOn
        );
        let signed = session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        assert_eq!(signed["status"], "NEW");
        session.drain().await;
    }

    #[tokio::test]
    async fn a_lost_socket_fails_pending_requests_and_disconnects() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.next().await;
            drop(ws);
        });
        let mut config = SessionConfig::new(format!("ws://{addr}"));
        config.request_timeout = Duration::from_secs(5);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        let failure = session.status().await.unwrap_err();
        assert!(
            matches!(
                failure,
                ApiFailure::Unknown { .. } | ApiFailure::Disconnected
            ),
            "unexpected failure {failure:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(session.state(), SessionState::Disconnected);
        assert_eq!(
            session.status().await.unwrap_err(),
            ApiFailure::Disconnected
        );
    }
}
