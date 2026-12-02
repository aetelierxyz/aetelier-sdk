use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::events::FuturesEvent;
use crate::clients::disconnect::{DisconnectReason, WssExitReason};
use crate::clients::reconnect::{ReconnectAction, ReconnectPolicy};
use crate::clients::wss::WssDecoder;
use crate::errors::ExchangeError;
use crate::framework::budget::SourceMetrics;
use crate::framework::private::api::WS_API_LIFETIME;
use crate::framework::private::session::{
    ApiFailure, Security, SessionCaller, wait_for_gate, wait_or_shutdown,
};
use crate::framework::protocol::{DeclaredSet, Heartbeat, Prepared, ProtocolHooks};
use crate::framework::transport::WssTransport;

pub const STREAM_BASE: &str = "wss://fstream.binance.com/private";
pub const TESTNET_STREAM_BASE: &str = "wss://demo-fstream.binance.com/private";
pub const LISTEN_KEY_GONE: i64 = -1125;
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30 * 60);
pub const KEEPALIVE_RETRY: Duration = Duration::from_secs(60);
pub const START_METHOD: &str = "userDataStream.start";
pub const KEEPALIVE_METHOD: &str = "userDataStream.ping";
const EVENT_DEPTH: usize = 1024;
const FRAME_DEPTH: usize = 256;
const OPEN_POLL: Duration = Duration::from_millis(25);
const STREAM_LOST: &str = "event stream connection lost";
const KEY_UNAVAILABLE: &str = "listen key not obtained";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamState {
    Starting,
    Live,
    Stale,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamLoss {
    KeyRefused { code: Option<i64> },
    KeyUnavailable,
    NotOpened,
    Closed,
    Silent,
    KeyExpired,
    KeyGone,
    Rotation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyOutcome {
    Obtained,
    Refused(Option<i64>),
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    pub base: String,
    pub venue: String,
    pub keepalive_interval: Duration,
    pub keepalive_retry: Duration,
}

impl StreamConfig {
    pub fn new(base: impl Into<String>, venue: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            venue: venue.into(),
            keepalive_interval: KEEPALIVE_INTERVAL,
            keepalive_retry: KEEPALIVE_RETRY,
        }
    }
}

struct StreamHooks {
    base: String,
    caller: SessionCaller,
    key: Arc<Mutex<Option<KeyOutcome>>>,
}

impl StreamHooks {
    fn record(&self, outcome: KeyOutcome) {
        *lock(&self.key) = Some(outcome);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[async_trait::async_trait]
impl ProtocolHooks for StreamHooks {
    fn endpoint(&self) -> String {
        self.base.clone()
    }

    fn endpoint_label(&self, _endpoint: &str) -> String {
        self.base.clone()
    }

    fn subscribe_frames(
        &self,
        _symbols: &[String],
        _declared: &DeclaredSet,
    ) -> Vec<Message> {
        Vec::new()
    }

    fn heartbeat(&self) -> Heartbeat {
        Heartbeat::None
    }

    fn connection_lifetime(&self) -> Option<Duration> {
        Some(WS_API_LIFETIME)
    }

    async fn prepare(&self) -> Result<Prepared, ExchangeError> {
        let unavailable = || ExchangeError::WebSocketError(KEY_UNAVAILABLE.to_string());
        let answer = match self
            .caller
            .call(START_METHOD, Map::new(), Security::ApiKey)
            .await
        {
            Ok(answer) => answer,
            Err(failure) => {
                self.record(match failure {
                    ApiFailure::Rejected(error) => KeyOutcome::Refused(error.code),
                    _ => KeyOutcome::Unavailable,
                });
                return Err(unavailable());
            }
        };
        let Some(key) = answer
            .get("listenKey")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
        else {
            self.record(KeyOutcome::Unavailable);
            return Err(unavailable());
        };
        self.record(KeyOutcome::Obtained);
        Ok(Prepared {
            endpoint_override: Some(format!("{}/ws/{key}", self.base)),
            ..Prepared::default()
        })
    }
}

pub struct StreamDecoder;

impl WssDecoder for StreamDecoder {
    type Event = Value;

    fn decode(text: &str) -> Result<Option<Self::Event>, Box<ExchangeError>> {
        let value: Value = serde_json::from_str(text)
            .map_err(|e| Box::new(ExchangeError::JsonError(e)))?;
        Ok(value.is_object().then_some(value))
    }
}

pub struct EventStream {
    state: watch::Receiver<StreamState>,
    shutdown: watch::Sender<bool>,
    losses: Arc<AtomicU64>,
    last_loss: Arc<Mutex<Option<StreamLoss>>>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for EventStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventStream")
            .field("state", &self.state())
            .field("losses", &self.losses())
            .field("last_loss", &self.last_loss())
            .finish_non_exhaustive()
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

impl EventStream {
    pub(super) fn open(
        config: StreamConfig,
        caller: SessionCaller,
    ) -> (Self, mpsc::Receiver<FuturesEvent>) {
        let (state_tx, state_rx) = watch::channel(StreamState::Starting);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (events_tx, events_rx) = mpsc::channel(EVENT_DEPTH);
        let losses = Arc::new(AtomicU64::new(0));
        let last_loss = Arc::new(Mutex::new(None));
        let supervised = Supervised {
            config,
            caller,
            state: state_tx,
            events: events_tx,
            losses: Arc::clone(&losses),
            last_loss: Arc::clone(&last_loss),
        };
        let supervisor = tokio::spawn(supervise(supervised, shutdown_rx));
        (
            Self {
                state: state_rx,
                shutdown: shutdown_tx,
                losses,
                last_loss,
                supervisor: Mutex::new(Some(supervisor)),
            },
            events_rx,
        )
    }

    pub fn state(&self) -> StreamState {
        *self.state.borrow()
    }

    pub fn state_changes(&self) -> watch::Receiver<StreamState> {
        self.state.clone()
    }

    pub fn is_live(&self) -> bool {
        self.state() == StreamState::Live
    }

    pub fn losses(&self) -> u64 {
        self.losses.load(Ordering::Relaxed)
    }

    pub fn last_loss(&self) -> Option<StreamLoss> {
        *lock(&self.last_loss)
    }

    pub async fn stop(self) {
        let _ = self.shutdown.send(true);
        let supervisor = lock(&self.supervisor).take();
        if let Some(supervisor) = supervisor {
            let _ = supervisor.await;
        }
    }
}

struct Supervised {
    config: StreamConfig,
    caller: SessionCaller,
    state: watch::Sender<StreamState>,
    events: mpsc::Sender<FuturesEvent>,
    losses: Arc<AtomicU64>,
    last_loss: Arc<Mutex<Option<StreamLoss>>>,
}

fn loss_of(
    restart: Option<StreamLoss>,
    key: Option<KeyOutcome>,
    opened: bool,
    exit: &WssExitReason,
) -> StreamLoss {
    if let Some(loss) = restart {
        return loss;
    }
    match key {
        Some(KeyOutcome::Refused(code)) => StreamLoss::KeyRefused { code },
        Some(KeyOutcome::Unavailable) | None => StreamLoss::KeyUnavailable,
        Some(KeyOutcome::Obtained) if !opened => StreamLoss::NotOpened,
        Some(KeyOutcome::Obtained) => match exit {
            WssExitReason::Stale { .. } => StreamLoss::Silent,
            WssExitReason::PlannedRotation { .. } => StreamLoss::Rotation,
            _ => StreamLoss::Closed,
        },
    }
}

async fn at(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn joined<T>(task: &mut Option<JoinHandle<T>>) -> Option<T> {
    match task {
        Some(handle) => handle.await.ok(),
        None => std::future::pending().await,
    }
}

fn key_gone(failure: &ApiFailure) -> bool {
    matches!(failure, ApiFailure::Rejected(error) if error.code == Some(LISTEN_KEY_GONE))
}

fn loss_reason(exit: WssExitReason) -> DisconnectReason {
    match exit {
        WssExitReason::Transport(_)
        | WssExitReason::HeartbeatWriteFailed(_)
        | WssExitReason::ConnectionFailed(_)
        | WssExitReason::SubscriptionRejected(_) => DisconnectReason::TransportError {
            source: STREAM_LOST.into(),
        },
        other => DisconnectReason::from(other),
    }
}

async fn supervise(stream: Supervised, mut shutdown: watch::Receiver<bool>) {
    let mut policy = ReconnectPolicy::builder().build();
    let metrics = SourceMetrics::default();
    loop {
        stream.state.send_replace(StreamState::Starting);
        let (frame_tx, mut frame_rx) = mpsc::channel::<(Value, u64)>(FRAME_DEPTH);
        let (stop_tx, stop_rx) = watch::channel(false);
        let key = Arc::new(Mutex::new(None));
        let hooks = Arc::new(StreamHooks {
            base: stream.config.base.clone(),
            caller: stream.caller.clone(),
            key: Arc::clone(&key),
        });
        let transport = WssTransport::<StreamHooks, StreamDecoder>::new(
            hooks,
            Vec::new(),
            DeclaredSet::default(),
        );
        let opened_before = metrics.conn_epoch_us();
        let handle = tokio::spawn(transport.run(
            frame_tx,
            Arc::new(AtomicU64::new(0)),
            metrics.clone(),
            Some(stop_rx),
        ));

        let mut live = false;
        let mut restart: Option<StreamLoss> = None;
        let mut stopped = *shutdown.borrow();
        let mut shutdown_open = !stopped;
        if stopped {
            let _ = stop_tx.send(true);
        }
        let mut keepalive_at: Option<Instant> = None;
        let mut keepalive: Option<JoinHandle<Result<Value, ApiFailure>>> = None;
        let mut poll = tokio::time::interval(OPEN_POLL);
        loop {
            tokio::select! {
                received = frame_rx.recv() => {
                    let Some((value, _receipt_us)) = received else {
                        break;
                    };
                    policy.on_message_received();
                    let event = FuturesEvent::parse(&value);
                    let expired = matches!(event, FuturesEvent::ListenKeyExpired { .. });
                    if stream.events.send(event).await.is_err() {
                        stopped = true;
                        let _ = stop_tx.send(true);
                    }
                    if expired {
                        stream.state.send_replace(StreamState::Stale);
                        restart = Some(StreamLoss::KeyExpired);
                        keepalive_at = None;
                        let _ = stop_tx.send(true);
                    }
                }
                _ = poll.tick(), if !live => {
                    if metrics.conn_epoch_us() != opened_before {
                        live = true;
                        policy.on_connected();
                        if restart.is_none() && !stopped {
                            stream.state.send_replace(StreamState::Live);
                            keepalive_at =
                                Some(Instant::now() + stream.config.keepalive_interval);
                        }
                    }
                }
                _ = at(keepalive_at), if keepalive.is_none() => {
                    keepalive_at = None;
                    let caller = stream.caller.clone();
                    keepalive = Some(tokio::spawn(async move {
                        caller
                            .call(KEEPALIVE_METHOD, Map::new(), Security::ApiKey)
                            .await
                    }));
                }
                outcome = joined(&mut keepalive), if keepalive.is_some() => {
                    keepalive = None;
                    match outcome {
                        Some(Ok(_)) => {
                            keepalive_at =
                                Some(Instant::now() + stream.config.keepalive_interval);
                        }
                        Some(Err(failure)) if key_gone(&failure) => {
                            stream.state.send_replace(StreamState::Stale);
                            restart = Some(StreamLoss::KeyGone);
                            let _ = stop_tx.send(true);
                        }
                        _ => {
                            keepalive_at =
                                Some(Instant::now() + stream.config.keepalive_retry);
                        }
                    }
                }
                changed = shutdown.changed(), if shutdown_open => {
                    if changed.is_err() || *shutdown.borrow_and_update() {
                        shutdown_open = false;
                        stopped = true;
                        let _ = stop_tx.send(true);
                    }
                }
            }
        }
        if let Some(task) = keepalive.take() {
            task.abort();
        }
        let exit = match handle.await {
            Ok(exit) => exit,
            Err(_) => WssExitReason::StreamEnded,
        };
        if stopped || matches!(exit, WssExitReason::ReceiverDropped) {
            stream.state.send_replace(StreamState::Stopped);
            return;
        }
        let opened = metrics.conn_epoch_us() != opened_before;
        *lock(&stream.last_loss) = Some(loss_of(restart, *lock(&key), opened, &exit));
        stream.state.send_replace(StreamState::Stale);
        stream.losses.fetch_add(1, Ordering::Relaxed);
        if restart.is_some() || matches!(exit, WssExitReason::PlannedRotation { .. }) {
            continue;
        }
        let halt = match policy.next_action(&loss_reason(exit)) {
            ReconnectAction::RetryImmediately => false,
            ReconnectAction::RetryAfter(delay) => {
                wait_or_shutdown(delay, &mut shutdown).await
            }
            ReconnectAction::CircuitOpen { until } => {
                let delay = until.saturating_duration_since(Instant::now());
                wait_or_shutdown(delay, &mut shutdown).await
            }
            ReconnectAction::GiveUp { .. } => true,
        };
        if halt || wait_for_gate(&stream.config.venue, &mut shutdown).await {
            stream.state.send_replace(StreamState::Stopped);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::handshake::server::{
        Callback, ErrorResponse, Request, Response,
    };

    use super::*;
    use crate::framework::private::session::{ApiSession, SessionConfig};
    use crate::framework::private::sign::{ApiKey, HmacSigner, KeyMaterial, Signer};

    const WAIT: Duration = Duration::from_secs(5);

    #[derive(Default)]
    struct KeyService {
        starts: AtomicUsize,
        keepalives: AtomicUsize,
        gone_once: AtomicBool,
        failing: AtomicBool,
        refusing: AtomicBool,
    }

    async fn key_service() -> (String, Arc<KeyService>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(KeyService::default());
        let served = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&served);
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                    while let Some(Ok(message)) = ws.next().await {
                        let Message::Text(text) = message else {
                            continue;
                        };
                        let v: Value = serde_json::from_str(&text).unwrap();
                        let id = v["id"].clone();
                        let keyed = v["params"].get("apiKey").is_some()
                            && v["params"].get("signature").is_none();
                        let out = match v["method"].as_str().unwrap_or_default() {
                            _ if !keyed => json!({
                                "id": id, "status": 401,
                                "error": { "code": -2015, "msg": "key missing or signed" }
                            }),
                            START_METHOD if state.refusing.load(Ordering::SeqCst) => {
                                json!({
                                    "id": id, "status": 401,
                                    "error": {
                                        "code": -2015,
                                        "msg": "Invalid API-key, IP, or permissions for action"
                                    }
                                })
                            }
                            START_METHOD => {
                                let n = state.starts.fetch_add(1, Ordering::SeqCst) + 1;
                                json!({
                                    "id": id, "status": 200,
                                    "result": { "listenKey": format!("secret-key-{n}") }
                                })
                            }
                            KEEPALIVE_METHOD => {
                                state.keepalives.fetch_add(1, Ordering::SeqCst);
                                if state.gone_once.swap(false, Ordering::SeqCst) {
                                    json!({
                                        "id": id, "status": 400,
                                        "error": { "code": LISTEN_KEY_GONE, "msg": "This listenKey does not exist." }
                                    })
                                } else if state.failing.load(Ordering::SeqCst) {
                                    json!({
                                        "id": id, "status": 503,
                                        "error": { "code": -1001, "msg": "Internal error" }
                                    })
                                } else {
                                    json!({
                                        "id": id, "status": 200,
                                        "result": { "listenKey": "secret-key" }
                                    })
                                }
                            }
                            _ => json!({
                                "id": id, "status": 400,
                                "error": { "code": -1100, "msg": "unknown method" }
                            }),
                        };
                        if ws
                            .send(Message::Text(out.to_string().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });
        (format!("ws://{addr}"), state)
    }

    #[derive(Clone, Default)]
    struct Play {
        frames: Vec<Value>,
        then_close: bool,
    }

    #[derive(Default)]
    struct StreamServer {
        paths: Mutex<Vec<String>>,
        closed: AtomicUsize,
    }

    struct Record(Arc<StreamServer>);

    impl Callback for Record {
        fn on_request(
            self,
            request: &Request,
            response: Response,
        ) -> Result<Response, ErrorResponse> {
            self.0
                .paths
                .lock()
                .unwrap()
                .push(request.uri().path().to_string());
            Ok(response)
        }
    }

    async fn stream_server(plays: Vec<Play>) -> (String, Arc<StreamServer>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(StreamServer::default());
        let served = Arc::clone(&state);
        tokio::spawn(async move {
            let mut index = 0usize;
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let play = plays.get(index).cloned().unwrap_or_default();
                index += 1;
                let state = Arc::clone(&served);
                tokio::spawn(async move {
                    let record = Record(Arc::clone(&state));
                    let Ok(mut ws) =
                        tokio_tungstenite::accept_hdr_async(socket, record).await
                    else {
                        return;
                    };
                    for frame in play.frames {
                        if ws
                            .send(Message::Text(frame.to_string().into()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    if play.then_close {
                        let _ = ws.close(None).await;
                    } else {
                        while let Some(Ok(message)) = ws.next().await {
                            if matches!(message, Message::Close(_)) {
                                break;
                            }
                        }
                    }
                    state.closed.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        (format!("ws://{addr}/private"), state)
    }

    fn material() -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Hmac(HmacSigner::new(b"secret".to_vec())),
        }
    }

    fn session(endpoint: String, venue: &str) -> ApiSession {
        let mut config = SessionConfig::new(endpoint);
        config.venue = venue.to_string();
        config.request_timeout = Duration::from_millis(1_500);
        let (session, mut events) = ApiSession::connect(config, material());
        tokio::spawn(async move { while events.recv().await.is_some() {} });
        session
    }

    fn fast(base: String, venue: &str) -> StreamConfig {
        let mut config = StreamConfig::new(base, venue);
        config.keepalive_interval = Duration::from_secs(60);
        config.keepalive_retry = Duration::from_millis(40);
        config
    }

    async fn reach(states: &mut watch::Receiver<StreamState>, wanted: StreamState) {
        tokio::time::timeout(WAIT, states.wait_for(|state| *state == wanted))
            .await
            .unwrap_or_else(|_| panic!("the stream never reached {wanted:?}"))
            .unwrap();
    }

    async fn next(events: &mut mpsc::Receiver<FuturesEvent>) -> FuturesEvent {
        tokio::time::timeout(WAIT, events.recv())
            .await
            .expect("an event was expected")
            .expect("the stream ended")
    }

    async fn until(what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !check() {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn order_event(client_id: &str, status: &str) -> Value {
        json!({
            "e": "ORDER_TRADE_UPDATE", "E": 20u64, "T": 19u64,
            "o": {
                "s": "SOLUSDC", "c": client_id, "S": "BUY", "o": "LIMIT", "f": "GTX",
                "q": "0.05", "p": "148.5", "ap": "0", "x": status, "X": status,
                "i": 77u64, "l": "0", "z": "0", "L": "0", "T": 19u64, "t": 0
            }
        })
    }

    #[test]
    fn the_decoder_passes_objects_and_refuses_what_is_not_json() {
        assert_eq!(
            StreamDecoder::decode(r#"{"e":"TRADE_LITE"}"#).unwrap(),
            Some(json!({"e": "TRADE_LITE"}))
        );
        assert_eq!(StreamDecoder::decode("[1,2]").unwrap(), None);
        assert!(StreamDecoder::decode("not json").is_err());
    }

    #[tokio::test]
    async fn events_arrive_typed_once_live_and_the_key_is_never_shown() {
        let (api, keys) = key_service().await;
        let (base, server) = stream_server(vec![Play {
            frames: vec![
                order_event("order-1", "NEW"),
                json!({
                    "e": "ACCOUNT_UPDATE", "E": 21u64, "T": 20u64,
                    "a": { "m": "ORDER", "B": [{ "a": "USDC", "wb": "100", "cw": "100" }] }
                }),
                json!({ "e": "STRATEGY_UPDATE", "E": 22u64 }),
                json!({ "e": "TRADE_LITE", "E": 23u64 }),
            ],
            then_close: false,
        }])
        .await;
        let session = session(api, "stream_test_typed");
        let hooks = StreamHooks {
            base: base.clone(),
            caller: session.caller(),
            key: Arc::new(Mutex::new(None)),
        };
        assert_eq!(
            hooks.endpoint_label("ws://host/private/ws/secret-key-1"),
            base
        );
        let (stream, mut events) =
            EventStream::open(fast(base.clone(), "stream_test_typed"), session.caller());
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Live).await;
        assert!(stream.is_live());

        let FuturesEvent::Order(order) = next(&mut events).await else {
            panic!("an order update was expected");
        };
        assert_eq!(order.client_order_id, "order-1");
        assert!(matches!(next(&mut events).await, FuturesEvent::Account(_)));
        assert!(matches!(
            next(&mut events).await,
            FuturesEvent::Other { name, .. } if name == "STRATEGY_UPDATE"
        ));
        assert!(matches!(
            next(&mut events).await,
            FuturesEvent::Unread { name, error } if name == "TRADE_LITE" && error.0 == "T"
        ));

        assert_eq!(
            *server.paths.lock().unwrap(),
            vec!["/private/ws/secret-key-1".to_string()]
        );
        assert_eq!(keys.starts.load(Ordering::SeqCst), 1);
        let shown = format!("{stream:?} {:?}", fast(base, "stream_test_typed"));
        assert!(!shown.contains("secret-key"), "{shown}");
        assert_eq!(stream.losses(), 0);
        assert!(stream.last_loss().is_none());

        stream.stop().await;
        assert_eq!(*states.borrow(), StreamState::Stopped);
        until("the socket was not closed by the stop", || {
            server.closed.load(Ordering::SeqCst) == 1
        })
        .await;
        assert!(events.recv().await.is_none());
        session.drain().await;
    }

    #[tokio::test]
    async fn an_expired_key_is_delivered_then_replaced_by_a_new_one() {
        let (api, keys) = key_service().await;
        let (base, server) = stream_server(vec![
            Play {
                frames: vec![json!({
                    "e": "listenKeyExpired", "E": 30u64, "listenKey": "secret-key-1"
                })],
                then_close: false,
            },
            Play {
                frames: vec![order_event("order-2", "NEW")],
                then_close: false,
            },
        ])
        .await;
        let session = session(api, "stream_test_expiry");
        let (stream, mut events) =
            EventStream::open(fast(base, "stream_test_expiry"), session.caller());
        let mut states = stream.state_changes();

        assert_eq!(
            next(&mut events).await,
            FuturesEvent::ListenKeyExpired { event_time: 30 }
        );
        let FuturesEvent::Order(order) = next(&mut events).await else {
            panic!("an order update was expected");
        };
        assert_eq!(order.client_order_id, "order-2");
        reach(&mut states, StreamState::Live).await;
        assert_eq!(
            *server.paths.lock().unwrap(),
            vec![
                "/private/ws/secret-key-1".to_string(),
                "/private/ws/secret-key-2".to_string()
            ]
        );
        assert_eq!(keys.starts.load(Ordering::SeqCst), 2);
        assert_eq!(stream.losses(), 1);
        assert_eq!(stream.last_loss(), Some(StreamLoss::KeyExpired));
        stream.stop().await;
        session.drain().await;
    }

    #[tokio::test]
    async fn the_keepalive_runs_on_its_timer_is_retried_and_restarts_on_a_gone_key() {
        let (api, keys) = key_service().await;
        let (base, server) = stream_server(Vec::new()).await;
        let session = session(api, "stream_test_keepalive");
        let mut config = fast(base, "stream_test_keepalive");
        config.keepalive_interval = Duration::from_millis(60);
        let (stream, _events) = EventStream::open(config, session.caller());
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Live).await;

        until("no keepalive was sent on the timer", || {
            keys.keepalives.load(Ordering::SeqCst) >= 2
        })
        .await;
        assert_eq!(keys.starts.load(Ordering::SeqCst), 1);
        assert!(stream.is_live());

        keys.failing.store(true, Ordering::SeqCst);
        let before = keys.keepalives.load(Ordering::SeqCst);
        until("a failed keepalive was not sent again", || {
            keys.keepalives.load(Ordering::SeqCst) >= before + 3
        })
        .await;
        assert!(stream.is_live());
        assert_eq!(keys.starts.load(Ordering::SeqCst), 1);
        keys.failing.store(false, Ordering::SeqCst);

        keys.gone_once.store(true, Ordering::SeqCst);
        until("a gone key did not restart the stream", || {
            keys.starts.load(Ordering::SeqCst) == 2
        })
        .await;
        reach(&mut states, StreamState::Live).await;
        until("the second socket was not opened", || {
            server.paths.lock().unwrap().len() == 2
        })
        .await;
        assert_eq!(
            server.paths.lock().unwrap()[1],
            "/private/ws/secret-key-2".to_string()
        );
        assert_eq!(stream.losses(), 1);
        assert_eq!(stream.last_loss(), Some(StreamLoss::KeyGone));
        stream.stop().await;
        session.drain().await;
    }

    #[tokio::test]
    async fn a_closed_socket_goes_stale_and_is_opened_again() {
        let (api, keys) = key_service().await;
        let (base, server) = stream_server(vec![
            Play {
                frames: vec![order_event("order-3", "NEW")],
                then_close: true,
            },
            Play {
                frames: vec![order_event("order-3", "CANCELED")],
                then_close: false,
            },
        ])
        .await;
        let session = session(api, "stream_test_reopen");
        let (stream, mut events) =
            EventStream::open(fast(base, "stream_test_reopen"), session.caller());
        let mut states = stream.state_changes();
        let FuturesEvent::Order(first) = next(&mut events).await else {
            panic!("an order update was expected");
        };
        assert_eq!(
            first.status,
            crate::framework::private::request::OrderStatus::New
        );
        reach(&mut states, StreamState::Stale).await;
        let FuturesEvent::Order(second) = next(&mut events).await else {
            panic!("an order update was expected");
        };
        assert_eq!(
            second.status,
            crate::framework::private::request::OrderStatus::Canceled
        );
        reach(&mut states, StreamState::Live).await;
        assert_eq!(keys.starts.load(Ordering::SeqCst), 2);
        assert_eq!(server.paths.lock().unwrap().len(), 2);
        assert_eq!(stream.losses(), 1);
        assert_eq!(stream.last_loss(), Some(StreamLoss::Closed));
        stream.stop().await;
        session.drain().await;
    }

    #[tokio::test]
    async fn a_dropped_handle_or_receiver_stops_the_stream() {
        let (api, _keys) = key_service().await;
        let (base, server) = stream_server(vec![
            Play::default(),
            Play {
                frames: vec![order_event("order-4", "NEW")],
                then_close: false,
            },
        ])
        .await;
        let session = session(api, "stream_test_drop");
        let (stream, events) =
            EventStream::open(fast(base.clone(), "stream_test_drop"), session.caller());
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Live).await;
        drop(stream);
        reach(&mut states, StreamState::Stopped).await;
        until("a dropped handle left its socket open", || {
            server.closed.load(Ordering::SeqCst) == 1
        })
        .await;
        drop(events);

        let (stream, events) =
            EventStream::open(fast(base, "stream_test_drop"), session.caller());
        let mut states = stream.state_changes();
        drop(events);
        reach(&mut states, StreamState::Stopped).await;
        until("a dropped receiver left its socket open", || {
            server.closed.load(Ordering::SeqCst) == 2
        })
        .await;
        session.drain().await;
    }

    #[tokio::test]
    async fn without_a_key_the_stream_keeps_starting_and_stops_on_request() {
        let (base, server) = stream_server(Vec::new()).await;
        let session = session("ws://127.0.0.1:9".to_string(), "stream_test_nokey");
        let (stream, _events) =
            EventStream::open(fast(base, "stream_test_nokey"), session.caller());
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Stale).await;
        assert!(server.paths.lock().unwrap().is_empty());
        assert!(stream.losses() >= 1);
        assert_eq!(stream.last_loss(), Some(StreamLoss::KeyUnavailable));
        stream.stop().await;
        assert_eq!(*states.borrow(), StreamState::Stopped);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_refused_key_and_an_unreachable_stream_say_why_the_stream_is_stale() {
        let (api, keys) = key_service().await;
        keys.refusing.store(true, Ordering::SeqCst);
        let (base, server) = stream_server(Vec::new()).await;
        let session = session(api, "stream_test_refused");
        let (stream, _events) =
            EventStream::open(fast(base, "stream_test_refused"), session.caller());
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Stale).await;
        assert_eq!(
            stream.last_loss(),
            Some(StreamLoss::KeyRefused { code: Some(-2015) })
        );
        assert!(server.paths.lock().unwrap().is_empty());
        assert_eq!(keys.starts.load(Ordering::SeqCst), 0);
        stream.stop().await;

        keys.refusing.store(false, Ordering::SeqCst);
        let (stream, _events) = EventStream::open(
            fast(
                "ws://127.0.0.1:9/private".to_string(),
                "stream_test_refused",
            ),
            session.caller(),
        );
        let mut states = stream.state_changes();
        reach(&mut states, StreamState::Stale).await;
        assert_eq!(stream.last_loss(), Some(StreamLoss::NotOpened));
        assert!(keys.starts.load(Ordering::SeqCst) >= 1);
        stream.stop().await;
        session.drain().await;
    }
}
