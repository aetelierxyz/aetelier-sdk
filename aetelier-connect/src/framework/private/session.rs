use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::api::{
    ApiDecoder, ApiError, ApiEvent, ApiFrame, ApiHooks, ApiResponse, RateLimit,
    WS_API_LIFETIME,
};
use super::budget::{Cost, RequestBudget, WindowUsage, admit_within, method_cost};
use super::lists::{NewOrderList, OrderListRef, OrderListReport};
use super::request::{
    AccountSnapshot, AmendKeepPriority, CancelOrder, CancelReplace, CancelReplaceOutcome,
    HistoryQuery, NewOrder, OrderAnswer, OrderRef, OrderReport, ParseError, RequestError,
    SymbolFilters, TradeFill,
};
use super::sign::{KeyKind, KeyMaterial, canonical_ws_payload};
use super::sor::SorReport;
use super::status::{AccountState, Consistency};
use super::symbol::{BookTicker, PriceTicker, SymbolCommission, SymbolInfo};
use crate::clients::disconnect::{DisconnectReason, WssExitReason};
use crate::clients::reconnect::{ReconnectAction, ReconnectPolicy};
use crate::framework::budget::SourceMetrics;
use crate::framework::protocol::DeclaredSet;
use crate::framework::transport::{WssTransport, rotation_deadline};
use crate::framework::venue_http::{RetryClass, penalty_gate};

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_VENUE: &str = "binance";
pub const CLOSE_ALL_ATTEMPTS: u8 = 2;
pub const SUBSCRIPTION_NOT_ACTIVE: i64 = -2036;
pub const STREAM_TERMINATED: &str = "eventStreamTerminated";
const OUTBOUND_DEPTH: usize = 64;
const FRAME_DEPTH: usize = 256;
const DRAIN_TICK: Duration = Duration::from_millis(50);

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
    ApiKey,
    Signed,
    Explicit,
}

pub type CostTable = fn(&str, &Map<String, Value>) -> Cost;
pub const SPOT_CLOCK_METHOD: &str = "time";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogonReason {
    Timestamp,
    Signature,
    KeyFormat,
    KeyRejected,
}

impl LogonReason {
    pub fn of_code(code: i64) -> Option<Self> {
        match code {
            -1021 => Some(Self::Timestamp),
            -1022 => Some(Self::Signature),
            -2014 => Some(Self::KeyFormat),
            -2015 => Some(Self::KeyRejected),
            _ => None,
        }
    }

    pub fn is_fatal(self) -> bool {
        self != Self::Timestamp
    }
}

impl fmt::Display for LogonReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Timestamp => "timestamp outside the venue's window",
            Self::Signature => "signature not valid for the key",
            Self::KeyFormat => "api key format invalid",
            Self::KeyRejected => "api key, ip or permissions rejected",
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApiFailure {
    Rejected(ApiError),
    LogonRejected {
        reason: LogonReason,
        error: ApiError,
    },
    Unknown {
        method: String,
    },
    Limited {
        method: String,
        wait_ms: u64,
    },
    Disconnected,
    Draining,
    NotLoggedOn,
    WrongKeyKind {
        needed: KeyKind,
        have: KeyKind,
    },
    Malformed(String),
}

impl fmt::Display for ApiFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(e) => write!(f, "rejected: {e}"),
            Self::LogonRejected { reason, error } => {
                write!(f, "logon rejected, {reason}: {error}")
            }
            Self::Unknown { method } => {
                write!(f, "outcome unknown: no response to {method}")
            }
            Self::Limited { method, wait_ms } => {
                write!(
                    f,
                    "limited: {method} not sent, {wait_ms} ms until the limit lifts"
                )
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

#[derive(Debug, Clone, PartialEq)]
pub enum OrderFailure {
    Request(RequestError),
    Api(ApiFailure),
    Parse(ParseError),
    AcceptedUnread {
        client_id: String,
        error: ParseError,
    },
}

pub(super) fn accepted_unread(
    client_id: &str,
) -> impl FnOnce(ParseError) -> OrderFailure + '_ {
    move |error| OrderFailure::AcceptedUnread {
        client_id: client_id.to_string(),
        error,
    }
}

impl fmt::Display for OrderFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(e) => write!(f, "request: {e}"),
            Self::Api(e) => write!(f, "api: {e}"),
            Self::Parse(e) => write!(f, "parse: {e}"),
            Self::AcceptedUnread { client_id, error } => {
                write!(
                    f,
                    "accepted by the venue, answer unread, client id {client_id}: {error}"
                )
            }
        }
    }
}

impl std::error::Error for OrderFailure {}

impl From<RequestError> for OrderFailure {
    fn from(e: RequestError) -> Self {
        Self::Request(e)
    }
}

impl From<ApiFailure> for OrderFailure {
    fn from(e: ApiFailure) -> Self {
        Self::Api(e)
    }
}

impl From<ParseError> for OrderFailure {
    fn from(e: ParseError) -> Self {
        Self::Parse(e)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CloseAll {
    pub canceled: Vec<OrderReport>,
    pub cancel: Result<(), OrderFailure>,
    pub remaining: Result<Vec<OrderReport>, OrderFailure>,
    pub attempts: u8,
}

impl CloseAll {
    pub fn is_clean(&self) -> bool {
        matches!(&self.remaining, Ok(left) if left.is_empty())
    }
}

#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub endpoint: String,
    pub venue: String,
    pub request_timeout: Duration,
    pub recv_window_ms: Option<u64>,
    pub clock_method: String,
    pub cost: CostTable,
}

impl SessionConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            venue: DEFAULT_VENUE.to_string(),
            request_timeout: REQUEST_TIMEOUT,
            recv_window_ms: None,
            clock_method: SPOT_CLOCK_METHOD.to_string(),
            cost: method_cost,
        }
    }
}

type Pending = Mutex<HashMap<String, oneshot::Sender<ApiResponse>>>;

#[derive(Debug, Clone, PartialEq)]
struct Subscription {
    filter: Option<Value>,
    signed: bool,
}

#[derive(Debug, Clone, Default)]
struct Desired {
    logged_on: bool,
    subscription: Option<Subscription>,
}

struct Inner {
    material: Arc<KeyMaterial>,
    config: SessionConfig,
    outbound: Mutex<mpsc::Sender<Message>>,
    pending: Pending,
    state: watch::Sender<SessionState>,
    stopping: watch::Receiver<bool>,
    rotating: AtomicBool,
    authenticated: AtomicBool,
    desired: Mutex<Desired>,
    rejected: Mutex<Option<(LogonReason, ApiError)>>,
    budget: Mutex<RequestBudget>,
    clock_offset_ms: AtomicI64,
    next_id: AtomicU64,
    generation: AtomicU64,
    reconnects: AtomicU64,
    id_prefix: String,
}

impl Inner {
    fn state(&self) -> SessionState {
        *self.state.borrow()
    }

    fn set_state(&self, next: SessionState) {
        self.state.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next;
                true
            }
        });
    }

    fn venue_time_ms(&self) -> u64 {
        let adjusted = now_ms() as i64 + self.clock_offset_ms.load(Ordering::Relaxed);
        u64::try_from(adjusted).unwrap_or(0)
    }

    fn fail_pending(&self) {
        lock(&self.pending).clear();
    }

    async fn await_sendable(&self) -> Result<SessionState, ApiFailure> {
        let mut states = self.state.subscribe();
        let deadline = Instant::now() + self.config.request_timeout;
        loop {
            let state = *states.borrow_and_update();
            match state {
                SessionState::Draining if *self.stopping.borrow() => {
                    return Err(ApiFailure::Draining);
                }
                SessionState::Disconnected if !self.rotating.load(Ordering::Relaxed) => {
                    return Err(ApiFailure::Disconnected);
                }
                SessionState::Draining | SessionState::Disconnected => {
                    match tokio::time::timeout_at(deadline, states.changed()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) | Err(_) => return Err(ApiFailure::Disconnected),
                    }
                }
                sendable => return Ok(sendable),
            }
        }
    }

    fn is_authenticated(&self) -> bool {
        self.authenticated.load(Ordering::Relaxed)
    }

    fn unsubscribed_state(&self) -> SessionState {
        if self.is_authenticated() {
            SessionState::LoggedOn
        } else {
            SessionState::Connected
        }
    }

    fn sign(&self, params: &mut Map<String, Value>, explicit: bool) {
        params.insert("timestamp".into(), json!(self.venue_time_ms()));
        if let Some(window) = self.config.recv_window_ms {
            params.insert("recvWindow".into(), json!(window));
        }
        if explicit || !self.is_authenticated() {
            params.insert("apiKey".into(), json!(self.material.api_key.expose()));
            let payload = canonical_ws_payload(params);
            let signature = self.material.signer.sign(payload.as_bytes());
            params.insert("signature".into(), json!(signature));
        }
    }

    async fn request(
        &self,
        method: &str,
        mut params: Map<String, Value>,
        security: Security,
    ) -> Result<ApiResponse, ApiFailure> {
        self.await_sendable().await?;
        let cost = (self.config.cost)(method, &params);
        admit_within(&self.config.venue, self.config.request_timeout, || {
            lock(&self.budget).admit(&cost, self.venue_time_ms())
        })
        .await
        .map_err(|wait| ApiFailure::Limited {
            method: method.to_string(),
            wait_ms: u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        })?;
        self.await_sendable().await?;
        match security {
            Security::Public => {}
            Security::ApiKey => {
                if !self.is_authenticated() {
                    params.insert("apiKey".into(), json!(self.material.api_key.expose()));
                }
            }
            Security::Signed => self.sign(&mut params, false),
            Security::Explicit => self.sign(&mut params, true),
        }
        let id = format!(
            "{}-{}",
            self.id_prefix,
            self.next_id.fetch_add(1, Ordering::Relaxed)
        );
        let (tx, rx) = oneshot::channel();
        lock(&self.pending).insert(id.clone(), tx);
        let frame = json!({ "id": id, "method": method, "params": params });
        let outbound = lock(&self.outbound).clone();
        lock(&self.budget).charge(&cost, self.venue_time_ms());
        if outbound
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

    fn account_for(&self, response: &ApiResponse) {
        let now = self.venue_time_ms();
        if !response.rate_limits.is_empty() {
            lock(&self.budget).observe(&response.rate_limits, now);
        }
        if let Some(error) = &response.error
            && error.class() == RetryClass::Penalized
            && let Some(retry_after_ms) = error.retry_after_ms
        {
            let wait = retry_after_ms.saturating_sub(now);
            if wait > 0 {
                penalty_gate(&self.config.venue).penalize(Duration::from_millis(wait));
            }
        }
    }

    fn budget_usage(&self) -> Vec<WindowUsage> {
        lock(&self.budget).snapshot(self.venue_time_ms())
    }

    async fn call(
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

    async fn sync_clock(&self) -> Result<i64, ApiFailure> {
        let before = now_ms() as i64;
        let result = self
            .call(&self.config.clock_method, Map::new(), Security::Public)
            .await?;
        let after = now_ms() as i64;
        let server = result
            .get("serverTime")
            .and_then(|t| t.as_i64())
            .ok_or_else(|| ApiFailure::Malformed("time.serverTime".into()))?;
        let offset = server - (before + after) / 2;
        self.clock_offset_ms.store(offset, Ordering::Relaxed);
        Ok(offset)
    }

    fn logon_rejection(&self) -> Option<(LogonReason, ApiError)> {
        lock(&self.rejected).clone()
    }

    async fn do_logon(&self) -> Result<Value, ApiFailure> {
        let have = self.material.signer.kind();
        if have != KeyKind::Ed25519 {
            return Err(ApiFailure::WrongKeyKind {
                needed: KeyKind::Ed25519,
                have,
            });
        }
        if let Some((reason, error)) = self.logon_rejection() {
            return Err(ApiFailure::LogonRejected { reason, error });
        }
        let mut resampled = false;
        loop {
            let error = match self
                .call("session.logon", Map::new(), Security::Signed)
                .await
            {
                Ok(result) => {
                    self.authenticated.store(true, Ordering::Relaxed);
                    if self.state() == SessionState::Connected {
                        self.set_state(SessionState::LoggedOn);
                    }
                    return Ok(result);
                }
                Err(ApiFailure::Rejected(error)) => error,
                Err(other) => return Err(other),
            };
            let Some(reason) = error.code.and_then(LogonReason::of_code) else {
                return Err(ApiFailure::Rejected(error));
            };
            if reason == LogonReason::Timestamp && !resampled {
                resampled = true;
                self.sync_clock().await?;
                continue;
            }
            if reason.is_fatal() {
                *lock(&self.rejected) = Some((reason, error.clone()));
                lock(&self.desired).logged_on = false;
            }
            return Err(ApiFailure::LogonRejected { reason, error });
        }
    }

    async fn do_subscribe(&self, subscription: &Subscription) -> Result<u64, ApiFailure> {
        if !subscription.signed && !self.is_authenticated() {
            return Err(ApiFailure::NotLoggedOn);
        }
        let mut params = Map::new();
        if let Some(filter) = &subscription.filter {
            params.insert("filter".into(), filter.clone());
        }
        let result = if subscription.signed {
            self.call(
                "userDataStream.subscribe.signature",
                params,
                Security::Explicit,
            )
            .await?
        } else {
            self.call("userDataStream.subscribe", params, Security::Public)
                .await?
        };
        let id = result
            .get("subscriptionId")
            .and_then(|s| s.as_u64())
            .ok_or_else(|| {
                ApiFailure::Malformed("userDataStream.subscribe.subscriptionId".into())
            })?;
        self.set_state(SessionState::Subscribed);
        Ok(id)
    }

    async fn restore_desired(&self) {
        let desired = lock(&self.desired).clone();
        let logged_on = !desired.logged_on || self.do_logon().await.is_ok();
        if let Some(subscription) = desired.subscription
            && (logged_on || subscription.signed)
        {
            let _ = self.do_subscribe(&subscription).await;
        }
    }

    fn subscription_lost(&self) -> bool {
        if self.state() != SessionState::Subscribed {
            return false;
        }
        self.set_state(self.unsubscribed_state());
        true
    }

    async fn resubscribe(&self) {
        let subscription = lock(&self.desired).subscription.clone();
        if let Some(subscription) = subscription
            && !*self.stopping.borrow()
        {
            let _ = self.do_subscribe(&subscription).await;
        }
    }
}

fn lost_subscription_response(resp: &ApiResponse) -> bool {
    resp.error
        .as_ref()
        .and_then(|e| e.code)
        .is_some_and(|code| code == SUBSCRIPTION_NOT_ACTIVE)
}

fn stream_terminated(event: &ApiEvent) -> bool {
    event
        .event
        .get("e")
        .and_then(|e| e.as_str())
        .is_some_and(|e| e == STREAM_TERMINATED)
}

fn drain_deadline(cut_at: Option<Instant>, request_timeout: Duration) -> Option<Instant> {
    cut_at.map(|cut| cut.checked_sub(request_timeout).unwrap_or(cut))
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

async fn at(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

pub struct ApiSession {
    inner: Arc<Inner>,
    shutdown: watch::Sender<bool>,
    supervisor: Mutex<Option<JoinHandle<WssExitReason>>>,
}

#[derive(Clone)]
pub(super) struct SessionCaller {
    inner: Arc<Inner>,
}

impl SessionCaller {
    pub(super) async fn call(
        &self,
        method: &str,
        params: Map<String, Value>,
        security: Security,
    ) -> Result<Value, ApiFailure> {
        self.inner.call(method, params, security).await
    }
}

impl fmt::Debug for ApiSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiSession")
            .field("endpoint", &self.inner.config.endpoint)
            .field("state", &self.state())
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

pub(super) async fn wait_or_shutdown(
    delay: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => false,
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
    }
}

pub(super) async fn wait_for_gate(
    venue: &str,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    while let Some(remaining) = penalty_gate(venue).remaining() {
        if wait_or_shutdown(remaining, shutdown).await {
            return true;
        }
    }
    false
}

async fn supervise(
    inner: Arc<Inner>,
    mut shutdown: watch::Receiver<bool>,
    events: mpsc::Sender<ApiEvent>,
    first_outbound: mpsc::Receiver<Message>,
) -> WssExitReason {
    let mut policy = ReconnectPolicy::builder().build();
    let mut first_outbound = Some(first_outbound);
    loop {
        let out_rx = match first_outbound.take() {
            Some(rx) => rx,
            None => {
                let (out_tx, out_rx) = mpsc::channel(OUTBOUND_DEPTH);
                *lock(&inner.outbound) = out_tx;
                out_rx
            }
        };
        let (frame_tx, mut frame_rx) = mpsc::channel::<(ApiFrame, u64)>(FRAME_DEPTH);
        let hooks = Arc::new(ApiHooks::new(inner.config.endpoint.clone()));
        let mut notices = hooks.shutdown_notices();
        let (stop_tx, stop_rx) = watch::channel(false);
        let transport = WssTransport::<ApiHooks, ApiDecoder>::new(
            hooks,
            Vec::new(),
            DeclaredSet::default(),
        )
        .with_outbound(out_rx);
        let handle = tokio::spawn(transport.run(
            frame_tx,
            Arc::new(AtomicU64::new(0)),
            SourceMetrics::default(),
            Some(stop_rx),
        ));
        inner.generation.fetch_add(1, Ordering::Relaxed);
        inner.rotating.store(false, Ordering::Relaxed);
        inner.authenticated.store(false, Ordering::Relaxed);
        inner.set_state(SessionState::Connected);
        let restoring = Arc::clone(&inner);
        let restore = tokio::spawn(async move { restoring.restore_desired().await });
        let mut resubscribe: Option<JoinHandle<()>> = None;

        let request_timeout = inner.config.request_timeout;
        let mut drain_at = drain_deadline(
            rotation_deadline(Instant::now(), Some(WS_API_LIFETIME)),
            request_timeout,
        );
        let mut draining = false;
        let mut shutdown_open = true;
        let mut notices_open = true;
        let mut tick = tokio::time::interval(DRAIN_TICK);
        let mut connected_seen = false;
        loop {
            tokio::select! {
                received = frame_rx.recv() => {
                    let Some((frame, _receipt_us)) = received else {
                        break;
                    };
                    if !connected_seen {
                        connected_seen = true;
                        policy.on_connected();
                    }
                    match frame {
                        ApiFrame::Response(resp) => {
                            policy.on_message_received();
                            inner.account_for(&resp);
                            if lost_subscription_response(&resp) && inner.subscription_lost() {
                                if let Some(task) = resubscribe.take() {
                                    task.abort();
                                }
                                let again = Arc::clone(&inner);
                                resubscribe =
                                    Some(tokio::spawn(async move { again.resubscribe().await }));
                            }
                            let waiter = lock(&inner.pending).remove(&resp.id);
                            if let Some(waiter) = waiter {
                                let _ = waiter.send(resp);
                            }
                        }
                        ApiFrame::Event(event) => {
                            if stream_terminated(&event) && inner.subscription_lost() {
                                if let Some(task) = resubscribe.take() {
                                    task.abort();
                                }
                                let again = Arc::clone(&inner);
                                resubscribe =
                                    Some(tokio::spawn(async move { again.resubscribe().await }));
                            }
                            if events.send(event).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                changed = shutdown.changed(), if shutdown_open => {
                    if changed.is_err() || *shutdown.borrow_and_update() {
                        shutdown_open = false;
                        let _ = stop_tx.send(true);
                    }
                }
                changed = notices.changed(), if !draining && notices_open => {
                    match changed {
                        Ok(()) => {
                            if let Some(epoch_ms) = *notices.borrow_and_update() {
                                let remaining =
                                    Duration::from_millis(epoch_ms.saturating_sub(now_ms()));
                                let notice_cut =
                                    rotation_deadline(Instant::now(), Some(remaining));
                                drain_at = earliest(
                                    drain_at,
                                    drain_deadline(notice_cut, request_timeout),
                                );
                            }
                        }
                        Err(_) => notices_open = false,
                    }
                }
                _ = at(drain_at), if !draining => {
                    draining = true;
                    inner.rotating.store(true, Ordering::Relaxed);
                    inner.set_state(SessionState::Draining);
                }
                _ = tick.tick(), if draining => {
                    if lock(&inner.pending).is_empty() {
                        let _ = stop_tx.send(true);
                    }
                }
            }
        }
        restore.abort();
        if let Some(task) = resubscribe.take() {
            task.abort();
        }
        let exit = match handle.await {
            Ok(exit) => exit,
            Err(_) => WssExitReason::ConnectionFailed("transport task failed".into()),
        };
        inner.set_state(SessionState::Disconnected);
        inner.fail_pending();
        if *shutdown.borrow() {
            return exit;
        }
        inner.reconnects.fetch_add(1, Ordering::Relaxed);
        if draining {
            continue;
        }
        let reason = DisconnectReason::from(exit);
        let stop = match policy.next_action(&reason) {
            ReconnectAction::RetryImmediately => false,
            ReconnectAction::RetryAfter(delay) => {
                wait_or_shutdown(delay, &mut shutdown).await
            }
            ReconnectAction::CircuitOpen { until } => {
                let delay = until.saturating_duration_since(tokio::time::Instant::now());
                wait_or_shutdown(delay, &mut shutdown).await
            }
            ReconnectAction::GiveUp { reason } => {
                return WssExitReason::ConnectionFailed(reason);
            }
        };
        if stop || wait_for_gate(&inner.config.venue, &mut shutdown).await {
            return WssExitReason::StreamEnded;
        }
    }
}

impl ApiSession {
    pub fn connect(
        config: SessionConfig,
        material: impl Into<Arc<KeyMaterial>>,
    ) -> (Self, mpsc::Receiver<ApiEvent>) {
        let (event_tx, event_rx) = mpsc::channel(FRAME_DEPTH);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (out_tx, out_rx) = mpsc::channel(OUTBOUND_DEPTH);
        let (state_tx, _) = watch::channel(SessionState::Disconnected);
        let inner = Arc::new(Inner {
            material: material.into(),
            config,
            outbound: Mutex::new(out_tx),
            pending: Mutex::default(),
            state: state_tx,
            stopping: shutdown_rx.clone(),
            rotating: AtomicBool::new(false),
            authenticated: AtomicBool::new(false),
            desired: Mutex::default(),
            rejected: Mutex::default(),
            budget: Mutex::default(),
            clock_offset_ms: AtomicI64::new(0),
            next_id: AtomicU64::new(1),
            generation: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            id_prefix: format!("s{:x}", now_ms() & 0xff_ffff),
        });
        inner.set_state(SessionState::Connected);
        let supervisor =
            tokio::spawn(supervise(Arc::clone(&inner), shutdown_rx, event_tx, out_rx));
        let session = Self {
            inner,
            shutdown: shutdown_tx,
            supervisor: Mutex::new(Some(supervisor)),
        };
        (session, event_rx)
    }

    pub(super) fn caller(&self) -> SessionCaller {
        SessionCaller {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn state(&self) -> SessionState {
        self.inner.state()
    }

    pub fn state_changes(&self) -> watch::Receiver<SessionState> {
        self.inner.state.subscribe()
    }

    pub fn is_logged_on(&self) -> bool {
        self.inner.is_authenticated()
    }

    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Relaxed)
    }

    pub fn reconnects(&self) -> u64 {
        self.inner.reconnects.load(Ordering::Relaxed)
    }

    pub fn budget(&self) -> Vec<WindowUsage> {
        self.inner.budget_usage()
    }

    async fn exchange_info(
        &self,
        params: Map<String, Value>,
    ) -> Result<Value, ApiFailure> {
        let info = self.call("exchangeInfo", params, Security::Public).await?;
        let limits: Vec<RateLimit> = info
            .get("rateLimits")
            .and_then(|r| serde_json::from_value(r.clone()).ok())
            .unwrap_or_default();
        lock(&self.inner.budget).declare(&limits);
        Ok(info)
    }

    pub async fn declare_limits(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<WindowUsage>, ApiFailure> {
        let mut params = Map::new();
        if let Some(symbol) = symbol {
            params.insert("symbol".into(), json!(symbol));
        }
        self.exchange_info(params).await?;
        Ok(self.budget())
    }

    pub async fn symbol_info(&self, symbol: &str) -> Result<SymbolInfo, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let info = self.exchange_info(params).await?;
        SymbolInfo::parse_exchange_info(&info)?
            .into_iter()
            .find(|found| found.symbol == symbol)
            .ok_or_else(|| OrderFailure::Parse(ParseError::new("symbols")))
    }

    pub async fn symbols_info(
        &self,
        symbols: &[&str],
    ) -> Result<Vec<SymbolInfo>, OrderFailure> {
        let mut params = Map::new();
        if !symbols.is_empty() {
            params.insert("symbols".into(), json!(symbols));
        }
        let info = self.exchange_info(params).await?;
        Ok(SymbolInfo::parse_exchange_info(&info)?)
    }

    pub async fn price(&self, symbol: &str) -> Result<PriceTicker, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self.call("ticker.price", params, Security::Public).await?;
        Ok(PriceTicker::parse(&result)?)
    }

    pub async fn prices(
        &self,
        symbols: &[&str],
    ) -> Result<Vec<PriceTicker>, OrderFailure> {
        let mut params = Map::new();
        if !symbols.is_empty() {
            params.insert("symbols".into(), json!(symbols));
        }
        let result = self.call("ticker.price", params, Security::Public).await?;
        Ok(PriceTicker::parse_list(&result)?)
    }

    pub async fn book_ticker(&self, symbol: &str) -> Result<BookTicker, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self.call("ticker.book", params, Security::Public).await?;
        Ok(BookTicker::parse(&result)?)
    }

    pub async fn book_tickers(
        &self,
        symbols: &[&str],
    ) -> Result<Vec<BookTicker>, OrderFailure> {
        let mut params = Map::new();
        if !symbols.is_empty() {
            params.insert("symbols".into(), json!(symbols));
        }
        let result = self.call("ticker.book", params, Security::Public).await?;
        Ok(BookTicker::parse_list(&result)?)
    }

    pub fn clock_offset_ms(&self) -> i64 {
        self.inner.clock_offset_ms.load(Ordering::Relaxed)
    }

    pub fn set_clock_offset_ms(&self, offset: i64) {
        self.inner.clock_offset_ms.store(offset, Ordering::Relaxed);
    }

    pub fn declare_rate_limits(&self, limits: &[RateLimit]) {
        lock(&self.inner.budget).declare(limits);
    }

    pub fn venue_time_ms(&self) -> u64 {
        self.inner.venue_time_ms()
    }

    pub async fn request(
        &self,
        method: &str,
        params: Map<String, Value>,
        security: Security,
    ) -> Result<ApiResponse, ApiFailure> {
        self.inner.request(method, params, security).await
    }

    pub async fn call(
        &self,
        method: &str,
        params: Map<String, Value>,
        security: Security,
    ) -> Result<Value, ApiFailure> {
        self.inner.call(method, params, security).await
    }

    pub async fn sync_clock(&self) -> Result<i64, ApiFailure> {
        self.inner.sync_clock().await
    }

    pub async fn logon(&self) -> Result<Value, ApiFailure> {
        let result = self.inner.do_logon().await?;
        lock(&self.inner.desired).logged_on = true;
        Ok(result)
    }

    pub fn logon_rejection(&self) -> Option<LogonReason> {
        self.inner.logon_rejection().map(|(reason, _)| reason)
    }

    pub async fn status(&self) -> Result<Value, ApiFailure> {
        self.call("session.status", Map::new(), Security::Public)
            .await
    }

    pub async fn logout(&self) -> Result<Value, ApiFailure> {
        let keeps_events = {
            let mut desired = lock(&self.inner.desired);
            desired.logged_on = false;
            if desired.subscription.as_ref().is_some_and(|s| !s.signed) {
                desired.subscription = None;
            }
            desired.subscription.is_some()
        };
        let result = self
            .call("session.logout", Map::new(), Security::Public)
            .await?;
        self.inner.authenticated.store(false, Ordering::Relaxed);
        let subscribed = self.state() == SessionState::Subscribed;
        if self.state() == SessionState::LoggedOn || (subscribed && !keeps_events) {
            self.inner.set_state(SessionState::Connected);
        }
        Ok(result)
    }

    pub async fn subscribe_events(
        &self,
        filter: Option<Value>,
    ) -> Result<u64, ApiFailure> {
        self.subscribe(Subscription {
            filter,
            signed: false,
        })
        .await
    }

    pub async fn subscribe_events_signed(
        &self,
        filter: Option<Value>,
    ) -> Result<u64, ApiFailure> {
        self.subscribe(Subscription {
            filter,
            signed: true,
        })
        .await
    }

    async fn subscribe(&self, subscription: Subscription) -> Result<u64, ApiFailure> {
        let id = self.inner.do_subscribe(&subscription).await?;
        lock(&self.inner.desired).subscription = Some(subscription);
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
        lock(&self.inner.desired).subscription = None;
        self.call("userDataStream.unsubscribe", params, Security::Public)
            .await?;
        if self.state() == SessionState::Subscribed {
            self.inner.set_state(self.inner.unsubscribed_state());
        }
        Ok(())
    }

    pub async fn drain(self) -> WssExitReason {
        self.inner.set_state(SessionState::Draining);
        let _ = self.shutdown.send(true);
        let handle = lock(&self.supervisor).take();
        let Some(handle) = handle else {
            return WssExitReason::StreamEnded;
        };
        match tokio::time::timeout(self.inner.config.request_timeout, handle).await {
            Ok(Ok(exit)) => exit,
            Ok(Err(_)) => {
                WssExitReason::ConnectionFailed("supervisor task failed".into())
            }
            Err(_) => WssExitReason::ConnectionFailed("drain timed out".into()),
        }
    }

    pub async fn place_order(
        &self,
        order: &NewOrder,
        filters: Option<&SymbolFilters>,
        reference_price: Option<Decimal>,
    ) -> Result<OrderAnswer, OrderFailure> {
        let client_id = order.require_client_order_id()?;
        if let Some(filters) = filters {
            filters
                .check(order, reference_price)
                .map_err(RequestError::Filter)?;
        }
        let params = order.params()?;
        let result = self.call("order.place", params, Security::Signed).await?;
        OrderAnswer::parse(&result).map_err(accepted_unread(client_id))
    }

    pub async fn test_order(&self, order: &NewOrder) -> Result<Value, OrderFailure> {
        let params = order.params()?;
        Ok(self.call("order.test", params, Security::Signed).await?)
    }

    pub async fn cancel_order(
        &self,
        cancel: &CancelOrder,
    ) -> Result<OrderReport, OrderFailure> {
        let result = self
            .call("order.cancel", cancel.params(), Security::Signed)
            .await?;
        Ok(OrderReport::parse(&result)?)
    }

    pub async fn cancel_all(
        &self,
        symbol: &str,
    ) -> Result<Vec<OrderReport>, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self
            .call("openOrders.cancelAll", params, Security::Signed)
            .await?;
        Ok(OrderReport::parse_list(&result)?)
    }

    pub async fn close_all(&self, symbol: &str) -> CloseAll {
        let mut canceled = Vec::new();
        let mut attempts = 0u8;
        loop {
            attempts += 1;
            let cancel = match self.cancel_all(symbol).await {
                Ok(reports) => {
                    canceled.extend(reports);
                    Ok(())
                }
                Err(OrderFailure::Api(ApiFailure::Rejected(ref error)))
                    if error.code == Some(-2011) =>
                {
                    Ok(())
                }
                Err(failure) => Err(failure),
            };
            let remaining = self.open_orders(Some(symbol)).await;
            let clean = matches!(&remaining, Ok(left) if left.is_empty());
            if clean || attempts >= CLOSE_ALL_ATTEMPTS {
                return CloseAll {
                    canceled,
                    cancel,
                    remaining,
                    attempts,
                };
            }
        }
    }

    pub async fn cancel_replace(
        &self,
        replace: &CancelReplace,
        filters: Option<&SymbolFilters>,
        reference_price: Option<Decimal>,
    ) -> Result<CancelReplaceOutcome, OrderFailure> {
        replace.new_order.require_client_order_id()?;
        if let Some(filters) = filters {
            filters
                .check(&replace.new_order, reference_price)
                .map_err(RequestError::Filter)?;
        }
        let params = replace.params()?;
        let response = self
            .request("order.cancelReplace", params, Security::Signed)
            .await?;
        let body = match (&response.error, &response.result) {
            (Some(error), _) => error.data.clone().unwrap_or(Value::Null),
            (None, Some(result)) => result.clone(),
            (None, None) => Value::Null,
        };
        if body.get("cancelResult").is_none() {
            return match response.into_result() {
                Ok(_) => Err(OrderFailure::Parse(ParseError::new("cancelResult"))),
                Err(error) => Err(OrderFailure::Api(ApiFailure::Rejected(error))),
            };
        }
        Ok(CancelReplaceOutcome::parse(response.status, &body)?)
    }

    pub async fn amend_keep_priority(
        &self,
        amend: &AmendKeepPriority,
    ) -> Result<OrderReport, OrderFailure> {
        let result = self
            .call("order.amend.keepPriority", amend.params(), Security::Signed)
            .await?;
        let amended = result
            .get("amendedOrder")
            .ok_or_else(|| ParseError::new("amendedOrder"))?;
        Ok(OrderReport::parse_amended(amended)?)
    }

    pub async fn order_status(
        &self,
        symbol: &str,
        by: &OrderRef,
    ) -> Result<OrderReport, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        by.insert(&mut params, "orderId", "origClientOrderId");
        let result = self.call("order.status", params, Security::Signed).await?;
        Ok(OrderReport::parse(&result)?)
    }

    pub async fn open_orders(
        &self,
        symbol: Option<&str>,
    ) -> Result<Vec<OrderReport>, OrderFailure> {
        let mut params = Map::new();
        if let Some(symbol) = symbol {
            params.insert("symbol".into(), json!(symbol));
        }
        let result = self
            .call("openOrders.status", params, Security::Signed)
            .await?;
        Ok(OrderReport::parse_list(&result)?)
    }

    pub async fn account_status(
        &self,
        omit_zero_balances: bool,
    ) -> Result<AccountSnapshot, OrderFailure> {
        let mut params = Map::new();
        if omit_zero_balances {
            params.insert("omitZeroBalances".into(), json!(true));
        }
        let result = self
            .call("account.status", params, Security::Signed)
            .await?;
        Ok(AccountSnapshot::parse(&result)?)
    }

    pub async fn account_consistency(
        &self,
        account: &mut AccountState,
        bound_for: impl Fn(&str) -> Decimal,
    ) -> Result<Consistency, OrderFailure> {
        let fresh = self.account_status(true).await?;
        Ok(account.check_consistency(&fresh, bound_for))
    }

    pub async fn my_trades(
        &self,
        symbol: &str,
        order_id: Option<u64>,
        from_id: Option<u64>,
        limit: Option<u32>,
    ) -> Result<Vec<TradeFill>, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        if let Some(order_id) = order_id {
            params.insert("orderId".into(), json!(order_id));
        }
        if let Some(from_id) = from_id {
            params.insert("fromId".into(), json!(from_id));
        }
        if let Some(limit) = limit {
            params.insert("limit".into(), json!(limit));
        }
        let result = self.call("myTrades", params, Security::Signed).await?;
        Ok(TradeFill::parse_list(&result)?)
    }

    pub async fn all_orders(
        &self,
        symbol: &str,
        query: &HistoryQuery,
    ) -> Result<Vec<OrderReport>, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        query.insert(&mut params, "orderId");
        let result = self.call("allOrders", params, Security::Signed).await?;
        Ok(OrderReport::parse_list(&result)?)
    }

    pub async fn commission(
        &self,
        symbol: &str,
    ) -> Result<SymbolCommission, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        let result = self
            .call("account.commission", params, Security::Signed)
            .await?;
        Ok(SymbolCommission::parse(&result)?)
    }

    pub async fn unfilled_order_count(&self) -> Result<Vec<RateLimit>, ApiFailure> {
        let result = self
            .call("account.rateLimits.orders", Map::new(), Security::Signed)
            .await?;
        let limits: Vec<RateLimit> = serde_json::from_value(result)
            .map_err(|_| ApiFailure::Malformed("account.rateLimits.orders".into()))?;
        lock(&self.inner.budget).observe(&limits, self.venue_time_ms());
        Ok(limits)
    }

    pub async fn place_order_list(
        &self,
        list: &NewOrderList,
        filters: Option<&SymbolFilters>,
        reference_price: Option<Decimal>,
    ) -> Result<OrderListReport, OrderFailure> {
        list.require_client_order_ids()?;
        let params = list.params()?;
        if let Some(filters) = filters {
            let at_once = list.placed_at_once();
            for (at, order) in list.orders().into_iter().enumerate() {
                let reference = if at < at_once { reference_price } else { None };
                filters
                    .check(order, reference)
                    .map_err(RequestError::Filter)?;
            }
        }
        let result = self.call(list.method(), params, Security::Signed).await?;
        let list_id = list.list_client_order_id.as_deref().unwrap_or_default();
        OrderListReport::parse(&result).map_err(accepted_unread(list_id))
    }

    pub async fn cancel_order_list(
        &self,
        symbol: &str,
        by: &OrderListRef,
        new_client_order_id: Option<&str>,
    ) -> Result<OrderListReport, OrderFailure> {
        let mut params = Map::new();
        params.insert("symbol".into(), json!(symbol));
        by.insert(&mut params, "listClientOrderId");
        if let Some(id) = new_client_order_id {
            params.insert("newClientOrderId".into(), json!(id));
        }
        let result = self
            .call("orderList.cancel", params, Security::Signed)
            .await?;
        Ok(OrderListReport::parse(&result)?)
    }

    pub async fn order_list_status(
        &self,
        by: &OrderListRef,
    ) -> Result<OrderListReport, OrderFailure> {
        let mut params = Map::new();
        by.insert(&mut params, "origClientOrderId");
        let result = self
            .call("orderList.status", params, Security::Signed)
            .await?;
        Ok(OrderListReport::parse(&result)?)
    }

    pub async fn open_order_lists(&self) -> Result<Vec<OrderListReport>, OrderFailure> {
        let result = self
            .call("openOrderLists.status", Map::new(), Security::Signed)
            .await?;
        Ok(OrderListReport::parse_list(&result)?)
    }

    pub async fn all_order_lists(
        &self,
        query: &HistoryQuery,
    ) -> Result<Vec<OrderListReport>, OrderFailure> {
        let mut params = Map::new();
        query.insert(&mut params, "fromId");
        let result = self.call("allOrderLists", params, Security::Signed).await?;
        Ok(OrderListReport::parse_list(&result)?)
    }

    pub async fn place_sor_order(
        &self,
        order: &NewOrder,
        filters: Option<&SymbolFilters>,
        reference_price: Option<Decimal>,
    ) -> Result<SorReport, OrderFailure> {
        let client_id = order.require_client_order_id()?;
        if let Some(filters) = filters {
            filters
                .check(order, reference_price)
                .map_err(RequestError::Filter)?;
        }
        let params = order.sor_params()?;
        let result = self
            .call("sor.order.place", params, Security::Signed)
            .await?;
        SorReport::parse(&result).map_err(accepted_unread(client_id))
    }

    pub async fn test_sor_order(&self, order: &NewOrder) -> Result<Value, OrderFailure> {
        let params = order.sor_params()?;
        Ok(self
            .call("sor.order.test", params, Security::Signed)
            .await?)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::private::sign::{ApiKey, Ed25519Signer, HmacSigner, Signer};
    use crate::framework::private::status::{AccountState, AccountStateKind};
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::AtomicUsize;

    const SEED: [u8; 32] = [7u8; 32];

    #[derive(Default)]
    struct Counters {
        connections: AtomicUsize,
        logons: AtomicUsize,
        logon_attempts: AtomicUsize,
        subscriptions: AtomicUsize,
    }

    fn material_with_key(key: &str) -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new(key.into()),
            signer: Signer::Ed25519(Ed25519Signer::from_seed(&SEED)),
        }
    }

    fn ed25519_material() -> KeyMaterial {
        material_with_key("test-key")
    }

    fn reply(id: &Value, result: Value) -> String {
        json!({ "id": id, "status": 200, "result": result }).to_string()
    }

    fn rejection(id: &Value, status: u16, code: i64, msg: &str) -> String {
        json!({ "id": id, "status": status, "error": { "code": code, "msg": msg } })
            .to_string()
    }

    fn report(params: &Value, order_id: u64, status: &str, executed: &str) -> Value {
        json!({
            "symbol": params.get("symbol").cloned().unwrap_or(json!("BTCUSDT")),
            "orderId": order_id,
            "orderListId": -1,
            "clientOrderId": params.get("newClientOrderId").cloned().unwrap_or(json!("srv-1")),
            "origClientOrderId": params.get("origClientOrderId").cloned().unwrap_or(Value::Null),
            "transactTime": now_ms(),
            "price": params.get("price").cloned().unwrap_or(json!("100.00")),
            "origQty": params.get("quantity").cloned().unwrap_or(json!("1.000")),
            "executedQty": executed,
            "cummulativeQuoteQty": "0.00000000",
            "status": status,
            "timeInForce": params.get("timeInForce").cloned().unwrap_or(json!("GTC")),
            "type": params.get("type").cloned().unwrap_or(json!("LIMIT")),
            "side": params.get("side").cloned().unwrap_or(json!("BUY")),
            "workingTime": now_ms(),
            "fills": [],
            "selfTradePreventionMode": "NONE"
        })
    }

    fn ack(params: &Value, order_id: u64) -> Value {
        json!({
            "symbol": params.get("symbol").cloned().unwrap_or(json!("BTCUSDT")),
            "orderId": order_id,
            "orderListId": -1,
            "clientOrderId": params.get("newClientOrderId").cloned().unwrap_or(json!("srv-1")),
            "transactTime": now_ms()
        })
    }

    fn placed(params: &Value, order_id: u64) -> Value {
        let full_by_default =
            matches!(params["type"].as_str(), Some("LIMIT" | "MARKET") | None);
        match params["newOrderRespType"].as_str() {
            Some("ACK") => ack(params, order_id),
            None if !full_by_default => ack(params, order_id),
            _ => report(params, order_id, "NEW", "0.00000000"),
        }
    }

    fn amended(params: &Value, order_id: u64) -> Value {
        json!({
            "symbol": params.get("symbol").cloned().unwrap_or(json!("BTCUSDT")),
            "orderId": order_id,
            "orderListId": -1,
            "origClientOrderId": params.get("origClientOrderId").cloned().unwrap_or(json!("c-1")),
            "clientOrderId": params.get("newClientOrderId").cloned().unwrap_or(json!("srv-2")),
            "price": "100.00",
            "qty": params.get("newQty").cloned().unwrap_or(json!("1.000")),
            "executedQty": "0.00000000",
            "preventedQty": "0.00000000",
            "quoteOrderQty": "0.00000000",
            "cumulativeQuoteQty": "0.00000000",
            "status": "NEW",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "side": "BUY",
            "workingTime": now_ms(),
            "selfTradePreventionMode": "NONE"
        })
    }

    fn listed(method: &str, params: &Value) -> Value {
        let symbol = params.get("symbol").cloned().unwrap_or(json!("BTCUSDT"));
        let legs: Vec<(&str, &str)> = match method {
            "orderList.place.oco" => vec![("above", "NEW"), ("below", "NEW")],
            "orderList.place.oto" => {
                vec![("working", "NEW"), ("pending", "PENDING_NEW")]
            }
            _ => vec![
                ("working", "NEW"),
                ("pendingAbove", "PENDING_NEW"),
                ("pendingBelow", "PENDING_NEW"),
            ],
        };
        let ack_only = params["newOrderRespType"] == "ACK";
        let mut orders = Vec::new();
        let mut reports = Vec::new();
        for (at, (prefix, status)) in legs.iter().enumerate() {
            let order_id = 100 + at as u64;
            let client = params
                .get(format!("{prefix}ClientOrderId"))
                .cloned()
                .unwrap_or(json!(format!("srv-{at}")));
            orders.push(
                json!({ "symbol": symbol, "orderId": order_id, "clientOrderId": client }),
            );
            let leg = json!({
                "symbol": symbol,
                "newClientOrderId": client,
                "type": params[format!("{prefix}Type")],
                "price": params.get(format!("{prefix}Price")).cloned().unwrap_or(json!("0"))
            });
            let mut body = if ack_only {
                ack(&leg, order_id)
            } else {
                report(&leg, order_id, status, "0.00000000")
            };
            body["orderListId"] = json!(77);
            reports.push(body);
        }
        json!({
            "orderListId": 77,
            "contingencyType": if method == "orderList.place.oco" { "OCO" } else { "OTO" },
            "listStatusType": "EXEC_STARTED",
            "listOrderStatus": "EXECUTING",
            "listClientOrderId": params.get("listClientOrderId").cloned().unwrap_or(json!("srv-list")),
            "transactionTime": now_ms(),
            "symbol": symbol,
            "orders": orders,
            "orderReports": reports
        })
    }

    fn described(symbol: &Value) -> Value {
        json!({
            "symbol": symbol,
            "status": "TRADING",
            "baseAsset": "BTC",
            "baseAssetPrecision": 8,
            "quoteAsset": "USDT",
            "quoteAssetPrecision": 8,
            "orderTypes": ["LIMIT", "LIMIT_MAKER", "MARKET", "STOP_LOSS", "STOP_LOSS_LIMIT"],
            "icebergAllowed": true,
            "ocoAllowed": true,
            "otoAllowed": true,
            "quoteOrderQtyMarketAllowed": true,
            "allowTrailingStop": true,
            "cancelReplaceAllowed": true,
            "amendAllowed": true,
            "isSpotTradingAllowed": true,
            "filters": [
                { "filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "1000000", "tickSize": "0.01" },
                { "filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "9000", "stepSize": "0.001" },
                { "filterType": "MAX_NUM_ORDERS", "maxNumOrders": 200 }
            ],
            "defaultSelfTradePreventionMode": "EXPIRE_MAKER",
            "allowedSelfTradePreventionModes": ["EXPIRE_MAKER", "EXPIRE_TAKER"]
        })
    }

    async fn mock_ws_api() -> String {
        mock_ws_api_counted().await.0
    }

    async fn mock_ws_api_counted() -> (String, Arc<Counters>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let counters = Arc::new(Counters::default());
        let served = Arc::clone(&counters);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let counters = Arc::clone(&served);
                tokio::spawn(async move {
                    counters.connections.fetch_add(1, Ordering::Relaxed);
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    let mut logged_on = false;
                    let mut skew_answered = false;
                    let mut orders_seen: u64 = 0;
                    let mut residual_checks: u64 = 0;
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
                            "disconnect.me" => break,
                            "terminate.me" => {
                                let terminated = json!({
                                    "subscriptionId": 0,
                                    "event": { "e": "eventStreamTerminated", "E": now_ms() }
                                })
                                .to_string();
                                ws.send(Message::Text(terminated.into())).await.unwrap();
                                reply(&id, json!({}))
                            }
                            "shutdown.me" => {
                                let lead = params["leadMs"].as_u64().unwrap_or(1_000);
                                let notice = json!({
                                    "event": { "e": "serverShutdown", "E": now_ms(), "T": now_ms() + lead }
                                })
                                .to_string();
                                ws.send(Message::Text(notice.into())).await.unwrap();
                                reply(&id, json!({}))
                            }
                            "session.logon" => {
                                counters.logon_attempts.fetch_add(1, Ordering::Relaxed);
                                let key = params["apiKey"].as_str().unwrap_or_default();
                                let revoked = key == "revoked"
                                    && counters.logons.load(Ordering::Relaxed) >= 1;
                                if !signed {
                                    rejection(&id, 400, -1102, "signature missing")
                                } else if key == "skewed" && !skew_answered {
                                    skew_answered = true;
                                    rejection(
                                        &id,
                                        400,
                                        -1021,
                                        "Timestamp for this request is outside of the recvWindow.",
                                    )
                                } else if key == "skewed-forever" {
                                    rejection(
                                        &id,
                                        400,
                                        -1021,
                                        "Timestamp for this request is outside of the recvWindow.",
                                    )
                                } else if key == "bad-sig" {
                                    rejection(
                                        &id,
                                        400,
                                        -1022,
                                        "Signature for this request is not valid.",
                                    )
                                } else if key == "bad-fmt" {
                                    rejection(&id, 400, -2014, "API-key format invalid.")
                                } else if key == "rejected" || revoked {
                                    rejection(
                                        &id,
                                        401,
                                        -2015,
                                        "Invalid API-key, IP, or permissions for action.",
                                    )
                                } else {
                                    logged_on = true;
                                    counters.logons.fetch_add(1, Ordering::Relaxed);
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
                                    counters
                                        .subscriptions
                                        .fetch_add(1, Ordering::Relaxed);
                                    let ack = reply(&id, json!({ "subscriptionId": 0 }));
                                    ws.send(Message::Text(ack.into())).await.unwrap();
                                    json!({
                                        "subscriptionId": 0,
                                        "event": { "e": "outboundAccountPosition", "E": 1, "u": 1, "B": [] }
                                    })
                                    .to_string()
                                }
                            }
                            "userDataStream.unsubscribe" => reply(&id, json!({})),
                            "order.test" => reply(&id, json!({})),
                            "order.place" => {
                                if params["symbol"] == "SILENT" {
                                    continue;
                                }
                                if params["symbol"] == "BANNED" {
                                    let banned = json!({
                                        "id": id,
                                        "status": 418,
                                        "error": {
                                            "code": -1003,
                                            "msg": "Way too much request weight used; IP banned",
                                            "data": { "serverTime": now_ms(), "retryAfter": now_ms() + 2_500 }
                                        }
                                    })
                                    .to_string();
                                    ws.send(Message::Text(banned.into())).await.unwrap();
                                    break;
                                }
                                if params["symbol"] == "NOSUB" {
                                    rejection(&id, 400, -2036, "subscription not active")
                                } else if params["symbol"] == "BUSY" {
                                    json!({
                                        "id": id,
                                        "status": 429,
                                        "error": {
                                            "code": -1003,
                                            "msg": "Too many requests",
                                            "data": { "serverTime": now_ms(), "retryAfter": now_ms() + 400 }
                                        }
                                    })
                                    .to_string()
                                } else if logged_on && params.get("signature").is_some() {
                                    rejection(&id, 400, -1104, "signature after logon")
                                } else if !logged_on && !signed {
                                    rejection(&id, 400, -1002, "unauthorized")
                                } else if params.get("timestamp").is_none() {
                                    rejection(&id, 400, -1102, "timestamp missing")
                                } else if params["symbol"] == "UNREAD" {
                                    reply(
                                        &id,
                                        json!({
                                            "symbol": "UNREAD",
                                            "orderId": 909,
                                            "clientOrderId": params["newClientOrderId"],
                                            "status": "NEW"
                                        }),
                                    )
                                } else {
                                    orders_seen += 1;
                                    json!({
                                        "id": id,
                                        "status": 200,
                                        "result": placed(&params, 1),
                                        "rateLimits": [
                                            { "rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000, "count": 5 },
                                            { "rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50, "count": orders_seen },
                                            { "rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 160000, "count": orders_seen }
                                        ]
                                    })
                                    .to_string()
                                }
                            }
                            "exchangeInfo" => reply(
                                &id,
                                json!({
                                    "rateLimits": [
                                        { "rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000 },
                                        { "rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50 },
                                        { "rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 160000 },
                                        { "rateLimitType": "RAW_REQUESTS", "interval": "MINUTE", "intervalNum": 5, "limit": 61000 }
                                    ],
                                    "symbols": match params["symbols"].as_array() {
                                        Some(names) => names.iter().map(described).collect::<Vec<_>>(),
                                        None => vec![described(&params["symbol"])],
                                    }
                                }),
                            ),
                            "order.cancel" => {
                                let order_id = params
                                    .get("orderId")
                                    .and_then(|o| o.as_u64())
                                    .unwrap_or(1);
                                reply(
                                    &id,
                                    report(&params, order_id, "CANCELED", "0.00000000"),
                                )
                            }
                            "openOrders.cancelAll" => {
                                if params["symbol"] == "EMPTY" {
                                    rejection(&id, 400, -2011, "Unknown order sent.")
                                } else {
                                    reply(
                                        &id,
                                        json!([
                                            report(&params, 1, "CANCELED", "0.00000000"),
                                            report(&params, 2, "CANCELED", "0.50000000"),
                                            { "orderListId": 5, "contingencyType": "OCO", "orders": [] }
                                        ]),
                                    )
                                }
                            }
                            "order.cancelReplace" => {
                                if params["cancelOrderId"] == 409 {
                                    json!({
                                        "id": id,
                                        "status": 400,
                                        "error": {
                                            "code": -2022,
                                            "msg": "Order cancel-replace failed.",
                                            "data": {
                                                "cancelResult": "FAILURE",
                                                "newOrderResult": "NOT_ATTEMPTED",
                                                "cancelResponse": { "code": -2011, "msg": "Unknown order sent." },
                                                "newOrderResponse": Value::Null
                                            }
                                        }
                                    })
                                    .to_string()
                                } else if params["cancelOrderId"] == 2021 {
                                    json!({
                                        "id": id,
                                        "status": 409,
                                        "error": {
                                            "code": -2021,
                                            "msg": "Order cancel-replace partially failed.",
                                            "data": {
                                                "cancelResult": "SUCCESS",
                                                "newOrderResult": "FAILURE",
                                                "cancelResponse": report(&params, 2021, "CANCELED", "0.00000000"),
                                                "newOrderResponse": { "code": -1013, "msg": "Filter failure: LOT_SIZE" }
                                            }
                                        }
                                    })
                                    .to_string()
                                } else {
                                    reply(
                                        &id,
                                        json!({
                                            "cancelResult": "SUCCESS",
                                            "newOrderResult": "SUCCESS",
                                            "cancelResponse": report(&params, 1, "CANCELED", "0.00000000"),
                                            "newOrderResponse": placed(&params, 2)
                                        }),
                                    )
                                }
                            }
                            "order.amend.keepPriority" => reply(
                                &id,
                                json!({
                                    "transactTime": now_ms(),
                                    "executionId": 7,
                                    "amendedOrder": amended(&params, 1)
                                }),
                            ),
                            "order.status" => {
                                match params["origClientOrderId"].as_str() {
                                    Some("gone-2") => {
                                        let mut filled =
                                            report(&params, 22, "FILLED", "1.000");
                                        filled["clientOrderId"] = json!("gone-2");
                                        reply(&id, filled)
                                    }
                                    Some("ghost-3") => rejection(
                                        &id,
                                        400,
                                        -2013,
                                        "Order does not exist.",
                                    ),
                                    _ => reply(
                                        &id,
                                        report(
                                            &params,
                                            1,
                                            "PARTIALLY_FILLED",
                                            "0.50000000",
                                        ),
                                    ),
                                }
                            }
                            "openOrders.status" if params["symbol"] == "NOREAD" => {
                                rejection(&id, 400, -1102, "symbol unreadable")
                            }
                            "openOrders.status" => {
                                let one_open =
                                    json!([report(&params, 1, "NEW", "0.00000000")]);
                                let open = match params["symbol"].as_str() {
                                    Some("CLEAN") | Some("EMPTY") => json!([]),
                                    Some("RECOVER") => {
                                        let mut kept =
                                            report(&params, 11, "NEW", "0.00000000");
                                        kept["clientOrderId"] = json!("kept-1");
                                        let mut orphan =
                                            report(&params, 99, "NEW", "0.00000000");
                                        orphan["clientOrderId"] = json!("orphan-9");
                                        json!([kept, orphan])
                                    }
                                    Some("RESIDUAL") => {
                                        residual_checks += 1;
                                        if residual_checks > 1 {
                                            json!([])
                                        } else {
                                            one_open
                                        }
                                    }
                                    _ => one_open,
                                };
                                reply(&id, open)
                            }
                            "account.status" => reply(
                                &id,
                                json!({
                                    "makerCommission": 10,
                                    "takerCommission": 10,
                                    "commissionRates": { "maker": "0.00100000", "taker": "0.00100000", "buyer": "0", "seller": "0" },
                                    "canTrade": true,
                                    "balances": [
                                        { "asset": "BTC", "free": "1.50000000", "locked": "0.25000000" },
                                        { "asset": "USDT", "free": "1000.00000000", "locked": "0.00000000" }
                                    ],
                                    "permissions": ["SPOT"],
                                    "uid": 42,
                                    "updateTime": now_ms()
                                }),
                            ),
                            "myTrades" => reply(
                                &id,
                                json!([{
                                    "symbol": params["symbol"], "id": 9, "orderId": 1, "orderListId": -1,
                                    "price": "100.00000000", "qty": "0.50000000", "quoteQty": "50.00000000",
                                    "commission": "0.00050000", "commissionAsset": "BTC", "time": now_ms(),
                                    "isBuyer": true, "isMaker": true, "isBestMatch": true
                                }]),
                            ),
                            "userDataStream.subscribe.signature" => {
                                if !signed {
                                    rejection(&id, 400, -1102, "signature missing")
                                } else {
                                    counters
                                        .subscriptions
                                        .fetch_add(1, Ordering::Relaxed);
                                    let ack = reply(&id, json!({ "subscriptionId": 3 }));
                                    ws.send(Message::Text(ack.into())).await.unwrap();
                                    json!({
                                        "subscriptionId": 3,
                                        "event": { "e": "outboundAccountPosition", "E": 1, "u": 1, "B": [] }
                                    })
                                    .to_string()
                                }
                            }
                            "ticker.price" => match params["symbol"].as_str() {
                                Some(symbol) => reply(
                                    &id,
                                    json!({ "symbol": symbol, "price": "100.50" }),
                                ),
                                None => reply(
                                    &id,
                                    json!([
                                        { "symbol": "BTCUSDT", "price": "100.50" },
                                        { "symbol": "ETHUSDT", "price": "10.25" }
                                    ]),
                                ),
                            },
                            "ticker.book" => {
                                let quote = |symbol: &str| {
                                    json!({
                                        "symbol": symbol, "bidPrice": "100.40", "bidQty": "2.5",
                                        "askPrice": "100.60", "askQty": "1.5"
                                    })
                                };
                                match params["symbol"].as_str() {
                                    Some(symbol) => reply(&id, quote(symbol)),
                                    None => reply(
                                        &id,
                                        json!([quote("BTCUSDT"), quote("ETHUSDT")]),
                                    ),
                                }
                            }
                            "allOrders" => {
                                let first = params["orderId"].as_u64().unwrap_or(1);
                                let mut filled =
                                    report(&params, first, "FILLED", "1.000");
                                filled["cummulativeQuoteQty"] = json!("100.00000000");
                                reply(
                                    &id,
                                    json!([
                                        filled,
                                        report(
                                            &params,
                                            first + 1,
                                            "CANCELED",
                                            "0.00000000"
                                        )
                                    ]),
                                )
                            }
                            "account.commission" => reply(
                                &id,
                                json!({
                                    "symbol": params["symbol"],
                                    "standardCommission": { "maker": "0.00100000", "taker": "0.00200000", "buyer": "0", "seller": "0" },
                                    "taxCommission": { "maker": "0", "taker": "0", "buyer": "0", "seller": "0" },
                                    "discount": { "enabledForAccount": true, "enabledForSymbol": true, "discountAsset": "BNB", "discount": "0.75000000" }
                                }),
                            ),
                            "account.rateLimits.orders" => reply(
                                &id,
                                json!([
                                    { "rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50, "count": 12 },
                                    { "rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 160000, "count": 4043 }
                                ]),
                            ),
                            "orderList.place.oco"
                            | "orderList.place.oto"
                            | "orderList.place.otoco" => {
                                if logged_on && params.get("signature").is_some() {
                                    rejection(&id, 400, -1104, "signature after logon")
                                } else if !logged_on && !signed {
                                    rejection(&id, 400, -1002, "unauthorized")
                                } else {
                                    reply(&id, listed(&method, &params))
                                }
                            }
                            "orderList.cancel" => {
                                let mut done = listed("orderList.place.oco", &params);
                                done["listStatusType"] = json!("ALL_DONE");
                                done["listOrderStatus"] = json!("ALL_DONE");
                                for canceled in
                                    done["orderReports"].as_array_mut().unwrap()
                                {
                                    canceled["status"] = json!("CANCELED");
                                }
                                if let Some(by_id) = params.get("orderListId") {
                                    done["orderListId"] = by_id.clone();
                                }
                                reply(&id, done)
                            }
                            "orderList.status" => {
                                let mut found = listed("orderList.place.oco", &params);
                                found.as_object_mut().unwrap().remove("orderReports");
                                if let Some(name) = params.get("origClientOrderId") {
                                    found["listClientOrderId"] = name.clone();
                                }
                                reply(&id, found)
                            }
                            "openOrderLists.status" => {
                                let mut open = listed("orderList.place.oto", &params);
                                open.as_object_mut().unwrap().remove("orderReports");
                                reply(&id, json!([open]))
                            }
                            "allOrderLists" => {
                                let mut first = listed("orderList.place.oco", &params);
                                first.as_object_mut().unwrap().remove("orderReports");
                                if let Some(from) = params.get("fromId") {
                                    first["orderListId"] = from.clone();
                                }
                                let mut second = first.clone();
                                second["listOrderStatus"] = json!("ALL_DONE");
                                second["listStatusType"] = json!("ALL_DONE");
                                reply(&id, json!([first, second]))
                            }
                            "sor.order.test" => reply(&id, json!({})),
                            "sor.order.place" => {
                                let mut routed = report(&params, 31, "FILLED", "1.000");
                                routed["workingFloor"] = json!("SOR");
                                routed["usedSor"] = json!(true);
                                routed["fills"] = json!([{
                                    "matchType": "ONE_PARTY_TRADE_REPORT", "price": "100.00", "qty": "1.000",
                                    "commission": "0.00000000", "commissionAsset": "BTC", "tradeId": -1, "allocId": 4
                                }]);
                                reply(&id, json!([routed]))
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
        (format!("ws://{addr}"), counters)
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

    async fn wait_until(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
        let started = tokio::time::Instant::now();
        while started.elapsed() < deadline {
            if condition() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        condition()
    }

    async fn next_state(states: &mut watch::Receiver<SessionState>) -> SessionState {
        tokio::time::timeout(Duration::from_secs(2), states.changed())
            .await
            .expect("a state change within two seconds")
            .expect("a live session");
        *states.borrow_and_update()
    }

    #[tokio::test]
    async fn an_unread_placing_answer_is_accepted_with_its_client_id() {
        use crate::framework::private::request::{Side, TimeInForce};

        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();
        let price = "95".parse::<Decimal>().unwrap();
        let quantity = "1".parse::<Decimal>().unwrap();
        let order =
            NewOrder::limit("UNREAD", Side::Buy, quantity, price, TimeInForce::Gtc)
                .with_client_order_id("unread-1");
        match session.place_order(&order, None, None).await.unwrap_err() {
            OrderFailure::AcceptedUnread { client_id, error } => {
                assert_eq!(client_id, "unread-1");
                assert_eq!(error.order_id, Some(909));
                assert_eq!(error.client_order_id.as_deref(), Some("unread-1"));
            }
            other => panic!("expected an unread acceptance, got {other:?}"),
        }
        session.drain().await;
    }

    #[tokio::test]
    async fn a_budget_wait_beyond_the_timeout_is_a_limited_refusal() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(100);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.declare_rate_limits(&[RateLimit {
            rate_limit_type: "REQUEST_WEIGHT".into(),
            interval: "DAY".into(),
            interval_num: 1,
            limit: 1,
            count: 0,
        }]);
        session
            .call("time", Map::new(), Security::Public)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let failure = session
            .call("time", Map::new(), Security::Public)
            .await
            .unwrap_err();
        match failure {
            ApiFailure::Limited { method, wait_ms } => {
                assert_eq!(method, "time");
                assert!(wait_ms > 100);
            }
            other => panic!("expected a limited refusal, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
        session.drain().await;
    }

    #[tokio::test]
    async fn the_state_watch_follows_logon_subscription_and_logout() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        let mut states = session.state_changes();
        assert_eq!(*states.borrow_and_update(), SessionState::Connected);
        assert!(!session.is_logged_on());

        session.logon().await.unwrap();
        assert_eq!(next_state(&mut states).await, SessionState::LoggedOn);
        assert!(session.is_logged_on());
        session.subscribe_events(None).await.unwrap();
        assert_eq!(next_state(&mut states).await, SessionState::Subscribed);
        session.unsubscribe_events(None).await.unwrap();
        assert_eq!(next_state(&mut states).await, SessionState::LoggedOn);
        session.logout().await.unwrap();
        assert_eq!(next_state(&mut states).await, SessionState::Connected);
        assert!(!session.is_logged_on());

        let mut account = AccountState::default();
        let snapshot = session.account_status(true).await.unwrap();
        account.apply_snapshot(&snapshot, true);
        assert!(account.apply_session_state(*states.borrow()));
        assert_eq!(account.kind, AccountStateKind::Stale);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_skewed_clock_is_resampled_once_and_the_logon_retried() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, material_with_key("skewed"));
        assert_eq!(session.clock_offset_ms(), 0);

        session.logon().await.unwrap();
        assert_eq!(session.state(), SessionState::LoggedOn);
        assert_eq!(counters.logon_attempts.load(Ordering::Relaxed), 2);
        assert!(
            session.clock_offset_ms() > 4_000,
            "offset {}",
            session.clock_offset_ms()
        );
        assert_eq!(session.logon_rejection(), None);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_persistent_skew_is_typed_after_one_resample() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) =
            ApiSession::connect(config, material_with_key("skewed-forever"));

        let failure = session.logon().await.unwrap_err();
        let ApiFailure::LogonRejected { reason, error } = failure else {
            panic!("expected a typed logon rejection, got {failure:?}");
        };
        assert_eq!(reason, LogonReason::Timestamp);
        assert_eq!(error.code, Some(-1021));
        assert_eq!(counters.logon_attempts.load(Ordering::Relaxed), 2);
        assert_eq!(session.state(), SessionState::Connected);
        assert_eq!(session.logon_rejection(), None);

        let again = session.logon().await.unwrap_err();
        assert!(matches!(
            again,
            ApiFailure::LogonRejected {
                reason: LogonReason::Timestamp,
                ..
            }
        ));
        assert_eq!(counters.logon_attempts.load(Ordering::Relaxed), 4);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_bad_signature_and_a_bad_key_format_are_typed_and_final() {
        for (key, reason, code) in [
            ("bad-sig", LogonReason::Signature, -1022),
            ("bad-fmt", LogonReason::KeyFormat, -2014),
            ("rejected", LogonReason::KeyRejected, -2015),
        ] {
            let (endpoint, counters) = mock_ws_api_counted().await;
            let mut config = SessionConfig::new(endpoint);
            config.request_timeout = Duration::from_millis(800);
            let (session, _events) = ApiSession::connect(config, material_with_key(key));

            let failure = session.logon().await.unwrap_err();
            let ApiFailure::LogonRejected { reason: got, error } = failure else {
                panic!("{key}: expected a typed logon rejection, got {failure:?}");
            };
            assert_eq!(got, reason, "{key}");
            assert_eq!(error.code, Some(code), "{key}");
            assert!(reason.is_fatal());
            assert_eq!(session.logon_rejection(), Some(reason), "{key}");

            let repeated = session.logon().await.unwrap_err();
            assert!(
                matches!(repeated, ApiFailure::LogonRejected { reason: r, .. } if r == reason),
                "{key}: {repeated:?}"
            );
            assert_eq!(
                counters.logon_attempts.load(Ordering::Relaxed),
                1,
                "{key}: the venue saw one attempt"
            );
            assert_eq!(session.state(), SessionState::Connected);
            session.drain().await;
        }
    }

    #[tokio::test]
    async fn a_key_revoked_while_connected_is_not_retried_after_a_reconnect() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, _events) =
            ApiSession::connect(config, material_with_key("revoked"));
        session.logon().await.unwrap();
        assert_eq!(counters.logons.load(Ordering::Relaxed), 1);

        let _ = session
            .call("disconnect.me", Map::new(), Security::Public)
            .await;
        let rejected = wait_until(Duration::from_secs(8), || {
            session.generation() >= 2 && session.logon_rejection().is_some()
        })
        .await;
        assert!(
            rejected,
            "state {:?} generation {} rejection {:?}",
            session.state(),
            session.generation(),
            session.logon_rejection()
        );
        assert_eq!(session.logon_rejection(), Some(LogonReason::KeyRejected));
        assert_eq!(counters.logon_attempts.load(Ordering::Relaxed), 2);
        assert_eq!(session.state(), SessionState::Connected);

        let _ = session
            .call("disconnect.me", Map::new(), Security::Public)
            .await;
        let reconnected =
            wait_until(Duration::from_secs(8), || session.generation() >= 3).await;
        assert!(reconnected, "generation {}", session.generation());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            counters.logon_attempts.load(Ordering::Relaxed),
            2,
            "no logon with rejected material after the second reconnect"
        );
        assert_eq!(session.state(), SessionState::Connected);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_restart_recovers_own_orders_from_the_venue() {
        use crate::framework::private::request::{Side, TimeInForce};
        use crate::framework::private::status::{OwnOrder, OwnOrderState};
        use crate::framework::private::store::OwnOrderStore;

        let one = "1".parse::<Decimal>().unwrap();
        let intent = |id: &str| {
            NewOrder::limit(
                "RECOVER",
                Side::Buy,
                one,
                "100".parse::<Decimal>().unwrap(),
                TimeInForce::Gtc,
            )
            .with_client_order_id(id)
        };
        let mut kept = OwnOrder::intended(intent("kept-1"), "kept-1");
        kept.mark_sent();
        let mut gone = OwnOrder::intended(intent("gone-2"), "gone-2");
        gone.mark_sent();
        let ghost = OwnOrder::intended(intent("ghost-3"), "ghost-3");
        let mut done = OwnOrder::intended(intent("done-4"), "done-4");
        done.state = OwnOrderState::Done;

        let dir = tempfile::tempdir().unwrap();
        let store = OwnOrderStore::new(dir.path().join("own_orders.json"));
        store.save(&[kept, gone, ghost, done]).unwrap();
        let mut orders = store.load().unwrap();
        assert_eq!(orders.len(), 4);

        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let recovery = session.recover_orders(&mut orders).await.unwrap();
        assert_eq!(recovery.resolved, 2);
        assert_eq!(recovery.returned, vec!["ghost-3".to_string()]);
        assert_eq!(recovery.orphans.len(), 1);
        assert_eq!(recovery.orphans[0].client_order_id, "orphan-9");

        assert_eq!(orders[0].state, OwnOrderState::Resting);
        assert_eq!(orders[0].order_id, Some(11));
        assert_eq!(orders[1].state, OwnOrderState::Done);
        assert_eq!(orders[1].order_id, Some(22));
        assert_eq!(orders[1].filled_qty, one);
        assert_eq!(orders[2].state, OwnOrderState::Intended);
        assert_eq!(orders[2].order_id, None);
        assert_eq!(orders[3].state, OwnOrderState::Done);

        store.save(&orders).unwrap();
        assert_eq!(store.load().unwrap(), orders);
        session.drain().await;
    }

    #[tokio::test]
    async fn account_consistency_measures_a_fresh_snapshot_against_the_derived_state() {
        use crate::framework::private::status::{
            AccountEvent, AccountPosition, AssetBalance,
        };

        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let mut account = AccountState::default();
        let snapshot = session.account_status(true).await.unwrap();
        account.apply_snapshot(&snapshot, true);
        let clean = session
            .account_consistency(&mut account, |_| Decimal::ZERO)
            .await
            .unwrap();
        assert!(clean.is_consistent(), "{clean:?}");
        assert_eq!(clean.compared, 2);

        account.apply_event(&AccountEvent::Position(AccountPosition {
            event_time: now_ms() + 1,
            update_time: now_ms(),
            balances: vec![AssetBalance {
                asset: "USDT".into(),
                free: "999".parse().unwrap(),
                locked: Decimal::ZERO,
            }],
        }));
        tokio::time::sleep(Duration::from_millis(5)).await;
        let drifted = session
            .account_consistency(&mut account, |_| Decimal::ZERO)
            .await
            .unwrap();
        assert!(drifted.comparable && drifted.incident, "{drifted:?}");
        assert_eq!(drifted.drifts[0].asset, "USDT");
        assert_eq!(drifted.drifts[0].difference, Decimal::ONE);
        assert_eq!(account.kind, AccountStateKind::Stale);
        assert_eq!(account.incidents, 1);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_418_arms_the_gate_and_the_reconnect_waits_for_retry_after() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.venue = format!("ban-test-{}", now_ms());
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config.clone(), ed25519_material());
        session.logon().await.unwrap();

        let banned_at = tokio::time::Instant::now();
        let banned = session
            .call("order.place", order_params("BANNED"), Security::Signed)
            .await
            .unwrap_err();
        let ApiFailure::Rejected(error) = banned else {
            panic!("expected a 418 rejection, got {banned:?}");
        };
        assert_eq!(error.status, 418);
        assert!(
            penalty_gate(&config.venue)
                .remaining()
                .is_some_and(|d| d >= Duration::from_secs(1))
        );

        let reconnected = wait_until(Duration::from_secs(8), || {
            session.generation() >= 2 && session.state() == SessionState::LoggedOn
        })
        .await;
        assert!(
            reconnected,
            "state {:?} generation {}",
            session.state(),
            session.generation()
        );
        assert!(
            banned_at.elapsed() >= Duration::from_millis(2_000),
            "the reconnect must wait for the ban to lift: {:?}",
            banned_at.elapsed()
        );
        assert_eq!(counters.connections.load(Ordering::Relaxed), 2);
        assert_eq!(session.status().await.unwrap()["apiKey"], "test-key");
        session.drain().await;
    }

    #[tokio::test]
    async fn close_all_confirms_through_open_orders_and_repeats_once() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let clean = session.close_all("CLEAN").await;
        assert_eq!(clean.attempts, 1);
        assert_eq!(clean.canceled.len(), 2);
        assert!(clean.cancel.is_ok() && clean.is_clean());

        let residual = session.close_all("RESIDUAL").await;
        assert_eq!(residual.attempts, 2);
        assert_eq!(residual.canceled.len(), 4);
        assert!(residual.is_clean());

        let empty = session.close_all("EMPTY").await;
        assert_eq!(empty.attempts, 1);
        assert!(empty.canceled.is_empty());
        assert!(empty.cancel.is_ok() && empty.is_clean());

        let unread = session.close_all("NOREAD").await;
        assert_eq!(unread.attempts, CLOSE_ALL_ATTEMPTS);
        assert_eq!(unread.canceled.len(), 4);
        assert!(unread.cancel.is_ok());
        assert!(matches!(
            unread.remaining,
            Err(OrderFailure::Api(ApiFailure::Rejected(_)))
        ));
        assert!(!unread.is_clean());
        session.drain().await;
    }

    #[tokio::test]
    async fn a_session_syncs_logs_on_subscribes_and_drains() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());

        let offset = session.sync_clock().await.unwrap();
        assert!((4_000..=6_000).contains(&offset), "offset {offset}");
        assert_eq!(session.generation(), 1);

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
    async fn typed_requests_round_trip_through_the_venue_api() {
        use crate::framework::private::request::{
            CancelRestriction, HalfOutcome, OrderStatus, ReplaceMode, ResponseType, Side,
            TimeInForce,
        };
        use std::str::FromStr;

        let d = |text: &str| Decimal::from_str(text).unwrap();
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let filters = SymbolFilters::from_exchange_info(&json!({
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "0", "tickSize": "0.01"},
                {"filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "9000", "stepSize": "0.001"},
                {"filterType": "NOTIONAL", "minNotional": "5", "applyMinToMarket": true}
            ]
        }));

        let order = NewOrder::limit(
            "BTCUSDT",
            Side::Buy,
            d("1.000"),
            d("100.00"),
            TimeInForce::Gtc,
        )
        .with_client_order_id("c-7");
        let placed = session
            .place_order(&order, Some(&filters), None)
            .await
            .unwrap();
        assert_eq!(placed.client_order_id(), "c-7");
        let reported = placed.report().unwrap();
        assert_eq!(reported.status, OrderStatus::New);
        assert_eq!(reported.orig_qty, d("1"));

        let maker = NewOrder::limit_maker("BTCUSDT", Side::Buy, d("1.000"), d("100.00"))
            .with_client_order_id("c-8");
        let acked = session
            .place_order(&maker, Some(&filters), None)
            .await
            .unwrap();
        assert!(matches!(
            acked,
            OrderAnswer::Ack(ref ack) if ack.client_order_id == "c-8" && ack.order_id == 1
        ));
        let mut maker_full = maker.clone();
        maker_full.response_type = Some(ResponseType::Full);
        let full = session
            .place_order(&maker_full, Some(&filters), None)
            .await
            .unwrap();
        assert_eq!(full.report().unwrap().status, OrderStatus::New);
        let mut limit_ack = order.clone();
        limit_ack.response_type = Some(ResponseType::Ack);
        let answer = session
            .place_order(&limit_ack, Some(&filters), None)
            .await
            .unwrap();
        assert!(answer.report().is_none());
        assert_eq!(answer.client_order_id(), "c-7");

        let bad_tick =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100.005"), TimeInForce::Gtc)
                .with_client_order_id("c-9");
        let refused = session
            .place_order(&bad_tick, Some(&filters), None)
            .await
            .unwrap_err();
        assert!(matches!(
            refused,
            OrderFailure::Request(RequestError::Filter(_))
        ));

        let nameless =
            NewOrder::limit("BTCUSDT", Side::Buy, d("1"), d("100.00"), TimeInForce::Gtc);
        let refused = session
            .place_order(&nameless, Some(&filters), None)
            .await
            .unwrap_err();
        assert_eq!(
            refused,
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );
        assert_eq!(session.test_order(&nameless).await.unwrap(), json!({}));

        let status = session
            .order_status("BTCUSDT", &OrderRef::ClientId("c-7".into()))
            .await
            .unwrap();
        assert_eq!(status.status, OrderStatus::PartiallyFilled);
        assert_eq!(status.executed_qty, d("0.5"));

        let open = session.open_orders(Some("BTCUSDT")).await.unwrap();
        assert_eq!(open.len(), 1);

        let mut cancel = CancelOrder::new("BTCUSDT", OrderRef::Id(1));
        cancel.restriction = Some(CancelRestriction::OnlyNew);
        let canceled = session.cancel_order(&cancel).await.unwrap();
        assert_eq!(canceled.status, OrderStatus::Canceled);
        assert_eq!(canceled.order_id, 1);

        let replace = CancelReplace {
            cancel: OrderRef::Id(1),
            mode: ReplaceMode::StopOnFailure,
            new_order: NewOrder::limit(
                "BTCUSDT",
                Side::Buy,
                d("1"),
                d("101.00"),
                TimeInForce::Gtc,
            )
            .with_client_order_id("c-10"),
            cancel_new_client_order_id: None,
            rate_limit_mode: None,
        };
        let outcome = session
            .cancel_replace(&replace, Some(&filters), None)
            .await
            .unwrap();
        assert!(outcome.both_succeeded());
        assert!(matches!(
            outcome.new_order,
            HalfOutcome::Success(OrderAnswer::Report(ref r)) if r.client_order_id == "c-10"
        ));

        let maker_replace = CancelReplace {
            new_order: NewOrder::limit_maker("BTCUSDT", Side::Buy, d("1"), d("101.00"))
                .with_client_order_id("c-11"),
            ..replace.clone()
        };
        let outcome = session
            .cancel_replace(&maker_replace, Some(&filters), None)
            .await
            .unwrap();
        assert!(outcome.both_succeeded());
        assert!(matches!(
            outcome.new_order,
            HalfOutcome::Success(OrderAnswer::Ack(ref ack)) if ack.client_order_id == "c-11" && ack.order_id == 2
        ));

        let nameless_replace = CancelReplace {
            new_order: nameless.clone(),
            ..replace.clone()
        };
        let refused = session
            .cancel_replace(&nameless_replace, Some(&filters), None)
            .await
            .unwrap_err();
        assert_eq!(
            refused,
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );

        let partial = CancelReplace {
            cancel: OrderRef::Id(409),
            ..replace.clone()
        };
        let outcome = session
            .cancel_replace(&partial, Some(&filters), None)
            .await
            .unwrap();
        assert!(
            matches!(outcome.cancel, HalfOutcome::Failure(ref e) if e.code == Some(-2011))
        );
        assert_eq!(outcome.new_order, HalfOutcome::NotAttempted);

        let amended = session
            .amend_keep_priority(&AmendKeepPriority {
                symbol: "BTCUSDT".into(),
                by: OrderRef::Id(1),
                new_qty: d("0.500"),
                new_client_order_id: None,
            })
            .await
            .unwrap();
        assert_eq!(amended.orig_qty, d("0.5"));
        assert_eq!(amended.cummulative_quote_qty, Decimal::ZERO);
        assert_eq!(amended.price, d("100"));

        let swept = session.cancel_all("BTCUSDT").await.unwrap();
        assert_eq!(swept.len(), 2);
        assert_eq!(swept[1].executed_qty, d("0.5"));

        let account = session.account_status(true).await.unwrap();
        assert_eq!(account.balance("BTC").unwrap().locked, d("0.25"));
        assert_eq!(account.maker_commission, Some(d("0.001")));

        let trades = session
            .my_trades("BTCUSDT", Some(1), None, Some(10))
            .await
            .unwrap();
        assert_eq!(trades[0].id, 9);
        assert!(trades[0].is_maker);

        session.drain().await;
    }

    #[tokio::test]
    async fn a_dropped_socket_reconnects_and_restores_logon_and_subscription() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(400);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());

        session.logon().await.unwrap();
        session.subscribe_events(None).await.unwrap();
        assert_eq!(session.generation(), 1);
        assert_eq!(session.state(), SessionState::Subscribed);
        let first = events.recv().await.unwrap();
        assert_eq!(first.event["e"], "outboundAccountPosition");

        let dropped = session
            .call("disconnect.me", Map::new(), Security::Public)
            .await
            .unwrap_err();
        assert!(
            matches!(
                dropped,
                ApiFailure::Unknown { .. } | ApiFailure::Disconnected
            ),
            "unexpected failure {dropped:?}"
        );

        let restored = wait_until(Duration::from_secs(8), || {
            session.generation() >= 2 && session.state() == SessionState::Subscribed
        })
        .await;
        assert!(
            restored,
            "state {:?} generation {}",
            session.state(),
            session.generation()
        );
        assert!(session.reconnects() >= 1);
        assert_eq!(counters.connections.load(Ordering::Relaxed), 2);
        assert_eq!(counters.logons.load(Ordering::Relaxed), 2);
        assert_eq!(counters.subscriptions.load(Ordering::Relaxed), 2);

        let second = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.event["e"], "outboundAccountPosition");
        assert_eq!(session.status().await.unwrap()["apiKey"], "test-key");

        session.logout().await.unwrap();
        session.drain().await;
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
    async fn the_budget_follows_venue_counts_and_a_429_arms_the_gate() {
        use crate::framework::private::budget::LimitKind;

        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.venue = format!("budget-test-{}", now_ms());
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config.clone(), ed25519_material());
        session.logon().await.unwrap();

        let declared = session.declare_limits(Some("BTCUSDT")).await.unwrap();
        assert_eq!(declared.len(), 4);
        assert!(
            declared
                .iter()
                .all(|w| w.used == 0 || w.key.kind == LimitKind::RequestWeight)
        );

        session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        let usage = session.budget();
        let orders = usage
            .iter()
            .find(|w| w.key.kind == LimitKind::Orders && w.limit == 50)
            .unwrap();
        assert_eq!(orders.used, 1, "the venue's own count is the truth");
        let weight = usage
            .iter()
            .find(|w| w.key.kind == LimitKind::RequestWeight)
            .unwrap();
        assert_eq!(weight.used, 5);

        let busy = session
            .call("order.place", order_params("BUSY"), Security::Signed)
            .await
            .unwrap_err();
        let ApiFailure::Rejected(error) = busy else {
            panic!("expected a 429 rejection, got {busy:?}");
        };
        assert_eq!(error.code, Some(-1003));
        assert!(penalty_gate(&config.venue).remaining().is_some());

        let started = tokio::time::Instant::now();
        session.status().await.unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "the next request must wait for the venue's retryAfter"
        );
        session.drain().await;
    }

    #[tokio::test]
    async fn a_lost_socket_fails_pending_requests_and_keeps_retrying() {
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
        let retried =
            wait_until(Duration::from_secs(5), || session.reconnects() >= 1).await;
        assert!(retried, "the supervisor must schedule a reconnect");
        let exit = session.drain().await;
        assert!(
            !matches!(exit, WssExitReason::ConnectionFailed(ref why) if why == "drain timed out"),
            "drain must stop a waiting supervisor: {exit:?}"
        );
    }

    #[tokio::test]
    async fn a_terminated_stream_is_resubscribed() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();
        session.subscribe_events(None).await.unwrap();
        let first = events.recv().await.unwrap();
        assert_eq!(first.event["e"], "outboundAccountPosition");

        session
            .call("terminate.me", Map::new(), Security::Public)
            .await
            .unwrap();
        let terminated = events.recv().await.unwrap();
        assert_eq!(terminated.event["e"], "eventStreamTerminated");
        let restored = wait_until(Duration::from_secs(2), || {
            session.state() == SessionState::Subscribed
                && counters.subscriptions.load(Ordering::Relaxed) == 2
        })
        .await;
        assert!(restored, "state {:?}", session.state());
        let resumed = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.event["e"], "outboundAccountPosition");
        assert_eq!(session.generation(), 1);

        session.unsubscribe_events(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(session.state(), SessionState::LoggedOn);
        assert_eq!(counters.subscriptions.load(Ordering::Relaxed), 2);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_not_active_answer_resubscribes() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();
        session.subscribe_events(None).await.unwrap();
        events.recv().await.unwrap();

        let lost = session
            .call("order.place", order_params("NOSUB"), Security::Signed)
            .await
            .unwrap_err();
        assert!(matches!(lost, ApiFailure::Rejected(ref e) if e.code == Some(-2036)));
        let restored = wait_until(Duration::from_secs(2), || {
            session.state() == SessionState::Subscribed
                && counters.subscriptions.load(Ordering::Relaxed) == 2
        })
        .await;
        assert!(restored, "state {:?}", session.state());
        session.drain().await;
    }

    #[tokio::test]
    async fn a_shutdown_notice_drains_then_rotates_and_holds_requests() {
        use crate::framework::transport::rotation_headroom;

        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let mut params = Map::new();
        let lead = rotation_headroom().as_millis() as u64 + 1_500;
        params.insert("leadMs".into(), json!(lead));
        session
            .call("shutdown.me", params, Security::Public)
            .await
            .unwrap();
        let draining = wait_until(Duration::from_secs(3), || {
            session.state() == SessionState::Draining || session.generation() >= 2
        })
        .await;
        assert!(draining, "state {:?}", session.state());

        session.status().await.unwrap();
        let restored = wait_until(Duration::from_secs(3), || {
            session.generation() == 2 && session.state() == SessionState::LoggedOn
        })
        .await;
        assert!(
            restored,
            "state {:?} generation {}",
            session.state(),
            session.generation()
        );
        assert_eq!(session.reconnects(), 1);
        assert_eq!(counters.connections.load(Ordering::Relaxed), 2);
        assert_eq!(counters.logons.load(Ordering::Relaxed), 2);
        assert_eq!(session.status().await.unwrap()["apiKey"], "test-key");
        session.drain().await;
    }

    #[tokio::test]
    async fn a_partial_cancel_replace_reports_both_halves() {
        use crate::framework::private::request::{
            HalfOutcome, ReplaceMode, Side, TimeInForce,
        };

        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let outcome = session
            .cancel_replace(
                &CancelReplace {
                    cancel: OrderRef::Id(2021),
                    mode: ReplaceMode::StopOnFailure,
                    new_order: NewOrder::limit(
                        "BTCUSDT",
                        Side::Buy,
                        "1.000".parse::<Decimal>().unwrap(),
                        "100.00".parse::<Decimal>().unwrap(),
                        TimeInForce::Gtc,
                    )
                    .with_client_order_id("c-2021"),
                    cancel_new_client_order_id: None,
                    rate_limit_mode: None,
                },
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome.cancel, HalfOutcome::Success(ref r) if r.order_id == 2021)
        );
        assert!(
            matches!(outcome.new_order, HalfOutcome::Failure(ref e) if e.status == 409 && e.code == Some(-1013))
        );
        assert!(!outcome.both_succeeded());
        session.drain().await;
    }

    #[tokio::test]
    async fn symbol_rules_prices_and_account_queries_round_trip() {
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());

        let rules = session.symbol_info("BTCUSDT").await.unwrap();
        assert_eq!(rules.base_asset, "BTC");
        assert_eq!(rules.quote_asset, "USDT");
        assert!(rules.is_trading() && rules.amend_allowed && rules.oco_allowed);
        assert_eq!(rules.filters.max_num_orders, Some(200));
        let tick = rules.filters.price.as_ref().unwrap();
        assert!(tick.check("100.45".parse().unwrap()).is_ok());
        assert!(tick.check("100.456".parse().unwrap()).is_err());
        assert!(!session.budget().is_empty());
        let both = session.symbols_info(&["BTCUSDT", "ETHUSDT"]).await.unwrap();
        assert_eq!(both.len(), 2);
        assert_eq!(both[1].symbol, "ETHUSDT");

        let price = session.price("BTCUSDT").await.unwrap();
        assert_eq!(price.price, "100.5".parse::<Decimal>().unwrap());
        assert_eq!(session.prices(&[]).await.unwrap().len(), 2);
        let book = session.book_ticker("BTCUSDT").await.unwrap();
        assert_eq!(book.mid(), "100.5".parse::<Decimal>().unwrap());
        assert_eq!(book.spread(), "0.2".parse::<Decimal>().unwrap());
        assert_eq!(
            session.book_tickers(&["BTCUSDT", "ETHUSDT"]).await.unwrap()[1].symbol,
            "ETHUSDT"
        );

        session.logon().await.unwrap();
        let history = session
            .all_orders(
                "BTCUSDT",
                &HistoryQuery {
                    from_id: Some(40),
                    limit: Some(2),
                    ..HistoryQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].order_id, 40);
        assert_eq!(history[1].order_id, 41);
        assert_eq!(
            history[0].cummulative_quote_qty,
            "100".parse::<Decimal>().unwrap()
        );

        let rates = session.commission("BTCUSDT").await.unwrap();
        assert_eq!(rates.standard.taker, "0.002".parse::<Decimal>().unwrap());
        assert!(rates.special.is_none() && rates.tax.is_some());
        assert_eq!(
            rates.discount.unwrap().discount_asset.as_deref(),
            Some("BNB")
        );

        let counts = session.unfilled_order_count().await.unwrap();
        assert_eq!(counts.len(), 2);
        assert_eq!(counts[0].count, 12);
        let daily = session.budget().into_iter().find(|window| {
            window.key.kind == crate::framework::private::budget::LimitKind::Orders
                && window.key.interval == crate::framework::private::budget::Interval::Day
        });
        assert_eq!(daily.unwrap().used, 4043);
        session.drain().await;
    }

    #[tokio::test]
    async fn order_lists_round_trip_through_the_venue_api() {
        use crate::framework::private::lists::{ListOrderStatus, ListStatusType};
        use crate::framework::private::request::{
            OrderKind, ResponseType, Side, TimeInForce,
        };
        use crate::framework::private::status::{OwnOrder, OwnOrderState};

        let dec = |text: &str| text.parse::<Decimal>().unwrap();
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let mut stop = NewOrder::new(
            "BTCUSDT",
            Side::Sell,
            OrderKind::StopLossLimit {
                price: dec("90"),
                stop_price: Some(dec("91")),
                time_in_force: TimeInForce::Gtc,
            },
        );
        stop.quantity = Some(dec("1"));
        let stop = stop.with_client_order_id("below-1");
        let take = NewOrder::limit_maker("BTCUSDT", Side::Sell, dec("1"), dec("110"))
            .with_client_order_id("above-1");

        let nameless = NewOrderList::oco(take.clone(), stop.clone());
        assert_eq!(
            session
                .place_order_list(&nameless, None, None)
                .await
                .unwrap_err(),
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );

        let oco = nameless.with_list_client_order_id("list-1");
        let mut own: Vec<OwnOrder> = oco
            .orders()
            .into_iter()
            .map(|order| {
                let id = order.require_client_order_id().unwrap();
                let mut tracked = OwnOrder::intended(order.clone(), id);
                tracked.mark_sent();
                tracked
            })
            .collect();
        let placed = session.place_order_list(&oco, None, None).await.unwrap();
        assert_eq!(placed.order_list_id, 77);
        assert_eq!(placed.contingency_type, "OCO");
        assert_eq!(placed.list_client_order_id, "list-1");
        assert_eq!(placed.list_status_type, ListStatusType::ExecStarted);
        assert_eq!(placed.orders[0].client_order_id, "above-1");
        assert_eq!(placed.orders[1].client_order_id, "below-1");
        for answer in &placed.order_reports {
            let tracked = own
                .iter_mut()
                .find(|order| order.client_order_id == answer.client_order_id())
                .unwrap();
            tracked.apply_answer(answer);
        }
        assert_eq!(own[0].client_order_id, "above-1");
        assert_eq!(own[0].state, OwnOrderState::Resting);
        assert_eq!(own[1].order_id, Some(101));

        let filters = session.symbol_info("BTCUSDT").await.unwrap().filters;
        let mut off_tick = take.clone();
        off_tick.kind = OrderKind::LimitMaker {
            price: dec("110.005"),
        };
        let refused = session
            .place_order_list(
                &NewOrderList::oco(off_tick, stop.clone()).with_list_client_order_id("l"),
                Some(&filters),
                Some(dec("100")),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            refused,
            OrderFailure::Request(RequestError::Filter(_))
        ));

        let working =
            NewOrder::limit("BTCUSDT", Side::Buy, dec("1"), dec("95"), TimeInForce::Gtc)
                .with_client_order_id("work-1");
        let mut oto = NewOrderList::oto(working.clone(), stop.clone())
            .with_list_client_order_id("list-2");
        oto.response_type = Some(ResponseType::Ack);
        let acked = session
            .place_order_list(&oto, Some(&filters), Some(dec("100")))
            .await
            .unwrap();
        assert_eq!(acked.contingency_type, "OTO");
        assert!(
            acked
                .order_reports
                .iter()
                .all(|answer| answer.report().is_none())
        );
        assert_eq!(acked.order_reports[1].client_order_id(), "below-1");

        let otoco = NewOrderList::otoco(working, take.clone(), stop.clone())
            .with_list_client_order_id("list-3");
        let three = session.place_order_list(&otoco, None, None).await.unwrap();
        assert_eq!(three.orders.len(), 3);
        assert_eq!(
            three.order_reports[2].report().unwrap().status,
            crate::framework::private::request::OrderStatus::PendingNew
        );

        let canceled = session
            .cancel_order_list("BTCUSDT", &OrderListRef::Id(77), Some("cancel-1"))
            .await
            .unwrap();
        assert!(canceled.is_done());
        assert_eq!(canceled.list_order_status, ListOrderStatus::AllDone);

        let status = session
            .order_list_status(&OrderListRef::ClientId("list-1".into()))
            .await
            .unwrap();
        assert_eq!(status.list_client_order_id, "list-1");
        assert!(status.order_reports.is_empty());

        assert_eq!(session.open_order_lists().await.unwrap().len(), 1);
        let history = session
            .all_order_lists(&HistoryQuery {
                from_id: Some(60),
                ..HistoryQuery::default()
            })
            .await
            .unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].order_list_id, 60);
        assert!(history[1].is_done());
        session.drain().await;
    }

    #[tokio::test]
    async fn sor_orders_round_trip_through_the_venue_api() {
        use crate::framework::private::request::{Side, TimeInForce};

        let dec = |text: &str| text.parse::<Decimal>().unwrap();
        let endpoint = mock_ws_api().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, _events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();

        let order =
            NewOrder::limit("BTCUSDT", Side::Buy, dec("1"), dec("100"), TimeInForce::Gtc);
        assert_eq!(
            session
                .place_sor_order(&order, None, None)
                .await
                .unwrap_err(),
            OrderFailure::Request(RequestError::MissingClientOrderId)
        );
        assert_eq!(session.test_sor_order(&order).await.unwrap(), json!({}));
        let named = order.with_client_order_id("sor-1");
        let routed = session.place_sor_order(&named, None, None).await.unwrap();
        assert!(routed.used_sor);
        assert_eq!(routed.order.client_order_id(), "sor-1");
        assert_eq!(routed.fills[0].alloc_id, Some(4));
        assert_eq!(routed.fills[0].trade_id, None);

        let maker = NewOrder::limit_maker("BTCUSDT", Side::Buy, dec("1"), dec("100"))
            .with_client_order_id("sor-2");
        assert_eq!(
            session
                .place_sor_order(&maker, None, None)
                .await
                .unwrap_err(),
            OrderFailure::Request(RequestError::SorKind)
        );
        session.drain().await;
    }

    #[tokio::test]
    async fn an_hmac_key_subscribes_by_signature_and_keeps_signing() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let material = KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Hmac(HmacSigner::new(b"secret".to_vec())),
        };
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, mut events) = ApiSession::connect(config, material);

        let id = session
            .subscribe_events_signed(Some(json!({ "e": ["executionReport"] })))
            .await
            .unwrap();
        assert_eq!(id, 3);
        assert_eq!(session.state(), SessionState::Subscribed);
        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.subscription_id, Some(3));

        let signed = session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        assert_eq!(signed["status"], "NEW");

        session.unsubscribe_events(None).await.unwrap();
        assert_eq!(session.state(), SessionState::Connected);
        assert_eq!(counters.subscriptions.load(Ordering::Relaxed), 1);
        session.drain().await;
    }

    #[tokio::test]
    async fn a_signature_subscription_outlives_logout_and_is_restored() {
        let (endpoint, counters) = mock_ws_api_counted().await;
        let mut config = SessionConfig::new(endpoint);
        config.request_timeout = Duration::from_millis(800);
        let (session, mut events) = ApiSession::connect(config, ed25519_material());
        session.logon().await.unwrap();
        assert_eq!(session.state(), SessionState::LoggedOn);

        session.subscribe_events_signed(None).await.unwrap();
        assert_eq!(session.state(), SessionState::Subscribed);
        let _ = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap();

        session.logout().await.unwrap();
        assert_eq!(session.state(), SessionState::Subscribed);
        assert!(!session.is_logged_on());
        let signed = session
            .call("order.place", order_params("BTCUSDT"), Security::Signed)
            .await
            .unwrap();
        assert_eq!(signed["status"], "NEW");

        session
            .call("terminate.me", Map::new(), Security::Public)
            .await
            .unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                counters.subscriptions.load(Ordering::Relaxed) == 2
                    && session.state() == SessionState::Subscribed
            })
            .await
        );

        let _ = session
            .call("disconnect.me", Map::new(), Security::Public)
            .await;
        assert!(
            wait_until(Duration::from_secs(5), || {
                counters.subscriptions.load(Ordering::Relaxed) == 3
                    && session.state() == SessionState::Subscribed
            })
            .await
        );
        assert_eq!(counters.logons.load(Ordering::Relaxed), 1);
        session.drain().await;
    }
}
