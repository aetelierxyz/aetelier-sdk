use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::protocol::Message;

use crate::clients::wss::WssDecoder;
use crate::errors::ExchangeError;
use crate::framework::protocol::{
    ControlAction, DeclaredSet, Heartbeat, ProtocolHooks, shutdown_notice,
};
use crate::framework::venue_http::RetryClass;

pub const WS_API_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

pub struct ApiHooks {
    pub endpoint: String,
    notices: watch::Sender<Option<u64>>,
}

impl ApiHooks {
    pub fn new(endpoint: impl Into<String>) -> Self {
        let (notices, _) = watch::channel(None);
        Self {
            endpoint: endpoint.into(),
            notices,
        }
    }

    pub fn shutdown_notices(&self) -> watch::Receiver<Option<u64>> {
        self.notices.subscribe()
    }
}

impl ProtocolHooks for ApiHooks {
    fn endpoint(&self) -> String {
        self.endpoint.clone()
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

    fn on_inbound_control(&self, text: &str) -> ControlAction {
        let action = shutdown_notice(text);
        if let ControlAction::ShutdownAt { epoch_ms } = action {
            self.notices.send_replace(Some(epoch_ms));
        }
        action
    }

    fn connection_lifetime(&self) -> Option<Duration> {
        Some(WS_API_LIFETIME)
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RateLimit {
    #[serde(rename = "rateLimitType")]
    pub rate_limit_type: String,
    pub interval: String,
    #[serde(rename = "intervalNum")]
    pub interval_num: u32,
    pub limit: u64,
    #[serde(default)]
    pub count: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApiError {
    pub status: u16,
    pub code: Option<i64>,
    pub msg: String,
    pub retry_after_ms: Option<u64>,
    pub data: Option<serde_json::Value>,
}

impl ApiError {
    pub fn class(&self) -> RetryClass {
        RetryClass::of_status(self.status)
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "status {}", self.status)?;
        if let Some(code) = self.code {
            write!(f, " code {code}")?;
        }
        write!(f, ": {}", self.msg)
    }
}

impl std::error::Error for ApiError {}

#[derive(Debug, Clone, PartialEq)]
pub struct ApiResponse {
    pub id: String,
    pub status: u16,
    pub result: Option<serde_json::Value>,
    pub error: Option<ApiError>,
    pub rate_limits: Vec<RateLimit>,
}

impl ApiResponse {
    pub fn into_result(self) -> Result<serde_json::Value, ApiError> {
        match self.error {
            Some(error) => Err(error),
            None if (200..300).contains(&self.status) => {
                Ok(self.result.unwrap_or(serde_json::Value::Null))
            }
            None => Err(ApiError {
                status: self.status,
                code: None,
                msg: format!("status {}", self.status),
                retry_after_ms: None,
                data: None,
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApiEvent {
    pub subscription_id: Option<u64>,
    pub event: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApiFrame {
    Response(ApiResponse),
    Event(ApiEvent),
}

pub struct ApiDecoder;

impl WssDecoder for ApiDecoder {
    type Event = ApiFrame;

    fn decode(text: &str) -> Result<Option<Self::Event>, Box<ExchangeError>> {
        let v: serde_json::Value = serde_json::from_str(text)
            .map_err(|e| Box::new(ExchangeError::JsonError(e)))?;
        let Some(obj) = v.as_object() else {
            return Ok(None);
        };
        if let Some(id) = obj.get("id") {
            let id = match id {
                serde_json::Value::String(s) => s.clone(),
                serde_json::Value::Null => String::new(),
                other => other.to_string(),
            };
            let status = obj
                .get("status")
                .and_then(|s| s.as_u64())
                .and_then(|s| u16::try_from(s).ok())
                .unwrap_or(0);
            let error = obj
                .get("error")
                .and_then(|e| e.as_object())
                .map(|e| ApiError {
                    status,
                    code: e.get("code").and_then(|c| c.as_i64()),
                    msg: e
                        .get("msg")
                        .and_then(|m| m.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    retry_after_ms: e
                        .get("data")
                        .and_then(|d| d.get("retryAfter"))
                        .and_then(|r| r.as_u64()),
                    data: e.get("data").cloned(),
                });
            let rate_limits = obj
                .get("rateLimits")
                .and_then(|r| serde_json::from_value::<Vec<RateLimit>>(r.clone()).ok())
                .unwrap_or_default();
            return Ok(Some(ApiFrame::Response(ApiResponse {
                id,
                status,
                result: obj.get("result").cloned(),
                error,
                rate_limits,
            })));
        }
        if let Some(event) = obj.get("event") {
            return Ok(Some(ApiFrame::Event(ApiEvent {
                subscription_id: obj.get("subscriptionId").and_then(|s| s.as_u64()),
                event: event.clone(),
            })));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_success_response_decodes_with_its_rate_limits() {
        let text = r#"{"id":"s-1","status":200,"result":{"serverTime":1},"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000,"count":2}]}"#;
        let frame = ApiDecoder::decode(text).unwrap().unwrap();
        let ApiFrame::Response(resp) = frame else {
            panic!("expected a response");
        };
        assert_eq!(resp.id, "s-1");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.rate_limits.len(), 1);
        assert_eq!(resp.rate_limits[0].limit, 6000);
        assert_eq!(resp.rate_limits[0].count, 2);
        assert_eq!(resp.into_result().unwrap()["serverTime"], 1);
    }

    #[test]
    fn an_error_response_carries_code_message_and_retry_after() {
        let text = r#"{"id":5,"status":429,"error":{"code":-1003,"msg":"Too many requests","data":{"serverTime":1,"retryAfter":1700000000000}}}"#;
        let ApiFrame::Response(resp) = ApiDecoder::decode(text).unwrap().unwrap() else {
            panic!("expected a response");
        };
        assert_eq!(resp.id, "5");
        let err = resp.into_result().unwrap_err();
        assert_eq!(err.status, 429);
        assert_eq!(err.code, Some(-1003));
        assert_eq!(err.retry_after_ms, Some(1_700_000_000_000));
        assert_eq!(err.class(), RetryClass::Penalized);
    }

    #[test]
    fn a_pushed_event_decodes_with_its_subscription() {
        let text = r#"{"subscriptionId":0,"event":{"e":"outboundAccountPosition","E":1,"u":1,"B":[]}}"#;
        let ApiFrame::Event(event) = ApiDecoder::decode(text).unwrap().unwrap() else {
            panic!("expected an event");
        };
        assert_eq!(event.subscription_id, Some(0));
        assert_eq!(event.event["e"], "outboundAccountPosition");
    }

    #[test]
    fn frames_without_id_or_event_are_ignored_and_bad_json_is_an_error() {
        assert!(ApiDecoder::decode(r#"{"foo":1}"#).unwrap().is_none());
        assert!(ApiDecoder::decode("[]").unwrap().is_none());
        assert!(ApiDecoder::decode("not json").is_err());
    }

    #[test]
    fn the_api_hooks_subscribe_to_nothing_and_rotate_daily() {
        let hooks = ApiHooks::new("wss://ws-api.binance.com:443/ws-api/v3");
        let mut notices = hooks.shutdown_notices();
        assert_eq!(*notices.borrow_and_update(), None);
        let notice = r#"{"event":{"e":"serverShutdown","E":1,"T":1700000000000}}"#;
        assert!(matches!(
            hooks.on_inbound_control(notice),
            ControlAction::ShutdownAt {
                epoch_ms: 1700000000000
            }
        ));
        assert_eq!(*notices.borrow_and_update(), Some(1700000000000));
        assert!(
            hooks
                .subscribe_frames(&[], &DeclaredSet::default())
                .is_empty()
        );
        assert_eq!(hooks.connection_lifetime(), Some(WS_API_LIFETIME));
        assert!(matches!(
            hooks.on_inbound_control(r#"{"event":{"e":"serverShutdown","E":1,"T":2}}"#),
            ControlAction::ShutdownAt { epoch_ms: 2 }
        ));
    }
}
