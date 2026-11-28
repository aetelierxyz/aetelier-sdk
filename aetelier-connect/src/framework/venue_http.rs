use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::errors::ExchangeError;

const MESSAGE_CAP: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    Unknown,
    Penalized,
    Invalid,
}

impl RetryClass {
    pub fn of_status(status: u16) -> Self {
        match status {
            418 | 429 => Self::Penalized,
            500..=599 => Self::Unknown,
            _ => Self::Invalid,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueHttpError {
    pub venue: String,
    pub status: u16,
    pub code: Option<i64>,
    pub message: String,
    pub retry_after: Option<Duration>,
    pub class: RetryClass,
}

impl VenueHttpError {
    pub fn from_parts(
        venue: &str,
        status: u16,
        retry_after: Option<&str>,
        body: &str,
    ) -> Self {
        let retry_after = retry_after
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let (code, message) = parse_body(status, body);
        Self {
            venue: venue.to_string(),
            status,
            code,
            message,
            retry_after,
            class: RetryClass::of_status(status),
        }
    }

    pub async fn from_response(venue: &str, resp: reqwest::Response) -> Self {
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = resp.text().await.unwrap_or_default();
        Self::from_parts(venue, status, retry_after.as_deref(), &body)
    }
}

fn parse_body(status: u16, body: &str) -> (Option<i64>, String) {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(body)
        && let Some(obj) = v.as_object()
    {
        let code = obj.get("code").and_then(|c| c.as_i64());
        let msg = obj
            .get("msg")
            .and_then(|m| m.as_str())
            .map(|m| m.chars().take(MESSAGE_CAP).collect::<String>());
        if code.is_some() || msg.is_some() {
            return (code, msg.unwrap_or_else(|| format!("status {status}")));
        }
    }
    (None, format!("status {status}"))
}

impl fmt::Display for VenueHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} http {}", self.venue, self.status)?;
        if let Some(code) = self.code {
            write!(f, " code {code}")?;
        }
        write!(f, ": {}", self.message)?;
        if let Some(wait) = self.retry_after {
            write!(f, "; retry after {}s", wait.as_secs())?;
        }
        Ok(())
    }
}

impl std::error::Error for VenueHttpError {}

#[derive(Debug, Default)]
pub struct PenaltyGate {
    until: Mutex<Option<Instant>>,
}

impl PenaltyGate {
    pub fn penalize(&self, wait: Duration) {
        let target = Instant::now() + wait;
        let mut until = self.until.lock().expect("penalty gate lock");
        *until = Some(until.map_or(target, |u| u.max(target)));
    }

    pub fn remaining(&self) -> Option<Duration> {
        let until = *self.until.lock().expect("penalty gate lock");
        until
            .and_then(|u| u.checked_duration_since(Instant::now()))
            .filter(|d| !d.is_zero())
    }

    pub async fn wait(&self) {
        if let Some(d) = self.remaining() {
            tokio::time::sleep(d).await;
        }
    }
}

static GATES: LazyLock<Mutex<HashMap<String, Arc<PenaltyGate>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub fn penalty_gate(venue: &str) -> Arc<PenaltyGate> {
    let mut gates = GATES.lock().expect("penalty gate registry lock");
    gates.entry(venue.to_string()).or_default().clone()
}

pub fn arm_gate(err: &VenueHttpError) -> bool {
    if err.class == RetryClass::Penalized
        && let Some(wait) = err.retry_after
    {
        penalty_gate(&err.venue).penalize(wait);
        return true;
    }
    false
}

pub async fn checked(
    venue: &str,
    resp: reqwest::Response,
) -> Result<reqwest::Response, VenueHttpError> {
    if resp.status().is_success() {
        return Ok(resp);
    }
    let err = VenueHttpError::from_response(venue, resp).await;
    arm_gate(&err);
    Err(err)
}

pub fn transport_error(venue: &str, e: reqwest::Error) -> ExchangeError {
    ExchangeError::IoError(std::io::Error::other(format!(
        "{venue} http transport: {}",
        e.without_url()
    )))
}

pub async fn send_gated(
    venue: &str,
    request: reqwest::RequestBuilder,
) -> Result<reqwest::Response, ExchangeError> {
    penalty_gate(venue).wait().await;
    let resp = request
        .send()
        .await
        .map_err(|e| transport_error(venue, e))?;
    checked(venue, resp).await.map_err(ExchangeError::VenueHttp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn statuses_classify_by_penalty_unknown_and_invalid() {
        assert_eq!(RetryClass::of_status(429), RetryClass::Penalized);
        assert_eq!(RetryClass::of_status(418), RetryClass::Penalized);
        assert_eq!(RetryClass::of_status(500), RetryClass::Unknown);
        assert_eq!(RetryClass::of_status(503), RetryClass::Unknown);
        assert_eq!(RetryClass::of_status(400), RetryClass::Invalid);
        assert_eq!(RetryClass::of_status(403), RetryClass::Invalid);
        assert_eq!(RetryClass::of_status(404), RetryClass::Invalid);
    }

    #[test]
    fn a_venue_error_body_yields_code_message_and_wait() {
        let err = VenueHttpError::from_parts(
            "binance",
            429,
            Some("7"),
            r#"{"code":-1003,"msg":"Too many requests; current limit is 6000 request weight per 1 MINUTE."}"#,
        );
        assert_eq!(err.status, 429);
        assert_eq!(err.code, Some(-1003));
        assert_eq!(err.retry_after, Some(Duration::from_secs(7)));
        assert_eq!(err.class, RetryClass::Penalized);
        let text = err.to_string();
        assert!(text.starts_with("binance http 429 code -1003: Too many requests"));
        assert!(text.ends_with("retry after 7s"));
        assert!(!text.contains("http://") && !text.contains("https://"));
    }

    #[test]
    fn a_non_json_body_falls_back_to_the_status() {
        let err = VenueHttpError::from_parts(
            "binance",
            418,
            Some("120"),
            "<html>banned</html>",
        );
        assert_eq!(err.code, None);
        assert_eq!(err.message, "status 418");
        assert_eq!(err.retry_after, Some(Duration::from_secs(120)));
        assert_eq!(err.class, RetryClass::Penalized);
    }

    #[test]
    fn a_malformed_retry_after_and_a_long_message_are_bounded() {
        let long = "x".repeat(1000);
        let body = format!(r#"{{"code":-1000,"msg":"{long}"}}"#);
        let err = VenueHttpError::from_parts("binance", 500, Some("tomorrow"), &body);
        assert_eq!(err.retry_after, None);
        assert_eq!(err.message.len(), MESSAGE_CAP);
        assert_eq!(err.class, RetryClass::Unknown);
    }

    #[tokio::test(start_paused = true)]
    async fn penalize_keeps_the_later_deadline_and_wait_honours_it() {
        let gate = PenaltyGate::default();
        assert_eq!(gate.remaining(), None);
        gate.penalize(Duration::from_secs(5));
        gate.penalize(Duration::from_secs(2));
        let remaining = gate.remaining().expect("armed");
        assert!(
            remaining > Duration::from_millis(4_900)
                && remaining <= Duration::from_secs(5)
        );
        let before = Instant::now();
        gate.wait().await;
        assert!(Instant::now() - before >= Duration::from_secs(5));
        assert_eq!(gate.remaining(), None);
    }

    #[test]
    fn gates_are_shared_per_venue_and_separate_across_venues() {
        let a1 = penalty_gate("venue_http_test_a");
        let a2 = penalty_gate("venue_http_test_a");
        let b = penalty_gate("venue_http_test_b");
        assert!(Arc::ptr_eq(&a1, &a2));
        assert!(!Arc::ptr_eq(&a1, &b));
    }

    #[test]
    fn only_a_penalized_error_with_a_wait_arms_the_gate() {
        let penalized =
            VenueHttpError::from_parts("venue_http_test_arm", 429, Some("30"), "{}");
        assert!(arm_gate(&penalized));
        let remaining = penalty_gate("venue_http_test_arm")
            .remaining()
            .expect("armed");
        assert!(remaining > Duration::from_secs(29));
        let unknown =
            VenueHttpError::from_parts("venue_http_test_idle", 503, Some("30"), "");
        assert!(!arm_gate(&unknown));
        let headerless =
            VenueHttpError::from_parts("venue_http_test_idle", 429, None, "");
        assert!(!arm_gate(&headerless));
        assert_eq!(penalty_gate("venue_http_test_idle").remaining(), None);
    }

    #[tokio::test]
    async fn a_penalized_response_is_typed_without_its_url_and_arms_the_gate() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"code":-1003,"msg":"Too many requests"}"#;
            let head = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 3\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        });

        let venue = "venue_http_test_server";
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/api/v3/depth?symbol=SECRETPAIR&limit=5000");
        let err = send_gated(venue, client.get(&url))
            .await
            .expect_err("a 429 is an error");
        let text = err.to_string();
        assert!(!text.contains("SECRETPAIR") && !text.contains(&addr.to_string()));
        match err {
            ExchangeError::VenueHttp(e) => {
                assert_eq!(e.status, 429);
                assert_eq!(e.code, Some(-1003));
                assert_eq!(e.retry_after, Some(Duration::from_secs(3)));
            }
            other => panic!("expected a venue http error, got {other}"),
        }
        let remaining = penalty_gate(venue)
            .remaining()
            .expect("gate armed by the 429");
        assert!(remaining > Duration::from_secs(2));
    }
}
