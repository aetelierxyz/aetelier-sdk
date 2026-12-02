use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::Method;
use serde_json::Value;

use super::api::{ApiError, RateLimit};
use super::budget::{
    Cost, Interval, LimitKind, RequestBudget, WindowKey, WindowUsage, admit_within,
};
use super::session::{ApiFailure, REQUEST_TIMEOUT, now_ms};
use super::sign::KeyMaterial;
use crate::framework::venue_http::{VenueHttpError, arm_gate};

pub const API_KEY_HEADER: &str = "X-MBX-APIKEY";
pub const UNKNOWN_OUTCOME: &str = "Unknown error";
const USED_WEIGHT_PREFIX: &str = "x-mbx-used-weight-";
const ORDER_COUNT_PREFIX: &str = "x-mbx-order-count-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestSecurity {
    Public,
    ApiKey,
    Signed,
}

#[derive(Debug, Clone)]
pub struct RestConfig {
    pub base: String,
    pub venue: String,
    pub request_timeout: Duration,
    pub recv_window_ms: Option<u64>,
}

impl RestConfig {
    pub fn new(base: impl Into<String>, venue: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            venue: venue.into(),
            request_timeout: REQUEST_TIMEOUT,
            recv_window_ms: None,
        }
    }
}

pub struct SignedRest {
    config: RestConfig,
    material: Arc<KeyMaterial>,
    http: reqwest::Client,
    clock_offset_ms: AtomicI64,
    budget: Mutex<RequestBudget>,
}

impl fmt::Debug for SignedRest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignedRest")
            .field("venue", &self.config.venue)
            .finish_non_exhaustive()
    }
}

pub fn encode_query(pairs: &[(&str, String)]) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        query.append_pair(key, value);
    }
    query.finish()
}

pub fn signed_query(query: &str, signature: &str) -> String {
    let encoded: String =
        url::form_urlencoded::byte_serialize(signature.as_bytes()).collect();
    if query.is_empty() {
        format!("signature={encoded}")
    } else {
        format!("{query}&signature={encoded}")
    }
}

fn window_of(suffix: &str, kind: LimitKind) -> Option<WindowKey> {
    let letter = suffix.chars().last()?;
    let digits = suffix.get(..suffix.len().checked_sub(letter.len_utf8())?)?;
    let interval = match letter.to_ascii_lowercase() {
        's' => Interval::Second,
        'm' => Interval::Minute,
        'h' => Interval::Hour,
        'd' => Interval::Day,
        _ => return None,
    };
    Some(WindowKey {
        kind,
        interval,
        interval_num: digits.parse::<u32>().ok().filter(|n| *n > 0)?,
    })
}

pub fn header_count(name: &str, value: &str) -> Option<(WindowKey, u64)> {
    let name = name.to_ascii_lowercase();
    let key = if let Some(suffix) = name.strip_prefix(USED_WEIGHT_PREFIX) {
        window_of(suffix, LimitKind::RequestWeight)?
    } else {
        window_of(name.strip_prefix(ORDER_COUNT_PREFIX)?, LimitKind::Orders)?
    };
    Some((key, value.trim().parse::<u64>().ok()?))
}

pub fn failure_of(error: VenueHttpError, call: &str, now: u64) -> ApiFailure {
    if error.status == 503 && error.message.starts_with(UNKNOWN_OUTCOME) {
        return ApiFailure::Unknown {
            method: call.to_string(),
        };
    }
    let retry_after_ms = error.retry_after.map(|wait| {
        now.saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX))
    });
    ApiFailure::Rejected(ApiError {
        status: error.status,
        code: error.code,
        msg: error.message,
        retry_after_ms,
        data: None,
    })
}

impl SignedRest {
    pub fn new(
        config: RestConfig,
        material: impl Into<Arc<KeyMaterial>>,
    ) -> Result<Self, ApiFailure> {
        let http = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .build()
            .map_err(|_| ApiFailure::Malformed("http client".into()))?;
        Ok(Self {
            config,
            material: material.into(),
            http,
            clock_offset_ms: AtomicI64::new(0),
            budget: Mutex::default(),
        })
    }

    pub fn venue(&self) -> &str {
        &self.config.venue
    }

    pub fn clock_offset_ms(&self) -> i64 {
        self.clock_offset_ms.load(Ordering::Relaxed)
    }

    pub fn set_clock_offset_ms(&self, offset: i64) {
        self.clock_offset_ms.store(offset, Ordering::Relaxed);
    }

    pub fn venue_time_ms(&self) -> u64 {
        let local = i64::try_from(now_ms()).unwrap_or(i64::MAX);
        u64::try_from(local.saturating_add(self.clock_offset_ms())).unwrap_or(0)
    }

    pub fn declare(&self, limits: &[RateLimit]) {
        self.lock_budget().declare(limits);
    }

    pub fn budget(&self) -> Vec<WindowUsage> {
        self.lock_budget().snapshot(self.venue_time_ms())
    }

    fn lock_budget(&self) -> std::sync::MutexGuard<'_, RequestBudget> {
        self.budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub async fn sync_clock(&self, path: &str) -> Result<i64, ApiFailure> {
        let before = i64::try_from(now_ms()).unwrap_or(i64::MAX);
        let answer = self
            .send(Method::GET, path, &[], RestSecurity::Public, 1)
            .await?;
        let after = i64::try_from(now_ms()).unwrap_or(i64::MAX);
        let server = answer
            .get("serverTime")
            .and_then(|t| t.as_i64())
            .ok_or_else(|| ApiFailure::Malformed("serverTime".into()))?;
        let offset = server - (before / 2 + after / 2);
        self.set_clock_offset_ms(offset);
        Ok(offset)
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
        security: RestSecurity,
        weight: u64,
    ) -> Result<Value, ApiFailure> {
        let call = format!("{method} {path}");
        let cost = Cost::new(weight, 0);
        admit_within(&self.config.venue, self.config.request_timeout, || {
            self.lock_budget().admit(&cost, self.venue_time_ms())
        })
        .await
        .map_err(|wait| ApiFailure::Limited {
            method: call.clone(),
            wait_ms: u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        })?;

        let mut pairs: Vec<(&str, String)> = params.to_vec();
        if security == RestSecurity::Signed {
            if let Some(window) = self.config.recv_window_ms {
                pairs.push(("recvWindow", window.to_string()));
            }
            pairs.push(("timestamp", self.venue_time_ms().to_string()));
        }
        let mut query = encode_query(&pairs);
        if security == RestSecurity::Signed {
            let signature = self.material.signer.sign(query.as_bytes());
            query = signed_query(&query, &signature);
        }
        let url = if query.is_empty() {
            format!("{}{path}", self.config.base)
        } else {
            format!("{}{path}?{query}", self.config.base)
        };
        let mut request = self.http.request(method, url);
        if security != RestSecurity::Public {
            request = request.header(API_KEY_HEADER, self.material.api_key.expose());
        }

        self.lock_budget().charge(&cost, self.venue_time_ms());
        let response = request.send().await.map_err(|_| ApiFailure::Unknown {
            method: call.clone(),
        })?;
        let status = response.status().as_u16();
        let counts: Vec<(WindowKey, u64)> = response
            .headers()
            .iter()
            .filter_map(|(name, value)| header_count(name.as_str(), value.to_str().ok()?))
            .collect();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let now = self.venue_time_ms();
        if !counts.is_empty() {
            self.lock_budget().observe_counts(&counts, now);
        }
        let body = response.text().await.map_err(|_| ApiFailure::Unknown {
            method: call.clone(),
        })?;
        if (200..300).contains(&status) {
            if body.trim().is_empty() {
                return Ok(Value::Null);
            }
            return serde_json::from_str(&body)
                .map_err(|_| ApiFailure::Malformed(call.clone()));
        }
        let error = VenueHttpError::from_parts(
            &self.config.venue,
            status,
            retry_after.as_deref(),
            &body,
        );
        arm_gate(&error);
        Err(failure_of(error, &call, now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framework::private::sign::{ApiKey, HmacSigner, Signer};
    use crate::framework::venue_http::penalty_gate;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const DOC_SECRET: &str =
        "2b5eb11e18796d12d88f13dc27dbbd02c2cc51ff7059765ed9821957d82bb4d9";

    fn material() -> KeyMaterial {
        KeyMaterial {
            api_key: ApiKey::new("test-key".into()),
            signer: Signer::Hmac(HmacSigner::new(DOC_SECRET.as_bytes().to_vec())),
        }
    }

    #[test]
    fn the_documented_rest_order_signs_to_the_documented_value() {
        let query = encode_query(&[
            ("symbol", "BTCUSDT".into()),
            ("side", "BUY".into()),
            ("type", "LIMIT".into()),
            ("quantity", "1".into()),
            ("price", "9000".into()),
            ("timeInForce", "GTC".into()),
            ("recvWindow", "5000".into()),
            ("timestamp", "1591702613943".into()),
        ]);
        assert_eq!(
            query,
            "symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=1&price=9000&timeInForce=GTC&recvWindow=5000&timestamp=1591702613943"
        );
        let signature = material().signer.sign(query.as_bytes());
        assert_eq!(
            signature,
            "3c661234138461fcc7a7d8746c6558c9842d4e10870d2ecbedf7777cad694af9"
        );
        assert!(
            signed_query(&query, &signature)
                .ends_with(&format!("&signature={signature}"))
        );
    }

    #[test]
    fn a_base64_signature_and_odd_values_are_percent_encoded() {
        assert_eq!(
            signed_query("a=1", "ab+/=="),
            "a=1&signature=ab%2B%2F%3D%3D"
        );
        assert_eq!(signed_query("", "ff"), "signature=ff");
        assert_eq!(
            encode_query(&[("newClientOrderId", "a b&c".into())]),
            "newClientOrderId=a+b%26c"
        );
        assert_eq!(encode_query(&[]), "");
    }

    #[test]
    fn weight_and_order_headers_become_window_counts() {
        let (key, count) = header_count("X-MBX-USED-WEIGHT-1M", "37").unwrap();
        assert_eq!(key.kind, LimitKind::RequestWeight);
        assert_eq!((key.interval, key.interval_num), (Interval::Minute, 1));
        assert_eq!(count, 37);
        let (key, count) = header_count("x-mbx-order-count-10s", " 4 ").unwrap();
        assert_eq!(key.kind, LimitKind::Orders);
        assert_eq!((key.interval, key.interval_num), (Interval::Second, 10));
        assert_eq!(count, 4);
        assert!(header_count("x-mbx-order-count-1d", "9").is_some());
        assert!(header_count("content-type", "1").is_none());
        assert!(header_count("x-mbx-used-weight-", "1").is_none());
        assert!(header_count("x-mbx-used-weight-0m", "1").is_none());
        assert!(header_count("x-mbx-used-weight-1x", "1").is_none());
        assert!(header_count("x-mbx-used-weight-1m", "many").is_none());
    }

    #[test]
    fn a_503_unknown_error_is_an_unknown_outcome_and_the_rest_is_a_rejection() {
        let unknown = VenueHttpError::from_parts(
            "v",
            503,
            None,
            r#"{"code":-1000,"msg":"Unknown error, please check your request or try again later."}"#,
        );
        assert_eq!(
            failure_of(unknown, "POST /fapi/v1/order", 1_000),
            ApiFailure::Unknown {
                method: "POST /fapi/v1/order".into()
            }
        );
        let down = VenueHttpError::from_parts(
            "v",
            503,
            None,
            r#"{"code":-1001,"msg":"Service Unavailable."}"#,
        );
        assert!(matches!(
            failure_of(down, "POST /fapi/v1/order", 1_000),
            ApiFailure::Rejected(ApiError {
                status: 503,
                code: Some(-1001),
                ..
            })
        ));
        let limited = VenueHttpError::from_parts(
            "v",
            429,
            Some("7"),
            r#"{"code":-1003,"msg":"Too many requests."}"#,
        );
        match failure_of(limited, "GET /fapi/v1/openOrders", 1_000) {
            ApiFailure::Rejected(error) => {
                assert_eq!(error.code, Some(-1003));
                assert_eq!(error.retry_after_ms, Some(8_000));
            }
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    async fn serve_once(
        status_line: &str,
        headers: &str,
        body: &str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let answer = format!(
            "HTTP/1.1 {status_line}\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let served = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let read = stream.read(&mut buf).await.unwrap();
            stream.write_all(answer.as_bytes()).await.unwrap();
            let _ = stream.shutdown().await;
            String::from_utf8_lossy(&buf[..read]).to_string()
        });
        (format!("http://{addr}"), served)
    }

    #[tokio::test]
    async fn a_signed_request_carries_the_key_header_a_timestamp_and_a_signature() {
        let (base, served) = serve_once(
            "200 OK",
            "X-MBX-USED-WEIGHT-1M: 41\r\nX-MBX-ORDER-COUNT-10S: 3\r\n",
            r#"[{"orderId":7}]"#,
        )
        .await;
        let mut config = RestConfig::new(base, "rest_test_signed");
        config.recv_window_ms = Some(5_000);
        let rest = SignedRest::new(config, material()).unwrap();
        rest.declare(&[RateLimit {
            rate_limit_type: "REQUEST_WEIGHT".into(),
            interval: "MINUTE".into(),
            interval_num: 1,
            limit: 2400,
            count: 0,
        }]);
        let answer = rest
            .send(
                Method::GET,
                "/fapi/v1/openOrders",
                &[("symbol", "BTCUSDT".into())],
                RestSecurity::Signed,
                1,
            )
            .await
            .unwrap();
        assert_eq!(answer[0]["orderId"], 7);
        let request = served.await.unwrap();
        let first = request.lines().next().unwrap().to_string();
        assert!(first.starts_with(
            "GET /fapi/v1/openOrders?symbol=BTCUSDT&recvWindow=5000&timestamp="
        ));
        let query = first
            .split_whitespace()
            .nth(1)
            .unwrap()
            .split_once('?')
            .unwrap()
            .1;
        let (unsigned, signature) = query.rsplit_once("&signature=").unwrap();
        assert_eq!(signature, material().signer.sign(unsigned.as_bytes()));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-mbx-apikey: test-key")
        );
        let usage = rest.budget();
        let weight = usage
            .iter()
            .find(|u| u.key.kind == LimitKind::RequestWeight)
            .unwrap();
        assert_eq!((weight.limit, weight.used), (2400, 41));
        assert!(
            usage
                .iter()
                .any(|u| u.key.kind == LimitKind::Orders && u.used == 3)
        );
    }

    #[tokio::test]
    async fn a_public_request_is_bare_and_the_clock_offset_comes_from_server_time() {
        let server = now_ms() + 5_000;
        let (base, served) =
            serve_once("200 OK", "", &format!(r#"{{"serverTime":{server}}}"#)).await;
        let rest = SignedRest::new(RestConfig::new(base, "rest_test_public"), material())
            .unwrap();
        let offset = rest.sync_clock("/fapi/v1/time").await.unwrap();
        assert!((4_000..=6_000).contains(&offset), "offset {offset}");
        assert_eq!(rest.clock_offset_ms(), offset);
        let request = served.await.unwrap();
        assert!(request.starts_with("GET /fapi/v1/time HTTP/1.1"));
        assert!(!request.to_ascii_lowercase().contains("x-mbx-apikey"));
        assert!(!request.contains("signature"));
    }

    #[tokio::test]
    async fn a_rejection_keeps_code_and_message_and_a_429_arms_the_gate() {
        let (base, _served) = serve_once(
            "400 Bad Request",
            "",
            r#"{"code":-2011,"msg":"Unknown order sent."}"#,
        )
        .await;
        let rest = SignedRest::new(RestConfig::new(base, "rest_test_reject"), material())
            .unwrap();
        let failure = rest
            .send(
                Method::DELETE,
                "/fapi/v1/order",
                &[],
                RestSecurity::Signed,
                1,
            )
            .await
            .unwrap_err();
        match failure {
            ApiFailure::Rejected(error) => {
                assert_eq!((error.status, error.code), (400, Some(-2011)));
                assert_eq!(error.msg, "Unknown order sent.");
            }
            other => panic!("expected a rejection, got {other:?}"),
        }

        let (base, _served) = serve_once(
            "429 Too Many Requests",
            "Retry-After: 3\r\n",
            r#"{"code":-1003,"msg":"Too many requests."}"#,
        )
        .await;
        let rest =
            SignedRest::new(RestConfig::new(base, "rest_test_gate"), material()).unwrap();
        let failure = rest
            .send(Method::GET, "/fapi/v1/time", &[], RestSecurity::Public, 1)
            .await
            .unwrap_err();
        assert!(matches!(
            failure,
            ApiFailure::Rejected(ApiError { status: 429, .. })
        ));
        assert!(penalty_gate("rest_test_gate").remaining().is_some());
        assert!(!failure.to_string().contains("http://"));
    }

    #[tokio::test]
    async fn a_dead_host_is_an_unknown_outcome() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let mut config = RestConfig::new(base, "rest_test_dead");
        config.request_timeout = Duration::from_millis(500);
        let rest = SignedRest::new(config, material()).unwrap();
        assert_eq!(
            rest.send(Method::POST, "/fapi/v1/order", &[], RestSecurity::Signed, 0)
                .await
                .unwrap_err(),
            ApiFailure::Unknown {
                method: "POST /fapi/v1/order".into()
            }
        );
    }

    #[tokio::test]
    async fn a_gate_longer_than_the_timeout_refuses_without_a_send() {
        let mut config = RestConfig::new("http://127.0.0.1:9", "rest_test_limited");
        config.request_timeout = Duration::from_millis(40);
        let rest = SignedRest::new(config, material()).unwrap();
        penalty_gate("rest_test_limited").penalize(Duration::from_secs(5));
        let started = std::time::Instant::now();
        let failure = rest
            .send(Method::GET, "/fapi/v1/time", &[], RestSecurity::Public, 1)
            .await
            .unwrap_err();
        match failure {
            ApiFailure::Limited { method, wait_ms } => {
                assert_eq!(method, "GET /fapi/v1/time");
                assert!((4_000..=5_000).contains(&wait_ms));
            }
            other => panic!("expected a limited refusal, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
