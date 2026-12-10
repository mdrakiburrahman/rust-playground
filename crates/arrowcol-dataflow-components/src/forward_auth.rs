//! Bearer authentication for `exporter:arrow_flight`.
//!
//! A [`TokenSource`] supplies short-lived bearer tokens. [`BearerAuth`] caches the current one, refreshes it ahead of
//! expiry and publishes it to every forwarding RPC through [`BearerHeader`], a tonic interceptor. Token values never
//! appear in `Debug` output, errors, logs or metrics: [`TokenError`] carries only a fixed failure kind.
//!
//! The `sdk_pipe` source asks the owning ArrowCol SDK runtime for each token over a private Windows named pipe that
//! the runtime names in [`FORWARD_TOKEN_PIPE_ENV`]. One request per connection, little-endian, length-prefixed:
//!
//! | Frame | Body |
//! | --- | --- |
//! | Request | `u32 len = 3`, `u8 version = 1`, `u8 kind = 1` (get token), `u8 flags` (bit 0: force refresh) |
//! | Success | `u32 len`, `u8 version = 1`, `u8 status = 0`, `i64 expires_unix_ms`, `u32 token_len`, token bytes |
//! | Failure | `u32 len = 2`, `u8 version = 1`, `u8 status` (see [`TokenError`]) |

use std::ffi::OsString;
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tonic::codegen::http::Uri;
use tonic::metadata::AsciiMetadataValue;
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// Environment variable through which the ArrowCol SDK runtime passes its private token pipe to the collector.
pub const FORWARD_TOKEN_PIPE_ENV: &str = "ARROWCOL_FORWARD_TOKEN_PIPE";
/// Only local pipes the SDK runtime creates are accepted, never a remote `\\server\pipe\...` name.
const PIPE_PREFIX: &str = r"\\.\pipe\arrowcol-token-";
/// A token is refreshed this long before it expires, or at half its remaining lifetime when that is shorter.
pub(crate) const MAX_REFRESH_AHEAD: Duration = Duration::from_secs(300);
/// Bound for one token request, including the SDK callback; the SDK times its callback out first by default.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) const TOKEN_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_FRAME: usize = 64 * 1024;
const MAX_TOKEN: usize = 32 * 1024;
const PROTOCOL_VERSION: u8 = 1;
const GET_TOKEN: u8 = 1;
const FORCE_REFRESH: u8 = 1;

/// `auth` of `exporter:arrow_flight`: `{ type: bearer, source: sdk_pipe }`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ForwardAuthConfig {
    /// Credential presented to the downstream.
    #[serde(rename = "type")]
    pub kind: ForwardAuthKind,
    /// Where each token comes from.
    pub source: TokenSourceKind,
}

/// Credential presented to the downstream.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ForwardAuthKind {
    /// `authorization: Bearer <token>` on every forwarding RPC.
    Bearer,
}

/// Where bearer tokens come from.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TokenSourceKind {
    /// The owning ArrowCol SDK runtime's callback, over the private named pipe in [`FORWARD_TOKEN_PIPE_ENV`]
    /// (Windows only).
    SdkPipe,
}

/// Why no token is available. Deliberately carries no text, so a token can never leak through an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TokenError {
    /// The source could not be reached, for example because the SDK runtime is gone.
    #[error("forwarding token source unavailable")]
    Unavailable,
    /// The source did not answer within its bound.
    #[error("forwarding token request timed out")]
    Timeout,
    /// The SDK callback threw (pipe status 1).
    #[error("forwarding token provider failed")]
    ProviderFailed,
    /// The SDK callback exceeded its timeout (pipe status 2).
    #[error("forwarding token provider timed out")]
    ProviderTimeout,
    /// The token was empty, expired or not a bearer token (pipe status 3, or rejected locally).
    #[error("forwarding token was invalid or expired")]
    InvalidToken,
    /// The source refused the request (pipe status 4).
    #[error("forwarding token request was rejected")]
    Rejected,
    /// The SDK runtime is stopping (pipe status 5).
    #[error("forwarding token source is shutting down")]
    ShuttingDown,
    /// The source answered outside the protocol.
    #[error("forwarding token source sent an invalid response")]
    InvalidResponse,
}

impl TokenError {
    /// Bounded label for logs.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Unavailable => "token_unavailable",
            Self::Timeout => "token_timeout",
            Self::ProviderFailed => "token_provider_failed",
            Self::ProviderTimeout => "token_provider_timeout",
            Self::InvalidToken => "token_invalid",
            Self::Rejected => "token_request_rejected",
            Self::ShuttingDown => "token_source_stopping",
            Self::InvalidResponse => "token_invalid_response",
        }
    }
}

/// A bearer token and its absolute expiry. Its value is never printed.
pub struct BearerToken {
    value: String,
    expires_at: SystemTime,
}

impl BearerToken {
    /// A token valid until `expires_at`.
    pub fn new(value: impl Into<String>, expires_at: SystemTime) -> Self {
        Self {
            value: value.into(),
            expires_at,
        }
    }

    /// When the token stops being valid.
    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    fn header(&self) -> Result<AsciiMetadataValue, TokenError> {
        if !is_bearer_token(&self.value) {
            return Err(TokenError::InvalidToken);
        }
        let mut header = AsciiMetadataValue::try_from(format!("Bearer {}", self.value).as_str())
            .map_err(|_| TokenError::InvalidToken)?;
        header.set_sensitive(true);
        Ok(header)
    }
}

impl fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerToken")
            .field("value", &"[REDACTED]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// RFC 6750 `b64token`, bounded.
fn is_bearer_token(value: &str) -> bool {
    let body = value.trim_end_matches('=');
    !body.is_empty()
        && value.len() <= MAX_TOKEN
        && body
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+' | b'/'))
}

/// Supplies bearer tokens to the exporter. Implement this for another credential (a Unix socket or a native
/// workload credential) without changing the exporter.
#[async_trait]
pub trait TokenSource: Send + Sync {
    /// Returns a token. `force_refresh` asks the source to bypass any cache because the downstream rejected the last
    /// one.
    ///
    /// # Errors
    ///
    /// Returns [`TokenError`] when no valid token is available.
    async fn token(&self, force_refresh: bool) -> Result<BearerToken, TokenError>;
}

/// Interceptor adding the current `authorization` header, if any, to every RPC of a client.
#[derive(Clone, Default)]
pub(crate) struct BearerHeader(Arc<Mutex<Option<AsciiMetadataValue>>>);

impl BearerHeader {
    fn set(&self, value: Option<AsciiMetadataValue>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = value;
    }

    fn current(&self) -> Option<AsciiMetadataValue> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl Interceptor for BearerHeader {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(value) = self.current() {
            request.metadata_mut().insert("authorization", value);
        }
        Ok(request)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lease {
    refresh_at: SystemTime,
    expires_at: SystemTime,
}

/// Caches one exporter's token and refreshes it ahead of expiry.
pub(crate) struct BearerAuth {
    source: Arc<dyn TokenSource>,
    header: BearerHeader,
    lease: Option<Lease>,
}

impl BearerAuth {
    pub(crate) fn new(source: Arc<dyn TokenSource>) -> Self {
        Self {
            source,
            header: BearerHeader::default(),
            lease: None,
        }
    }

    /// The interceptor that presents this cache's token.
    pub(crate) fn header(&self) -> BearerHeader {
        self.header.clone()
    }

    /// Makes the header carry a token that is not yet due for refresh. Inside the refresh window a failed refresh
    /// keeps the unexpired token.
    pub(crate) async fn ensure(&mut self, now: SystemTime) -> Result<(), TokenError> {
        match self.lease {
            Some(lease) if now < lease.refresh_at => Ok(()),
            Some(lease) if now < lease.expires_at => {
                if let Err(error) = self.fetch(false, now).await {
                    tracing::debug!(
                        error = error.label(),
                        "arrow_flight forwarding token refresh failed; the unexpired token stays in use"
                    );
                }
                Ok(())
            }
            _ => {
                self.clear();
                self.fetch(false, now).await
            }
        }
    }

    /// Replaces a token the downstream rejected.
    pub(crate) async fn force_refresh(&mut self, now: SystemTime) -> Result<(), TokenError> {
        self.clear();
        self.fetch(true, now).await
    }

    fn clear(&mut self) {
        self.lease = None;
        self.header.set(None);
    }

    async fn fetch(&mut self, force_refresh: bool, now: SystemTime) -> Result<(), TokenError> {
        let token = self.source.token(force_refresh).await?;
        let lifetime = token
            .expires_at
            .duration_since(now)
            .ok()
            .filter(|lifetime| !lifetime.is_zero())
            .ok_or(TokenError::InvalidToken)?;
        let header = token.header()?;
        let ahead = (lifetime / 2).min(MAX_REFRESH_AHEAD);
        self.lease = Some(Lease {
            refresh_at: token.expires_at - ahead,
            expires_at: token.expires_at,
        });
        self.header.set(Some(header));
        Ok(())
    }
}

/// Requires a transport that protects the token: `https`, or `http` to a loopback IP literal for local tests.
pub(crate) fn require_protected_endpoint(uri: &Uri) -> Result<(), String> {
    let loopback = uri
        .host()
        .map(|host| host.trim_start_matches('[').trim_end_matches(']'))
        .and_then(|host| host.parse::<IpAddr>().ok())
        .is_some_and(|address| address.is_loopback());
    match uri.scheme_str() {
        Some("https") => Ok(()),
        Some("http") if loopback => Ok(()),
        _ => Err(
            "arrow_flight exporter auth requires an https endpoint; http is accepted only for a loopback IP \
                  address such as a local test downstream"
                .to_owned(),
        ),
    }
}

/// Rejects a source this platform cannot provide, so configuration validation fails early.
pub(crate) fn check_supported(kind: TokenSourceKind) -> Result<(), String> {
    match kind {
        TokenSourceKind::SdkPipe if cfg!(windows) => Ok(()),
        TokenSourceKind::SdkPipe => Err("arrow_flight exporter auth source sdk_pipe requires Windows".to_owned()),
    }
}

/// Builds the configured source from the process environment.
pub(crate) fn token_source(kind: TokenSourceKind) -> Result<Arc<dyn TokenSource>, String> {
    check_supported(kind)?;
    match kind {
        TokenSourceKind::SdkPipe => sdk_pipe(std::env::var_os(FORWARD_TOKEN_PIPE_ENV)),
    }
}

fn pipe_name(value: Option<OsString>) -> Result<String, String> {
    let value = value.ok_or_else(|| {
        format!(
            "arrow_flight exporter auth source sdk_pipe requires {FORWARD_TOKEN_PIPE_ENV}, which the ArrowCol SDK \
             runtime sets when ForwardingTokenProvider is configured"
        )
    })?;
    let name = value
        .into_string()
        .ok()
        .filter(|name| {
            name.strip_prefix(PIPE_PREFIX).is_some_and(|id| {
                (32..=128).contains(&id.len()) && id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            })
        })
        .ok_or_else(|| format!("{FORWARD_TOKEN_PIPE_ENV} must name a local ArrowCol SDK token pipe"))?;
    Ok(name)
}

#[cfg(windows)]
fn sdk_pipe(value: Option<OsString>) -> Result<Arc<dyn TokenSource>, String> {
    Ok(Arc::new(SdkPipeTokenSource {
        pipe: pipe_name(value)?,
        timeout: TOKEN_FETCH_TIMEOUT,
    }))
}

#[cfg(not(windows))]
fn sdk_pipe(value: Option<OsString>) -> Result<Arc<dyn TokenSource>, String> {
    pipe_name(value)?;
    Err("arrow_flight exporter auth source sdk_pipe requires Windows".to_owned())
}

/// Asks the owning SDK runtime for each token over its private named pipe.
#[cfg(windows)]
struct SdkPipeTokenSource {
    pipe: String,
    timeout: Duration,
}

#[cfg(windows)]
#[async_trait]
impl TokenSource for SdkPipeTokenSource {
    async fn token(&self, force_refresh: bool) -> Result<BearerToken, TokenError> {
        tokio::time::timeout(self.timeout, async {
            let mut pipe = self.connect().await?;
            exchange(&mut pipe, force_refresh).await
        })
        .await
        .map_err(|_| TokenError::Timeout)?
    }
}

#[cfg(windows)]
impl SdkPipeTokenSource {
    async fn connect(&self) -> Result<tokio::net::windows::named_pipe::NamedPipeClient, TokenError> {
        const ERROR_PIPE_BUSY: i32 = 231;
        loop {
            // Default options request identification-level impersonation only.
            match tokio::net::windows::named_pipe::ClientOptions::new().open(&self.pipe) {
                Ok(client) => return Ok(client),
                Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(_) => return Err(TokenError::Unavailable),
            }
        }
    }
}

#[cfg_attr(not(windows), allow(dead_code))]
fn encode_request(force_refresh: bool) -> [u8; 7] {
    let [a, b, c, d] = 3_u32.to_le_bytes();
    [
        a,
        b,
        c,
        d,
        PROTOCOL_VERSION,
        GET_TOKEN,
        if force_refresh { FORCE_REFRESH } else { 0 },
    ]
}

/// Sends one token request and reads its response.
#[cfg_attr(not(windows), allow(dead_code))]
async fn exchange<S>(stream: &mut S, force_refresh: bool) -> Result<BearerToken, TokenError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream
        .write_all(&encode_request(force_refresh))
        .await
        .map_err(|_| TokenError::Unavailable)?;
    stream.flush().await.map_err(|_| TokenError::Unavailable)?;
    let mut length = [0; 4];
    stream
        .read_exact(&mut length)
        .await
        .map_err(|_| TokenError::InvalidResponse)?;
    let length = usize::try_from(u32::from_le_bytes(length)).map_err(|_| TokenError::InvalidResponse)?;
    if !(2..=MAX_FRAME).contains(&length) {
        return Err(TokenError::InvalidResponse);
    }
    let mut body = vec![0; length];
    let read = stream
        .read_exact(&mut body)
        .await
        .map_err(|_| TokenError::InvalidResponse);
    let token = read.and_then(|_| decode_response(&body));
    body.fill(0);
    token
}

#[cfg_attr(not(windows), allow(dead_code))]
fn decode_response(body: &[u8]) -> Result<BearerToken, TokenError> {
    let [version, status, rest @ ..] = body else {
        return Err(TokenError::InvalidResponse);
    };
    if *version != PROTOCOL_VERSION {
        return Err(TokenError::InvalidResponse);
    }
    let failure = match *status {
        0 => None,
        1 => Some(TokenError::ProviderFailed),
        2 => Some(TokenError::ProviderTimeout),
        3 => Some(TokenError::InvalidToken),
        4 => Some(TokenError::Rejected),
        5 => Some(TokenError::ShuttingDown),
        _ => Some(TokenError::InvalidResponse),
    };
    if let Some(failure) = failure {
        return Err(if rest.is_empty() {
            failure
        } else {
            TokenError::InvalidResponse
        });
    }
    let (expires, rest) = rest.split_first_chunk::<8>().ok_or(TokenError::InvalidResponse)?;
    let (length, token) = rest.split_first_chunk::<4>().ok_or(TokenError::InvalidResponse)?;
    if usize::try_from(u32::from_le_bytes(*length)).ok() != Some(token.len()) {
        return Err(TokenError::InvalidResponse);
    }
    let expires = u64::try_from(i64::from_le_bytes(*expires)).map_err(|_| TokenError::InvalidToken)?;
    let value = std::str::from_utf8(token).map_err(|_| TokenError::InvalidToken)?;
    if !is_bearer_token(value) {
        return Err(TokenError::InvalidToken);
    }
    Ok(BearerToken::new(value, UNIX_EPOCH + Duration::from_millis(expires)))
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use std::collections::VecDeque;

    use super::*;

    /// Scripted [`TokenSource`] recording whether each request forced a refresh.
    #[derive(Default)]
    pub(crate) struct ScriptedSource {
        replies: Mutex<VecDeque<Result<(String, SystemTime), TokenError>>>,
        fallback: Mutex<Option<Result<(String, SystemTime), TokenError>>>,
        pub(crate) requests: Mutex<Vec<bool>>,
    }

    impl ScriptedSource {
        /// Answers with `replies` in order, then repeats the last one.
        pub(crate) fn new(replies: impl IntoIterator<Item = Result<(&'static str, SystemTime), TokenError>>) -> Self {
            let replies = replies
                .into_iter()
                .map(|reply| reply.map(|(value, expires)| (value.to_owned(), expires)))
                .collect::<VecDeque<_>>();
            Self {
                fallback: Mutex::new(replies.back().cloned()),
                replies: Mutex::new(replies),
                requests: Mutex::new(Vec::new()),
            }
        }

        pub(crate) fn requests(&self) -> Vec<bool> {
            self.requests.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl TokenSource for ScriptedSource {
        async fn token(&self, force_refresh: bool) -> Result<BearerToken, TokenError> {
            self.requests.lock().unwrap().push(force_refresh);
            let reply = self.replies.lock().unwrap().pop_front();
            let reply = reply.or_else(|| self.fallback.lock().unwrap().clone());
            reply
                .unwrap_or(Err(TokenError::Unavailable))
                .map(|(value, expires)| BearerToken::new(value, expires))
        }
    }

    pub(crate) fn in_one_hour() -> SystemTime {
        SystemTime::now() + Duration::from_secs(3600)
    }

    fn header(auth: &BearerAuth) -> Option<String> {
        auth.header
            .current()
            .map(|value| value.to_str().expect("ascii").to_owned())
    }

    #[test]
    fn config_accepts_only_bearer_from_sdk_pipe() {
        let parsed: ForwardAuthConfig =
            serde_json::from_value(serde_json::json!({"type": "bearer", "source": "sdk_pipe"})).expect("auth");
        assert_eq!(
            parsed,
            ForwardAuthConfig {
                kind: ForwardAuthKind::Bearer,
                source: TokenSourceKind::SdkPipe
            }
        );
        for invalid in [
            serde_json::json!({"type": "bearer"}),
            serde_json::json!({"type": "basic", "source": "sdk_pipe"}),
            serde_json::json!({"type": "bearer", "source": "file"}),
            serde_json::json!({"type": "bearer", "source": "sdk_pipe", "token": "inline"}),
        ] {
            assert!(
                serde_json::from_value::<ForwardAuthConfig>(invalid.clone()).is_err(),
                "{invalid}"
            );
        }
    }

    /// Scenario: auth is configured for plaintext, remote and loopback endpoints.
    /// Guarantees: only https, or http to a loopback IP literal, can carry a token.
    #[test]
    fn auth_requires_https_or_loopback_http() {
        for allowed in [
            "https://collector.example:443",
            "https://10.0.0.4",
            "http://127.0.0.1:42400",
            "http://127.0.0.2:1",
            "http://[::1]:42400",
        ] {
            require_protected_endpoint(&allowed.parse().unwrap()).expect(allowed);
        }
        for rejected in [
            "http://collector.example:80",
            "http://10.0.0.4:32310",
            "http://localhost:42400",
            "http://0.0.0.0:42400",
        ] {
            assert!(
                require_protected_endpoint(&rejected.parse().unwrap()).is_err(),
                "{rejected}"
            );
        }
    }

    #[test]
    fn pipe_name_must_be_a_local_sdk_token_pipe() {
        let id = "0123456789abcdef".repeat(4);
        assert_eq!(
            pipe_name(Some(format!(r"\\.\pipe\arrowcol-token-{id}").into())).expect("valid"),
            format!(r"\\.\pipe\arrowcol-token-{id}")
        );
        let missing = pipe_name(None).expect_err("unset");
        assert!(missing.contains(FORWARD_TOKEN_PIPE_ENV), "{missing}");
        for invalid in [
            format!(r"\\server\pipe\arrowcol-token-{id}"),
            format!(r"\\.\pipe\other-{id}"),
            format!(r"\\.\pipe\arrowcol-token-{}", id.to_uppercase()),
            r"\\.\pipe\arrowcol-token-abc".to_owned(),
            format!(r"\\.\pipe\arrowcol-token-{id}\..\x"),
        ] {
            let error = pipe_name(Some(invalid.clone().into())).expect_err(&invalid);
            assert!(!error.contains(&id), "the name must not be echoed: {error}");
        }
    }

    /// Scenario: tokens with long and short lifetimes age through their refresh windows.
    /// Guarantees: a token is reused until five minutes (or half its lifetime) before expiry, a failed refresh in
    /// that window keeps the unexpired token, and an expired token is never presented.
    #[tokio::test]
    async fn refreshes_ahead_of_expiry_with_a_bounded_window() {
        let start = SystemTime::now();
        let hour = Duration::from_secs(3600);
        let source = Arc::new(ScriptedSource::new([
            Ok(("first", start + hour)),
            Err(TokenError::ProviderFailed),
            Ok(("second", start + hour + Duration::from_secs(120))),
            Err(TokenError::Unavailable),
        ]));
        let mut auth = BearerAuth::new(Arc::clone(&source) as Arc<dyn TokenSource>);

        auth.ensure(start).await.expect("first");
        auth.ensure(start + hour - MAX_REFRESH_AHEAD - Duration::from_secs(1))
            .await
            .expect("cached");
        assert_eq!(source.requests(), [false]);
        assert_eq!(header(&auth).as_deref(), Some("Bearer first"));

        auth.ensure(start + hour - MAX_REFRESH_AHEAD).await.expect("kept");
        assert_eq!(source.requests(), [false, false]);
        assert_eq!(
            header(&auth).as_deref(),
            Some("Bearer first"),
            "a failed refresh keeps a live token"
        );

        // The second token lives two minutes, so its refresh window is half of that, not five minutes.
        let now = start + hour;
        auth.ensure(now).await.expect("second");
        assert_eq!(header(&auth).as_deref(), Some("Bearer second"));
        auth.ensure(now + Duration::from_secs(59)).await.expect("cached");
        assert_eq!(source.requests().len(), 3);
        auth.ensure(now + Duration::from_secs(60)).await.expect("kept");
        assert_eq!(source.requests().len(), 4);

        let error = auth
            .ensure(now + Duration::from_secs(120))
            .await
            .expect_err("expired with no replacement");
        assert_eq!(error, TokenError::Unavailable);
        assert_eq!(header(&auth), None, "an expired token is never presented");
    }

    #[tokio::test]
    async fn rejects_expired_or_malformed_tokens_and_forces_refresh_on_demand() {
        let now = SystemTime::now();
        let source = Arc::new(ScriptedSource::new([
            Ok(("expired", now)),
            Ok(("has space", in_one_hour())),
            Ok(("fresh", in_one_hour())),
            Ok(("replacement", in_one_hour())),
        ]));
        let mut auth = BearerAuth::new(Arc::clone(&source) as Arc<dyn TokenSource>);
        assert_eq!(auth.ensure(now).await, Err(TokenError::InvalidToken));
        assert_eq!(auth.ensure(now).await, Err(TokenError::InvalidToken));
        auth.ensure(now).await.expect("fresh");
        auth.force_refresh(now).await.expect("replacement");
        assert_eq!(header(&auth).as_deref(), Some("Bearer replacement"));
        assert_eq!(source.requests(), [false, false, false, true]);
    }

    #[test]
    fn token_values_are_never_formatted() {
        let token = BearerToken::new("eyJhbGciOiJSUzI1NiJ9.c2VjcmV0LXBheWxvYWQ.c2lnbmF0dXJl", in_one_hour());
        let printed = format!("{token:?}");
        assert!(!printed.contains("c2VjcmV0"), "{printed}");
        let header = token.header().expect("header");
        assert!(header.is_sensitive());
        assert!(!format!("{header:?}").contains("c2VjcmV0"));
        for error in [
            TokenError::Unavailable,
            TokenError::Timeout,
            TokenError::ProviderFailed,
            TokenError::ProviderTimeout,
            TokenError::InvalidToken,
            TokenError::Rejected,
            TokenError::ShuttingDown,
            TokenError::InvalidResponse,
        ] {
            assert!(error.label().starts_with("token_"));
            assert!(!error.to_string().is_empty());
        }
    }

    fn success_frame(token: &[u8], expires_ms: i64) -> Vec<u8> {
        let mut body = vec![PROTOCOL_VERSION, 0];
        body.extend_from_slice(&expires_ms.to_le_bytes());
        body.extend_from_slice(&u32::try_from(token.len()).unwrap().to_le_bytes());
        body.extend_from_slice(token);
        let mut frame = u32::try_from(body.len()).unwrap().to_le_bytes().to_vec();
        frame.extend(body);
        frame
    }

    async fn serve_once(response: Vec<u8>, force_refresh: bool) -> (Result<BearerToken, TokenError>, Vec<u8>) {
        let (mut client, mut server) = tokio::io::duplex(MAX_FRAME * 2);
        let served = tokio::spawn(async move {
            let mut request = [0; 7];
            server.read_exact(&mut request).await.expect("request");
            server.write_all(&response).await.expect("response");
            request.to_vec()
        });
        let token = exchange(&mut client, force_refresh).await;
        (token, served.await.expect("server"))
    }

    /// Scenario: the SDK answers token requests with success, each error status and malformed frames.
    /// Guarantees: the wire format matches the SDK, the force-refresh flag is carried, and anything outside the
    /// protocol is an error rather than a token.
    #[tokio::test]
    async fn pipe_protocol_round_trips_tokens_and_error_codes() {
        let expires = SystemTime::now() + Duration::from_secs(600);
        let expires_ms = i64::try_from(expires.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
        let (token, request) = serve_once(success_frame(b"abc.DEF-_~+/==", expires_ms), true).await;
        let token = token.expect("token");
        assert_eq!(request, [3, 0, 0, 0, 1, 1, 1]);
        assert_eq!(token.value, "abc.DEF-_~+/==");
        assert_eq!(
            token.expires_at().duration_since(UNIX_EPOCH).unwrap().as_millis(),
            u128::try_from(expires_ms).unwrap()
        );
        let (_, request) = serve_once(success_frame(b"t", expires_ms), false).await;
        assert_eq!(request, [3, 0, 0, 0, 1, 1, 0]);

        for (status, expected) in [
            (1, TokenError::ProviderFailed),
            (2, TokenError::ProviderTimeout),
            (3, TokenError::InvalidToken),
            (4, TokenError::Rejected),
            (5, TokenError::ShuttingDown),
            (9, TokenError::InvalidResponse),
        ] {
            let (token, _) = serve_once(vec![2, 0, 0, 0, PROTOCOL_VERSION, status], false).await;
            assert_eq!(token.expect_err("failure status"), expected);
        }
        let mut wrong_length = success_frame(b"token", expires_ms);
        wrong_length.truncate(wrong_length.len() - 1);
        wrong_length[0] -= 1;
        let oversized = u32::try_from(MAX_FRAME + 1).unwrap().to_le_bytes().to_vec();
        let mut wrong_version = success_frame(b"token", expires_ms);
        wrong_version[4] = 2;
        for (frame, expected) in [
            (wrong_length, TokenError::InvalidResponse),
            (oversized, TokenError::InvalidResponse),
            (wrong_version, TokenError::InvalidResponse),
            (success_frame(b"bad token", expires_ms), TokenError::InvalidToken),
            (success_frame(b"", expires_ms), TokenError::InvalidToken),
            (success_frame(b"token", -1), TokenError::InvalidToken),
            (vec![2, 0, 0, 0, PROTOCOL_VERSION], TokenError::InvalidResponse),
        ] {
            let (token, _) = serve_once(frame, false).await;
            assert_eq!(token.expect_err("invalid frame"), expected);
        }
    }

    /// Scenario: a collector-side client talks to a real Windows named pipe server.
    /// Guarantees: the pipe source connects, retries a busy pipe, and maps a missing pipe to `Unavailable`.
    #[cfg(windows)]
    #[tokio::test]
    async fn sdk_pipe_source_reads_tokens_from_a_named_pipe() {
        use tokio::net::windows::named_pipe::ServerOptions;

        let name = format!(r"\\.\pipe\arrowcol-token-{}", uuid::Uuid::new_v4().simple());
        let expires = SystemTime::now() + Duration::from_secs(600);
        let expires_ms = i64::try_from(expires.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
        let mut server = ServerOptions::new()
            .first_pipe_instance(true)
            .reject_remote_clients(true)
            .create(&name)
            .expect("pipe");
        let server_name = name.clone();
        let serving = tokio::spawn(async move {
            let mut flags = Vec::new();
            for reply in [&b"first"[..], &b"second"[..]] {
                server.connect().await.expect("connect");
                // As the SDK does: keep a listening instance, answer, then wait for the client to hang up.
                let mut connected = std::mem::replace(
                    &mut server,
                    ServerOptions::new()
                        .reject_remote_clients(true)
                        .create(&server_name)
                        .expect("next instance"),
                );
                let mut request = [0; 7];
                connected.read_exact(&mut request).await.expect("request");
                flags.push(request[6]);
                connected
                    .write_all(&success_frame(reply, expires_ms))
                    .await
                    .expect("reply");
                let _ = connected.read(&mut [0; 1]).await;
            }
            flags
        });
        let source = SdkPipeTokenSource {
            pipe: name.clone(),
            timeout: Duration::from_secs(10),
        };
        let mut auth = BearerAuth::new(Arc::new(source) as Arc<dyn TokenSource>);
        auth.ensure(SystemTime::now()).await.expect("first");
        assert_eq!(header(&auth).as_deref(), Some("Bearer first"));
        auth.force_refresh(SystemTime::now()).await.expect("second");
        assert_eq!(header(&auth).as_deref(), Some("Bearer second"));
        assert_eq!(serving.await.expect("server"), [0, FORCE_REFRESH]);

        let gone = SdkPipeTokenSource {
            pipe: format!(r"\\.\pipe\arrowcol-token-{}", uuid::Uuid::new_v4().simple()),
            timeout: Duration::from_secs(1),
        };
        assert_eq!(gone.token(false).await.expect_err("no pipe"), TokenError::Unavailable);
    }
}
