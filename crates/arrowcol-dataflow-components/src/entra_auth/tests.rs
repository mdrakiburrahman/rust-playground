use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, anyhow};
use arrow_flight::{
    FlightData, FlightDescriptor,
    sql::{CommandStatementUpdate, ProstMessageExt},
};
use arrowcol_catalog::MemoryCatalogStore;
use arrowcol_flight::{
    ArrowColFlightService, BatchAdmission, PutResultEmitter, RuntimeLimits, StreamContext, StreamLifecycle,
};
use arrowcol_protocol::ImplementationPool;
use axum::{Router, body::Bytes, extract::State, http::StatusCode, routing::post};
use futures::stream;
use prost::Message;
use tonic::{Request, metadata::MetadataMap};

use super::*;

#[derive(Clone)]
struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    delay: Duration,
    calls: Arc<AtomicUsize>,
}

struct SidecarServer {
    endpoint: String,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    calls: Arc<AtomicUsize>,
}

impl SidecarServer {
    async fn start(status: StatusCode, caller: Option<&str>, delay: Duration) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let mut headers = HeaderMap::new();
        if let Some(caller) = caller {
            headers.insert("validated-caller", HeaderValue::from_str(caller)?);
        }
        headers.insert("validated-issuer", HeaderValue::from_static("https://issuer.example"));
        headers.insert(
            "error-description",
            HeaderValue::from_static("private-upstream-diagnostic"),
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let router = Router::new().route("/validate", post(validate)).with_state(Reply {
            status,
            headers,
            delay,
            calls: Arc::clone(&calls),
        });
        let task = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self {
            endpoint: format!("http://{address}/validate"),
            task,
            calls,
        })
    }
}

impl Drop for SidecarServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn validate(
    State(reply): State<Reply>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, HeaderMap, &'static str) {
    reply.calls.fetch_add(1, Ordering::SeqCst);
    assert!(body.is_empty());
    assert!(
        headers["authorization"]
            .to_str()
            .is_ok_and(|value| value.starts_with("Bearer "))
    );
    assert_eq!(headers["original-method"], "POST");
    assert_eq!(headers["original-uri"], "/arrow.flight.protocol.FlightService/DoPut");
    assert_eq!(headers["request-caller"], "1");
    assert_eq!(headers["request-issuer"], "1");
    assert!(!headers.contains_key("x-forwarded-for"));
    tokio::time::sleep(reply.delay).await;
    (reply.status, reply.headers, "not a claims document")
}

fn config(endpoint: &str) -> serde_json::Value {
    serde_json::json!({
        "sidecar": {
            "endpoint":endpoint, "timeout":"500ms", "authorization_header":"Authorization",
            "request_headers":{"Original-Method":"POST","Original-Uri":"/arrow.flight.protocol.FlightService/DoPut"},
            "invalid_token_statuses":[401,403]
        },
        "claims":{
            "caller":{"request_header":"Request-Caller","response_header":"Validated-Caller"},
            "issuer":{"request_header":"Request-Issuer","response_header":"Validated-Issuer"}
        },
        "identity":{"subject":"caller","issuer":"issuer"},
        "policy":{"version":1,"required":["caller","issuer"],"allow":{"eq":{"field":"caller","value":"sender-a"}}}
    })
}

fn authenticator(value: &serde_json::Value) -> Result<CapabilityAuthenticator> {
    Ok(CapabilityAuthenticator {
        authorizer: Arc::new(EntraAuthorizer::new("test-auth".into(), parse_config(value)?)?),
    })
}

fn token(exp: u64) -> String {
    let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp},"caller":"untrusted-decoded-caller"}}"#));
    format!("e30.{payload}.synthetic-signature")
}

fn valid_token() -> String {
    token(4_102_444_800)
}

fn metadata(token: &str) -> Result<MetadataMap> {
    let mut metadata = MetadataMap::new();
    metadata.insert("authorization", format!("Bearer {token}").parse()?);
    Ok(metadata)
}

#[tokio::test]
async fn validated_headers_not_decoded_claims_determine_identity() -> Result<()> {
    let server = SidecarServer::start(StatusCode::OK, Some("sender-a"), Duration::ZERO).await?;
    let auth = authenticator(&config(&server.endpoint))?;
    let context = auth.authenticate_metadata(&metadata(&valid_token())?).await?;
    assert_eq!(context.principal().subject().as_str(), "sender-a");
    assert_eq!(context.principal().issuer().as_str(), "https://issuer.example");
    assert_eq!(context.method(), AuthMethod::BearerToken);
    assert!(context.expires_at_unix_ms().is_some());
    assert_eq!(server.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn identity_can_use_a_validated_derived_field_and_policy_file() -> Result<()> {
    let server = SidecarServer::start(StatusCode::OK, Some("sender-a"), Duration::ZERO).await?;
    let mut value = config(&server.endpoint);
    value["identity"]["subject"] = serde_json::json!("selected");
    value["policy"]["derived"] = serde_json::json!([
        {"name":"selected","value":{"first_nonempty":["caller","issuer"]}}
    ]);
    let mut file = tempfile::NamedTempFile::new()?;
    std::io::Write::write_all(&mut file, serde_yaml::to_string(&value["policy"])?.as_bytes())?;
    value
        .as_object_mut()
        .ok_or_else(|| anyhow!("test configuration"))?
        .remove("policy");
    value["policy_file"] = serde_json::json!(file.path());
    let context = authenticator(&value)?
        .authenticate_metadata(&metadata(&valid_token())?)
        .await?;
    assert_eq!(context.principal().subject().as_str(), "sender-a");
    value["identity"]["subject"] = serde_json::json!("undeclared");
    assert!(parse_config(&value).is_err());
    Ok(())
}

#[tokio::test]
async fn missing_duplicate_and_expired_credentials_are_unauthenticated() -> Result<()> {
    let server = SidecarServer::start(StatusCode::OK, Some("sender-a"), Duration::ZERO).await?;
    let auth = authenticator(&config(&server.endpoint))?;
    let mut duplicate = metadata(&valid_token())?;
    duplicate.append("authorization", "Bearer another".parse()?);
    for input in [MetadataMap::new(), duplicate] {
        let error = auth
            .authenticate_metadata(&input)
            .await
            .err()
            .ok_or_else(|| anyhow!("invalid credential admitted"))?;
        assert_eq!(error.grpc_code(), Code::Unauthenticated);
    }
    assert_eq!(server.calls.load(Ordering::SeqCst), 0);
    for token in [token(1), "not-a-jwt".to_owned()] {
        let error = auth
            .authenticate_metadata(&metadata(&token)?)
            .await
            .err()
            .ok_or_else(|| anyhow!("expired credential admitted"))?;
        assert_eq!(error.grpc_code(), Code::Unauthenticated);
    }
    assert_eq!(server.calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn wrong_missing_claims_and_dependency_failures_have_safe_distinct_statuses() -> Result<()> {
    for (status, caller, delay, expected) in [
        (
            StatusCode::BAD_REQUEST,
            Some("sender-a"),
            Duration::ZERO,
            Code::Unavailable,
        ),
        (StatusCode::OK, Some("sender-b"), Duration::ZERO, Code::PermissionDenied),
        (StatusCode::OK, None, Duration::ZERO, Code::PermissionDenied),
        (
            StatusCode::UNAUTHORIZED,
            Some("sender-a"),
            Duration::ZERO,
            Code::Unauthenticated,
        ),
        (
            StatusCode::FORBIDDEN,
            Some("sender-a"),
            Duration::ZERO,
            Code::Unauthenticated,
        ),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("sender-a"),
            Duration::ZERO,
            Code::Unavailable,
        ),
        (
            StatusCode::NO_CONTENT,
            Some("sender-a"),
            Duration::ZERO,
            Code::Unavailable,
        ),
        (StatusCode::FOUND, Some("sender-a"), Duration::ZERO, Code::Unavailable),
        (
            StatusCode::OK,
            Some("sender-a"),
            Duration::from_secs(2),
            Code::Unavailable,
        ),
    ] {
        let server = SidecarServer::start(status, caller, delay).await?;
        let error = authenticator(&config(&server.endpoint))?
            .authenticate_metadata(&metadata(&valid_token())?)
            .await
            .err()
            .ok_or_else(|| anyhow!("request unexpectedly admitted"))?;
        assert_eq!(error.grpc_code(), expected);
        assert!(!error.public_message().contains("private-upstream-diagnostic"));
        assert_eq!(server.calls.load(Ordering::SeqCst), 1);
    }
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/validate", socket.local_addr()?);
    drop(socket);
    let error = authenticator(&config(&endpoint))?
        .authenticate_metadata(&metadata(&valid_token())?)
        .await
        .err()
        .ok_or_else(|| anyhow!("unavailable sidecar admitted request"))?;
    assert_eq!(error.grpc_code(), Code::Unavailable);
    Ok(())
}

struct RejectAdmission(Arc<AtomicUsize>);

#[async_trait]
impl BatchAdmission for RejectAdmission {
    async fn begin(&self, _: StreamContext, _: Arc<dyn PutResultEmitter>) -> RuntimeResult<Box<dyn StreamLifecycle>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(RuntimeError::internal())
    }
}

#[tokio::test]
async fn both_ddl_and_ingest_are_rejected_before_body_polling_or_admission() -> Result<()> {
    let server = SidecarServer::start(StatusCode::OK, Some("sender-b"), Duration::ZERO).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let service = ArrowColFlightService::new(
        ImplementationPool::Dataflow,
        Arc::new(MemoryCatalogStore::new()),
        Arc::new(authenticator(&config(&server.endpoint))?),
        Arc::new(RejectAdmission(Arc::clone(&calls))),
        RuntimeLimits::default(),
    )?;
    let ddl = FlightData {
        flight_descriptor: Some(FlightDescriptor::new_cmd(
            CommandStatementUpdate {
                query: "CREATE SCHEMA demo".to_owned(),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec(),
        )),
        ..Default::default()
    };
    for message in [ddl, FlightData::default()] {
        let polled = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&polled);
        let mut request = Request::new(stream::once(async move {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(message)
        }));
        *request.metadata_mut() = metadata(&valid_token())?;
        let status = service
            .handle_do_put(request)
            .await
            .err()
            .ok_or_else(|| anyhow!("admitted body"))?;
        assert_eq!(status.code(), Code::PermissionDenied);
        assert_eq!(polled.load(Ordering::SeqCst), 0);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn invalid_mapping_and_unbounded_settings_are_startup_errors() {
    for (key, value) in [
        ("timeout", serde_json::json!("0s")),
        ("endpoint", serde_json::json!("http://validator.example/validate")),
        (
            "endpoint",
            serde_json::json!("https://user:password@example.com/validate"),
        ),
        ("invalid_token_statuses", serde_json::json!([500])),
        ("request_headers", serde_json::json!({"authorization":"do-not-reflect"})),
    ] {
        let mut value_config = config("http://127.0.0.1/validate");
        value_config["sidecar"][key] = value;
        assert!(parse_config(&value_config).is_err());
    }
    let mut missing = config("http://127.0.0.1/validate");
    missing["policy"] = serde_json::Value::Null;
    assert!(parse_config(&missing).is_err());
}
