#![allow(clippy::expect_used)]

use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use arrow_array::Int64Array;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightInfo, HandshakeRequest, HandshakeResponse, PollInfo, SchemaResult,
    Ticket,
};
use arrow_schema::{DataType, Field, Schema};
use futures::Stream;
use otel_arrow_dfe_engine::capability::auth::BearerToken;
use otel_arrow_dfe_engine::capability::auth::bearer_token_provider::{
    BearerTokenProvider as BearerTokenCapability, TokenStream,
};
use otel_arrow_dfe_engine::capability::{CapabilityError, CapabilityErrorSource};
use serde_json::json;
use tokio_stream::wrappers::TcpListenerStream;

use super::*;

struct Tokens {
    values: RefCell<VecDeque<BearerToken>>,
    calls: Arc<AtomicUsize>,
    fail: bool,
    delay: Duration,
    retry_delay: Option<Duration>,
}

#[async_trait(?Send)]
impl BearerTokenProvider for Tokens {
    async fn get_token(&self) -> Result<BearerToken, CapabilityError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(if call == 0 {
            self.delay
        } else {
            self.retry_delay.unwrap_or(self.delay)
        })
        .await;
        if self.fail {
            return Err(CapabilityErrorSource::<BearerTokenCapability>::new("synthetic".into())
                .error("synthetic-provider-detail-must-not-escape"));
        }
        let mut values = self.values.borrow_mut();
        Ok(if values.len() > 1 {
            values.pop_front().expect("token")
        } else {
            values.front().expect("token").clone()
        })
    }

    fn token_stream(&self) -> TokenStream {
        Box::pin(stream::empty())
    }
}

fn tokens(values: &[&str]) -> (Box<Tokens>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    (
        Box::new(Tokens {
            values: RefCell::new(
                values
                    .iter()
                    .map(|value| BearerToken::without_expiry((*value).to_owned()))
                    .collect(),
            ),
            calls: Arc::clone(&calls),
            fail: false,
            delay: Duration::ZERO,
            retry_delay: None,
        }),
        calls,
    )
}

#[derive(Clone, Copy)]
enum Behavior {
    Accept,
    Reject(Code, usize),
    StreamError { admitted: bool },
    InvalidAck,
}

struct State {
    behavior: Behavior,
    calls: AtomicUsize,
    admitted: AtomicUsize,
    headers: Mutex<Vec<String>>,
}

type Reply<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl FlightService for State {
    type HandshakeStream = Reply<HandshakeResponse>;
    type ListFlightsStream = Reply<FlightInfo>;
    type DoGetStream = Reply<FlightData>;
    type DoPutStream = Reply<PutResult>;
    type DoExchangeStream = Reply<FlightData>;
    type DoActionStream = Reply<arrow_flight::Result>;
    type ListActionsStream = Reply<ActionType>;

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_flights(&self, _: Request<Criteria>) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_flight_info(&self, _: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn poll_flight_info(&self, _: Request<FlightDescriptor>) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_schema(&self, _: Request<FlightDescriptor>) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn do_get(&self, _: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn do_exchange(&self, _: Request<Streaming<FlightData>>) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn do_action(&self, _: Request<Action>) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_actions(&self, _: Request<Empty>) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn do_put(&self, request: Request<Streaming<FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.headers.lock().expect("headers").push(
            request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned(),
        );
        if let Behavior::Reject(code, count) = self.behavior
            && call < count
        {
            return Err(Status::new(code, "synthetic-status-detail-must-not-escape"));
        }
        let fingerprint = request
            .metadata()
            .get("x-arrowcol-schema-fingerprint")
            .expect("fingerprint")
            .to_str()
            .expect("ASCII")
            .to_owned();
        let batches: Vec<RecordBatch> =
            FlightRecordBatchStream::new_from_flight_data(request.into_inner().map_err(FlightError::from))
                .try_collect()
                .await
                .map_err(|_| Status::invalid_argument("invalid test batch"))?;
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let admission = PutResult {
            app_metadata: serde_json::to_vec(&json!({
                "kind": "best_effort_admission", "wire_version": 1, "protocol_version": 1,
                "delivery_guarantee": "best_effort", "source_schema_version": 1, "target_schema_version": 1,
                "schema_fingerprint": fingerprint,
                "summary": { "rows": rows, "batches": batches.len(), "bytes": rows * 8 }
            }))
            .expect("JSON")
            .into(),
        };
        let replies = match self.behavior {
            Behavior::StreamError { admitted } => {
                let first = if admitted {
                    self.admitted.fetch_add(1, Ordering::SeqCst);
                    admission
                } else {
                    PutResult {
                        app_metadata: br#"{"kind":"progress","wire_version":1,"protocol_version":1}"#.to_vec().into(),
                    }
                };
                vec![
                    Ok(first),
                    Err(Status::unauthenticated("synthetic-stream-detail-must-not-escape")),
                ]
            }
            Behavior::InvalidAck => vec![Ok(PutResult {
                app_metadata: b"not-an-ack".to_vec().into(),
            })],
            _ => {
                self.admitted.fetch_add(1, Ordering::SeqCst);
                vec![Ok(admission)]
            }
        };
        Ok(Response::new(Box::pin(stream::iter(replies))))
    }
}

struct Server {
    endpoint: String,
    state: Arc<State>,
    task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn server(behavior: Behavior) -> Result<Server> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let state = Arc::new(State {
        behavior,
        calls: AtomicUsize::new(0),
        admitted: AtomicUsize::new(0),
        headers: Mutex::new(Vec::new()),
    });
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::from_arc(Arc::clone(&state)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    Ok(Server { endpoint, state, task })
}

fn config(endpoint: &str) -> FlightExporterConfig {
    serde_json::from_value(json!({
        "endpoint": endpoint,
        "timeout": "2s",
        "registration": "shared_catalog",
        "auth": { "mode": "bearer", "allow_insecure_loopback": true }
    }))
    .expect("config")
}

fn batch() -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?)
}

fn table() -> TableIdentity {
    TableIdentity::new(
        "demo".parse().expect("catalog"),
        "public".parse().expect("schema"),
        "events".parse().expect("table"),
    )
}

#[tokio::test]
async fn sender_auth_reads_current_token_and_retries_only_a_changed_credential() -> Result<()> {
    let server = server(Behavior::Reject(Code::Unauthenticated, 1)).await?;
    let (provider, calls) = tokens(&["synthetic-old", "synthetic-new", "synthetic-next"]);
    let exporter =
        ArrowFlightExporter::with_token_provider(&config(&server.endpoint), provider).map_err(anyhow::Error::msg)?;
    for _ in 0..2 {
        exporter
            .send_batch(&table(), SchemaVersion::FIRST, batch()?)
            .await
            .map_err(anyhow::Error::msg)?;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(server.state.calls.load(Ordering::SeqCst), 3);
    assert_eq!(server.state.admitted.load(Ordering::SeqCst), 2);
    assert_eq!(
        *server.state.headers.lock().expect("headers"),
        ["Bearer synthetic-old", "Bearer synthetic-new", "Bearer synthetic-next",]
    );
    Ok(())
}

#[tokio::test]
async fn sender_auth_does_not_resend_an_identical_rejected_credential() -> Result<()> {
    for changed_expiry in [false, true] {
        let server = server(Behavior::Reject(Code::Unauthenticated, 1)).await?;
        let (provider, calls) = tokens(&["synthetic-same", "synthetic-same"]);
        if changed_expiry {
            provider.values.borrow_mut()[1] =
                BearerToken::from_relative_expiry("synthetic-same".to_owned(), Duration::from_secs(600));
        }
        let exporter = ArrowFlightExporter::with_token_provider(&config(&server.endpoint), provider)
            .map_err(anyhow::Error::msg)?;
        let mut client = FlightServiceClient::new(exporter.endpoint.connect_lazy());
        let error = exporter
            .put(&mut client, &table(), SchemaVersion::FIRST, batch()?)
            .await
            .expect_err("unchanged credential");
        assert_eq!(error.code, Some(Code::Unauthenticated));
        assert!(matches!(&error.failure, ExportFailure::Permanent(_)));
        assert_eq!(error.to_string(), "downstream Flight Unauthenticated");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(server.state.calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.state.admitted.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn sender_auth_reacquisition_shares_the_original_request_budget() -> Result<()> {
    let server = server(Behavior::Reject(Code::Unauthenticated, 1)).await?;
    let (mut provider, calls) = tokens(&["synthetic-old", "synthetic-new"]);
    provider.delay = Duration::from_millis(600);
    provider.retry_delay = Some(Duration::from_millis(600));
    let mut config = config(&server.endpoint);
    config.timeout = Duration::from_secs(1);
    let exporter = ArrowFlightExporter::with_token_provider(&config, provider).map_err(anyhow::Error::msg)?;
    let mut client = FlightServiceClient::new(exporter.endpoint.connect_lazy());
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        exporter.put(&mut client, &table(), SchemaVersion::FIRST, batch()?),
    )
    .await?
    .expect_err("replacement cannot outlive the original budget");
    assert_eq!(error.code, Some(Code::Unauthenticated));
    assert!(matches!(&error.failure, ExportFailure::Permanent(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.admitted.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn sender_auth_never_retries_authz_transport_or_ambiguous_stream_failures() -> Result<()> {
    for (behavior, expected_calls) in [
        (Behavior::Reject(Code::Unauthenticated, usize::MAX), 2),
        (Behavior::Reject(Code::PermissionDenied, usize::MAX), 1),
        (Behavior::Reject(Code::Unavailable, usize::MAX), 1),
        (Behavior::StreamError { admitted: false }, 1),
        (Behavior::StreamError { admitted: true }, 1),
        (Behavior::InvalidAck, 1),
    ] {
        let server = server(behavior).await?;
        let (provider, calls) = tokens(&["synthetic-token", "synthetic-replacement"]);
        let exporter = ArrowFlightExporter::with_token_provider(&config(&server.endpoint), provider)
            .map_err(anyhow::Error::msg)?;
        let error = exporter
            .send_batch(&table(), SchemaVersion::FIRST, batch()?)
            .await
            .expect_err("failure");
        assert!(!error.contains("must-not-escape"), "{error}");
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
        assert_eq!(server.state.calls.load(Ordering::SeqCst), expected_calls);
        if matches!(behavior, Behavior::StreamError { admitted: true }) {
            assert_eq!(server.state.admitted.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn sender_auth_attaches_to_ddl_and_does_not_retry_permission_denied() -> Result<()> {
    let server = server(Behavior::Reject(Code::PermissionDenied, usize::MAX)).await?;
    let (provider, calls) = tokens(&["synthetic-ddl"]);
    let exporter =
        ArrowFlightExporter::with_token_provider(&config(&server.endpoint), provider).map_err(anyhow::Error::msg)?;
    let mut client = FlightServiceClient::new(exporter.endpoint.connect_lazy());
    exporter
        .register(
            &mut client,
            &table(),
            "CREATE TABLE demo.public.events (id BIGINT NOT NULL) USING DELTA",
            fingerprint_schema(batch()?.schema().as_ref()),
        )
        .await
        .expect_err("denied");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(*server.state.headers.lock().expect("headers"), ["Bearer synthetic-ddl"]);
    Ok(())
}

#[tokio::test]
async fn sender_auth_fails_closed_before_sending_invalid_expiring_or_unavailable_tokens() -> Result<()> {
    for scenario in ["expired", "near-expiry", "malformed", "oversized", "failure", "timeout"] {
        let server = server(Behavior::Accept).await?;
        let (mut provider, _) = tokens(&["synthetic-token"]);
        match scenario {
            "expired" => {
                provider.values.borrow_mut()[0] =
                    BearerToken::with_expiry("synthetic-token".to_owned(), Some(Instant::now()))
            }
            "near-expiry" => {
                provider.values.borrow_mut()[0] =
                    BearerToken::from_relative_expiry("synthetic-token".to_owned(), Duration::from_secs(31))
            }
            "malformed" => {
                provider.values.borrow_mut()[0] = BearerToken::without_expiry("synthetic\ninjected".to_owned())
            }
            "oversized" => provider.values.borrow_mut()[0] = BearerToken::without_expiry("a".repeat(16 * 1024 + 1)),
            "failure" => provider.fail = true,
            "timeout" => provider.delay = Duration::from_secs(30),
            _ => unreachable!(),
        }
        let mut config = config(&server.endpoint);
        if scenario == "timeout" {
            config.timeout = Duration::from_millis(10);
        }
        let exporter = ArrowFlightExporter::with_token_provider(&config, provider).map_err(anyhow::Error::msg)?;
        let error = exporter
            .send_batch(&table(), SchemaVersion::FIRST, batch()?)
            .await
            .expect_err("token rejected");
        assert!(!error.contains("synthetic"), "{error}");
        assert_eq!(server.state.calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn sender_auth_marks_credentials_sensitive_and_preserves_unauthenticated_compatibility() -> Result<()> {
    let (provider, _) = tokens(&["synthetic-token"]);
    let auth = SenderAuth::new(provider);
    let mut request = Request::new(());
    auth.attach(&mut request, Duration::from_secs(2))
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    assert!(
        request
            .metadata()
            .get("authorization")
            .expect("authorization")
            .is_sensitive()
    );
    let server = server(Behavior::Accept).await?;
    let mut config = config(&server.endpoint);
    config.auth = None;
    let exporter = ArrowFlightExporter::new(&config, &Capabilities::empty()).map_err(anyhow::Error::msg)?;
    exporter
        .send_batch(&table(), SchemaVersion::FIRST, batch()?)
        .await
        .map_err(anyhow::Error::msg)?;
    assert_eq!(*server.state.headers.lock().expect("headers"), [""]);
    Ok(())
}

#[test]
fn sender_auth_validates_transport_and_required_capability() {
    for endpoint in [
        "http://example.test:4319",
        "http://localhost:4319",
        "http://192.0.2.1:4319",
    ] {
        assert!(config(endpoint).endpoint().is_err());
    }
    for endpoint in ["http://127.0.0.1:4319", "http://[::1]:4319"] {
        assert!(config(endpoint).endpoint().is_ok());
    }
    let secure: FlightExporterConfig = serde_json::from_value(json!({
        "endpoint": "http://127.0.0.1:4319", "auth": { "mode": "bearer" }
    }))
    .expect("config");
    assert!(secure.endpoint().is_err());
    assert!(ArrowFlightExporter::new(&config("http://127.0.0.1:4319"), &Capabilities::empty()).is_err());
    assert!(
        serde_json::from_value::<FlightExporterConfig>(json!({
            "endpoint": "https://example.test", "auth": { "mode": "bearer", "token": "synthetic" }
        }))
        .is_err()
    );
}
