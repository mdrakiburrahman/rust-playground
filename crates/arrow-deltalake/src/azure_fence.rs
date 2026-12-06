//! Checkpoint control-container authority. Container metadata survives a
//! zero-blob sandbox reset and carries the versioned reset state and the
//! publisher registry.
//!
//! `Set Container Metadata` ignores `If-Match`, so every cooperative writer
//! serializes metadata replacement with a short owned container lease: acquire
//! a fresh 15 s lease, re-read and compare content under it, replace ALL
//! metadata with `x-ms-lease-id`, then release. A late write after the lease
//! expired or was lost fails with 412. Writers that omit the lease id can still
//! clobber metadata and must not exist. Leases serialize transitions only;
//! registry membership never expires.

use crate::publisher::{CasOutcome, ControlMetadata, MetadataSnapshot};
#[cfg(test)]
use crate::publisher::{Registry, ResetState};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use object_store::azure::{AzureCredential, AzureCredentialProvider};
use reqwest::{Method, StatusCode};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

const API_VERSION: &str = "2023-11-03";
const LEASE_SECONDS: &str = "15";
const META_PREFIX: &str = "x-ms-meta-";

fn sandbox_ownership(subscription: &str, stamp: Option<&str>) -> Result<String> {
    normalized_subscription(subscription)?;
    let raw = stamp.unwrap_or("1");
    let value = raw
        .parse::<u64>()
        .context("AZURE_STAMP must be a positive integer no greater than 999999 (Kusto cluster name limit)")?;
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) || !(1..=999_999).contains(&value) {
        bail!("AZURE_STAMP must be a positive integer no greater than 999999 (Kusto cluster name limit)");
    }
    Ok(format!("stamp-{value}"))
}

/// Lease-serialized metadata transactions on the checkpoint control container.
pub(crate) struct AzureControlContainer {
    transport: ControlTransport,
    endpoint: String,
    sandbox_id: String,
}

enum ControlTransport {
    Direct {
        credentials: AzureCredentialProvider,
        client: reqwest::Client,
    },
    Bridge(Arc<crate::qap_http::StorageBridge>),
}

struct ControlResponse {
    status: StatusCode,
    headers: reqwest::header::HeaderMap,
}

impl ControlResponse {
    fn status(&self) -> StatusCode {
        self.status
    }

    fn headers(&self) -> &reqwest::header::HeaderMap {
        &self.headers
    }
}

impl fmt::Debug for AzureControlContainer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AzureControlContainer")
            .field("endpoint", &self.endpoint)
            .field("sandbox_id", &self.sandbox_id)
            .finish_non_exhaustive()
    }
}

enum Exchange {
    Response(ControlResponse),
    /// Definitely never reached the service.
    NotSent(String),
    /// Possibly reached the service without a response.
    Ambiguous(String),
}

fn valid_metadata(metadata: &BTreeMap<String, String>) -> std::result::Result<(), String> {
    for (name, value) in metadata {
        let identifier = name.bytes().next().is_some_and(|byte| !byte.is_ascii_digit())
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
        let printable = value.bytes().all(|byte| (0x20..0x7f).contains(&byte)) && value.trim() == value;
        if !identifier || !printable {
            return Err(format!("metadata {name} cannot round-trip as a lowercase ASCII header"));
        }
    }
    Ok(())
}

fn sandbox_identity(subscription: &str, group: Option<&str>) -> Result<String> {
    const GROUP: &str = "rust-playground-schema-evo";
    const GROUP_PREFIX: &str = "rust-playground-schema-evo-";
    let group = group.context("Schema-evolution mode requires a dedicated resource group")?;
    let valid_group = group == GROUP
        || group.strip_prefix(GROUP_PREFIX).is_some_and(|suffix| {
            let bytes = suffix.as_bytes();
            let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
            group.len() <= 90
                && bytes.first().is_some_and(|byte| alphanumeric(*byte))
                && bytes.last().is_some_and(|byte| alphanumeric(*byte))
                && bytes.iter().all(|byte| alphanumeric(*byte) || *byte == b'-')
        });
    if !valid_group {
        bail!("Schema-evolution mode requires a dedicated rust-playground-schema-evo resource group");
    }
    let subscription = normalized_subscription(subscription)?;
    let digest = format!("{:x}", Sha256::digest(format!("{subscription}:{group}")));
    Ok(digest[..12].to_owned())
}

fn normalized_subscription(subscription: &str) -> Result<String> {
    let subscription = if subscription
        .get(..9)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("urn:uuid:"))
    {
        &subscription[9..]
    } else {
        subscription
    };
    let subscription = subscription.strip_prefix('{').unwrap_or(subscription);
    let subscription = subscription.strip_suffix('}').unwrap_or(subscription);
    let raw = subscription.replace('-', "");
    if raw.len() != 32 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        bail!("Azure sandbox ownership requires a subscription UUID");
    }
    Ok(uuid::Uuid::parse_str(&raw)
        .context("Azure sandbox ownership requires a subscription UUID")?
        .hyphenated()
        .to_string())
}

fn configured_ownership(
    subscription: &str,
    account: &str,
    mode: Option<&str>,
    group: Option<&str>,
    stamp: Option<&str>,
) -> Result<String> {
    let sandbox = match mode.unwrap_or("stamped") {
        "stamped" => {
            if group.is_some_and(|value| value != "arrow-collector-rg") {
                bail!("Stamped Azure ownership requires arrow-collector-rg");
            }
            let sandbox = sandbox_ownership(subscription, stamp)?;
            let number = sandbox.strip_prefix("stamp-").context("Invalid stamped identity")?;
            if account != format!("arrowcollector{number}") {
                bail!("Azure account does not match the stamped ownership identity");
            }
            sandbox
        }
        "schema-evolution" => {
            if stamp.is_some() {
                bail!("Schema-evolution mode rejects AZURE_STAMP");
            }
            let sandbox = sandbox_identity(subscription, group)?;
            if account != format!("arrowcol{sandbox}") {
                bail!("Azure account does not match the isolated ownership identity");
            }
            sandbox
        }
        _ => bail!("Azure mode must be stamped, schema-evolution or deployment"),
    };
    Ok(sandbox)
}

/// Authority owned by a long-lived deployment rather than a disposable sandbox.
#[derive(Clone, Copy)]
struct Deployment<'a> {
    subscription: &'a str,
    group: Option<&'a str>,
    stamp: Option<&'a str>,
    storage_account: Option<&'a str>,
    control_container: Option<&'a str>,
    workload_identity: bool,
}

/// Binds subscription, resource group, account and control container, as written
/// into the control container's `sandboxid` metadata by the deployment.
fn deployment_ownership(deployment: &Deployment<'_>, account: &str) -> Result<String> {
    if deployment.stamp.is_some() {
        bail!("Deployment mode rejects AZURE_STAMP");
    }
    if !deployment.workload_identity {
        bail!("Deployment mode requires AZURE_CLIENT_ID, AZURE_TENANT_ID and AZURE_FEDERATED_TOKEN_FILE");
    }
    let subscription = normalized_subscription(deployment.subscription)?;
    let group = deployment
        .group
        .context("Deployment mode requires AZURE_RESOURCE_GROUP")?
        .to_ascii_lowercase();
    if !(1..=90).contains(&group.len())
        || group.ends_with('.')
        || !group
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'(' | b')'))
    {
        bail!("Deployment mode requires a valid AZURE_RESOURCE_GROUP");
    }
    if deployment.storage_account != Some(account)
        || !(3..=24).contains(&account.len())
        || !account
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    {
        bail!("Deployment mode requires AZURE_STORAGE_ACCOUNT to name the table storage account");
    }
    let container = deployment
        .control_container
        .context("Deployment mode requires AZURE_STORAGE_CHECKPOINT_CONTAINER")?;
    Ok(format!("deployment/{subscription}/{group}/{account}/{container}"))
}

fn optional_env(key: &str) -> Result<Option<String>> {
    match std::env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error).with_context(|| format!("{key} must be valid UTF-8")),
    }
}

impl AzureControlContainer {
    pub(crate) fn new(account: &str, credentials: AzureCredentialProvider) -> Result<Self> {
        let configured_container = optional_env("AZURE_STORAGE_CHECKPOINT_CONTAINER")?;
        let container = configured_container.clone().unwrap_or_else(|| "checkpoints".into());
        if account.is_empty()
            || !account.bytes().all(|byte| byte.is_ascii_alphanumeric())
            || container.is_empty()
            || !container
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            bail!("invalid Azure control container configuration");
        }
        let subscription =
            std::env::var("AZURE_SUBSCRIPTION_ID").context("Azure sandbox ownership configuration missing")?;
        let mode = optional_env("ARROWCOL_AZURE_MODE")?;
        let group = optional_env("AZURE_RESOURCE_GROUP")?;
        let stamp = optional_env("AZURE_STAMP")?;
        if mode.as_deref() == Some("schema-evolution")
            && std::env::vars_os().any(|(key, _)| {
                let key = key.to_string_lossy();
                [
                    "AZURE_AKS_",
                    "AZURE_KUBERNETES_",
                    "AZURE_CONTAINER_REGISTRY_",
                    "AZURE_UAMI_",
                ]
                .iter()
                .any(|prefix| key.starts_with(prefix))
                    || ["AZURE_CLIENT_ID", "AZURE_TENANT_ID", "AZURE_FEDERATED_TOKEN_FILE"].contains(&key.as_ref())
            })
        {
            bail!("Schema-evolution mode rejects AKS, ACR and workload identity configuration");
        }
        let sandbox_id = if mode.as_deref() == Some("deployment") {
            let workload_identity = ["AZURE_CLIENT_ID", "AZURE_TENANT_ID", "AZURE_FEDERATED_TOKEN_FILE"]
                .into_iter()
                .map(optional_env)
                .collect::<Result<Vec<_>>>()?
                .iter()
                .all(|value| value.as_deref().is_some_and(|value| !value.is_empty()));
            let storage_account = optional_env("AZURE_STORAGE_ACCOUNT")?;
            deployment_ownership(
                &Deployment {
                    subscription: &subscription,
                    group: group.as_deref(),
                    stamp: stamp.as_deref(),
                    storage_account: storage_account.as_deref(),
                    control_container: configured_container.as_deref(),
                    workload_identity,
                },
                account,
            )?
        } else {
            configured_ownership(
                &subscription,
                account,
                mode.as_deref(),
                group.as_deref(),
                stamp.as_deref(),
            )?
        };
        Self::with_endpoint(
            format!("https://{account}.blob.core.windows.net/{container}"),
            sandbox_id,
            credentials,
        )
    }

    /// Single-attempt client: reqwest never retries, and no write is replayed.
    pub(crate) fn with_endpoint(
        endpoint: String,
        sandbox_id: String,
        credentials: AzureCredentialProvider,
    ) -> Result<Self> {
        Ok(Self {
            transport: ControlTransport::Direct {
                credentials,
                client: reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?,
            },
            endpoint,
            sandbox_id,
        })
    }

    pub(crate) fn bridged(bridge: Arc<crate::qap_http::StorageBridge>) -> Self {
        Self {
            endpoint: bridge.authority().control_container_url.clone(),
            sandbox_id: bridge.authority().sandbox_id.clone(),
            transport: ControlTransport::Bridge(bridge),
        }
    }

    pub(crate) fn sandbox_id(&self) -> &str {
        &self.sandbox_id
    }

    async fn send(&self, method: Method, query: &str, headers: &[(String, String)]) -> Exchange {
        if let ControlTransport::Bridge(bridge) = &self.transport {
            let mut request = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::empty());
            *request.method_mut() = method;
            let Ok(uri) = format!("{}?{query}", self.endpoint).parse() else {
                return Exchange::NotSent("invalid Azure control request".into());
            };
            *request.uri_mut() = uri;
            let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            for (name, value) in headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .chain([("x-ms-version", API_VERSION), ("x-ms-date", date.as_str())])
            {
                let (Ok(name), Ok(value)) = (
                    reqwest::header::HeaderName::from_bytes(name.as_bytes()),
                    reqwest::header::HeaderValue::from_str(value),
                ) else {
                    return Exchange::NotSent("invalid Azure control header".into());
                };
                request.headers_mut().append(name, value);
            }
            if request.method() == Method::PUT {
                request.headers_mut().insert(
                    reqwest::header::CONTENT_LENGTH,
                    reqwest::header::HeaderValue::from_static("0"),
                );
            }
            return match bridge.exchange(request, "control").await {
                crate::qap_http::StorageBridgeOutcome::Response(response) => Exchange::Response(ControlResponse {
                    status: response.status(),
                    headers: response.headers().clone(),
                }),
                crate::qap_http::StorageBridgeOutcome::NotSent(code) => {
                    Exchange::NotSent(format!("storage bridge {code}"))
                }
                crate::qap_http::StorageBridgeOutcome::Unknown(code) => {
                    Exchange::Ambiguous(format!("storage bridge {code}"))
                }
            };
        }
        let ControlTransport::Direct { credentials, client } = &self.transport else {
            return Exchange::NotSent("invalid Azure control transport".into());
        };
        let token = match credentials.get_credential().await {
            Ok(credential) => match credential.as_ref() {
                AzureCredential::BearerToken(token) => token.clone(),
                _ => return Exchange::NotSent("Azure control container requires bearer identity".into()),
            },
            Err(_) => return Exchange::NotSent("Azure control container authentication failed".into()),
        };
        let mut request = client
            .request(method.clone(), format!("{}?{query}", self.endpoint))
            .bearer_auth(token)
            .header("x-ms-version", API_VERSION)
            .header(
                "x-ms-date",
                chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
            );
        for (name, value) in headers {
            request = request.header(name.as_str(), value.as_str());
        }
        if method == Method::PUT {
            // Azure Blob rejects body-less PUTs (lease, metadata) with 411 unless explicit.
            request = request.header(reqwest::header::CONTENT_LENGTH, "0").body(Vec::new());
        }
        match request.send().await {
            Ok(response) => Exchange::Response(ControlResponse {
                status: response.status(),
                headers: response.headers().clone(),
            }),
            Err(error) if error.is_builder() => Exchange::NotSent("invalid Azure control request".into()),
            Err(error) if error.is_connect() => Exchange::NotSent("Azure control connection failed".into()),
            Err(_) => Exchange::Ambiguous("Azure control request has no definite response".into()),
        }
    }

    async fn read_metadata(&self) -> Result<MetadataSnapshot> {
        let response = match self.send(Method::HEAD, "restype=container", &[]).await {
            Exchange::Response(response) => response,
            Exchange::NotSent(detail) | Exchange::Ambiguous(detail) => bail!("{detail}"),
        };
        if !response.status().is_success() {
            bail!("Azure control metadata unavailable (status {})", response.status());
        }
        let headers = response.headers();
        let mut metadata = BTreeMap::new();
        for name in headers.keys() {
            let Some(key) = name.as_str().strip_prefix(META_PREFIX) else {
                continue;
            };
            let mut values = headers.get_all(name).iter();
            let (Some(value), None) = (values.next(), values.next()) else {
                bail!("Azure control metadata {key} is duplicated");
            };
            let value = value
                .to_str()
                .with_context(|| format!("Azure control metadata {key} is not ASCII"))?;
            if metadata.insert(key.to_ascii_lowercase(), value.to_owned()).is_some() {
                bail!("Azure control metadata {key} is duplicated");
            }
        }
        let etag = headers
            .get("etag")
            .context("Azure control ETag missing")?
            .to_str()
            .context("Azure control ETag invalid")?
            .to_owned();
        Ok(MetadataSnapshot { etag, metadata })
    }

    async fn lease(&self, action: &str, lease_id: &str) -> Exchange {
        let mut headers = vec![("x-ms-lease-action".to_owned(), action.to_owned())];
        if action == "acquire" {
            headers.push(("x-ms-lease-duration".into(), LEASE_SECONDS.into()));
            headers.push(("x-ms-proposed-lease-id".into(), lease_id.into()));
        } else {
            headers.push(("x-ms-lease-id".into(), lease_id.into()));
        }
        self.send(Method::PUT, "comp=lease&restype=container", &headers).await
    }

    async fn leased_write(
        &self,
        lease_id: &str,
        expected: &MetadataSnapshot,
        metadata: &BTreeMap<String, String>,
    ) -> CasOutcome {
        match self.read_metadata().await {
            Ok(current) if current.metadata == expected.metadata => {}
            Ok(_) => return CasOutcome::Conflict,
            Err(error) => return CasOutcome::Rejected(format!("{error:#}")),
        }
        let mut headers = vec![("x-ms-lease-id".to_owned(), lease_id.to_owned())];
        headers.extend(
            metadata
                .iter()
                .map(|(name, value)| (format!("{META_PREFIX}{name}"), value.clone())),
        );
        match self
            .send(Method::PUT, "restype=container&comp=metadata", &headers)
            .await
        {
            Exchange::Response(response) if response.status() == StatusCode::OK => CasOutcome::Applied,
            // Lease expired or lost before the write: definitely not applied.
            Exchange::Response(response) if response.status() == StatusCode::PRECONDITION_FAILED => {
                CasOutcome::Conflict
            }
            Exchange::Response(response) => CasOutcome::Unknown(format!("metadata write status {}", response.status())),
            Exchange::NotSent(detail) => CasOutcome::Rejected(detail),
            Exchange::Ambiguous(detail) => CasOutcome::Unknown(detail),
        }
    }
}

#[async_trait]
impl ControlMetadata for AzureControlContainer {
    async fn read(&self) -> Result<MetadataSnapshot> {
        self.read_metadata().await
    }

    async fn compare_and_set(&self, expected: &MetadataSnapshot, metadata: &BTreeMap<String, String>) -> CasOutcome {
        if let Err(detail) = valid_metadata(metadata) {
            return CasOutcome::Rejected(detail);
        }
        let lease_id = uuid::Uuid::new_v4().hyphenated().to_string();
        match self.lease("acquire", &lease_id).await {
            Exchange::Response(response) if response.status() == StatusCode::CREATED => {}
            Exchange::Response(response) if response.status() == StatusCode::CONFLICT => return CasOutcome::Conflict,
            Exchange::Response(response) if !response.status().is_server_error() => {
                return CasOutcome::Rejected(format!("lease acquire status {}", response.status()));
            }
            Exchange::NotSent(detail) => return CasOutcome::Rejected(detail),
            // No metadata write was attempted; a lease we may hold is released
            // here or expires within the lease duration.
            Exchange::Response(_) | Exchange::Ambiguous(_) => {
                let _ = self.lease("release", &lease_id).await;
                return CasOutcome::Conflict;
            }
        }
        let outcome = self.leased_write(&lease_id, expected, metadata).await;
        let release = self.lease("release", &lease_id).await;
        if let ControlTransport::Bridge(bridge) = &self.transport {
            let failure = match release {
                Exchange::Response(response) if response.status().is_success() => None,
                Exchange::Response(response) => Some(format!("lease release status {}", response.status())),
                Exchange::NotSent(detail) => Some(format!("lease release definitely not sent: {detail}")),
                Exchange::Ambiguous(detail) => Some(format!("lease release outcome unknown: {detail}")),
            };
            if let Some(detail) = failure {
                bridge.poison().await;
                if matches!(outcome, CasOutcome::Applied) {
                    return CasOutcome::AppliedButUnsettled(detail);
                }
            }
        }
        outcome
    }
}

/// Unregistered generation check, superseded in production by
/// [`crate::publisher::PublisherSession`]; kept to pin registry state parsing.
#[cfg(test)]
pub(crate) struct AzureResetFence {
    control: Arc<AzureControlContainer>,
    generation: String,
}

#[cfg(test)]
impl AzureResetFence {
    pub(crate) fn generation(&self) -> &str {
        &self.generation
    }

    pub(crate) async fn with_control(control: Arc<AzureControlContainer>, bootstrap: bool) -> Result<Self> {
        let generation = Self::authority(&control, bootstrap).await?.generation;
        Ok(Self { control, generation })
    }

    async fn authority(control: &AzureControlContainer, bootstrap: bool) -> Result<Registry> {
        let snapshot = control.read_metadata().await?;
        let registry = Registry::parse(&snapshot.metadata, control.sandbox_id())?;
        let expected = if bootstrap {
            ResetState::Fenced
        } else {
            ResetState::Ready
        };
        if registry.state != expected {
            bail!("Azure sandbox is fenced or not ready for this operation");
        }
        Ok(registry)
    }

    pub(crate) async fn check(&self) -> Result<()> {
        self.check_mode(false).await
    }

    pub(crate) async fn check_mode(&self, bootstrap: bool) -> Result<()> {
        if Self::authority(&self.control, bootstrap).await?.generation != self.generation {
            bail!("Azure reset generation changed; reopen under the new authority");
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::publisher::{PublisherSession, SessionMode, UnknownTransition};
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const SANDBOX: &str = "0123456789ab";
    const GENERATION: &str = "00000000-0000-4000-8000-000000000001";

    #[test]
    fn explicit_isolated_identity_matches_typescript() -> Result<()> {
        let subscription = "00000000-0000-0000-0000-000000000001";
        assert_eq!(
            sandbox_identity(subscription, Some("rust-playground-schema-evo"))?,
            "582e3df61d82"
        );
        assert_eq!(
            sandbox_identity(subscription, Some("rust-playground-schema-evo-qualification-20261108"))?,
            "b34995dd4053"
        );
        for normalized in [
            "00000000000000000000000000000001",
            "{00000000-0000-0000-0000-000000000001}",
            "URN:UUID:00000000-0000-0000-0000-000000000001",
        ] {
            assert_eq!(
                sandbox_identity(normalized, Some("rust-playground-schema-evo"))?,
                "582e3df61d82"
            );
        }
        Ok(())
    }

    #[test]
    fn stamped_ownership_matches_bootstrap_without_ambient_fallback() -> Result<()> {
        let subscription = "00000000-0000-0000-0000-000000000001";
        assert_eq!(sandbox_ownership(subscription, Some("1"))?, "stamp-1");
        assert_eq!(sandbox_ownership(subscription, Some("01"))?, "stamp-1");
        assert_eq!(sandbox_ownership(subscription, Some("999999"))?, "stamp-999999");
        assert_eq!(sandbox_ownership(subscription, None)?, "stamp-1");
        for invalid in [
            "",
            "0",
            "-1",
            "+1",
            "1.5",
            " 1",
            "1 ",
            "1000000",
            "99999999999",
            "100000000000",
            "18446744073709551616",
        ] {
            assert!(sandbox_ownership(subscription, Some(invalid)).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn sandbox_identity_rejects_invalid_configuration() {
        for group in [
            "",
            "production",
            "rust-playground-",
            "rust-playground-schema-evo-",
            "rust-playground-schema-evo--bad",
            "rust-playground-schema-evo-Bad",
            "rust-playground-schema-evo-bad-",
            "rust-playground-schema-evo-..",
            "rust-playground--evo",
            "Rust-playground-evo",
            "rust-playground-../other",
            "rust-playground-evo.",
        ] {
            assert!(sandbox_identity(GENERATION, Some(group)).is_err(), "{group}");
        }
        assert!(sandbox_identity(GENERATION, Some(&format!("rust-playground-{}", "a".repeat(80)))).is_err());
        assert!(
            sandbox_identity(
                GENERATION,
                Some(&format!("rust-playground-schema-evo-{}", "a".repeat(80)))
            )
            .is_err()
        );
        for subscription in [
            "",
            "default",
            "not-a-uuid",
            "{{00000000-0000-0000-0000-000000000001}}",
            "{urn:uuid:00000000-0000-0000-0000-000000000001}",
        ] {
            assert!(sandbox_identity(subscription, None).is_err());
        }
    }

    #[test]
    fn configured_group_does_not_adopt_foreign_authority() -> Result<()> {
        let subscription = "00000000-0000-0000-0000-000000000001";
        let expected = sandbox_identity(subscription, Some("rust-playground-schema-evo"))?;
        let dedicated = sandbox_identity(subscription, Some("rust-playground-schema-evo-qualification-20261108"))?;
        assert_ne!(expected, dedicated);
        let mut metadata = authority("ready-v1");
        metadata.insert("sandboxid".into(), expected.clone());
        assert!(Registry::parse(&metadata, &expected).is_ok());
        assert!(Registry::parse(&metadata, &dedicated).is_err());
        assert!(Registry::parse(&metadata, &sandbox_ownership(subscription, None)?).is_err());
        let mut dedicated_metadata = authority("ready-v1");
        dedicated_metadata.insert("sandboxid".into(), dedicated.clone());
        assert!(Registry::parse(&dedicated_metadata, &dedicated).is_ok());
        assert!(Registry::parse(&dedicated_metadata, &expected).is_err());
        assert!(
            Registry::parse(
                &metadata,
                &sandbox_identity(
                    "00000000-0000-0000-0000-000000000002",
                    Some("rust-playground-schema-evo")
                )?
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn configured_domain_rejects_ambiguous_and_wrong_account() -> Result<()> {
        let subscription = GENERATION;
        let group = Some("rust-playground-schema-evo");
        let account = format!("arrowcol{}", sandbox_identity(subscription, group)?);
        assert!(configured_ownership(subscription, &account, None, group, None).is_err());
        assert!(configured_ownership(subscription, &account, Some("schema-evolution"), group, Some("1")).is_err());
        assert!(configured_ownership(subscription, "arrowcollector1", Some("schema-evolution"), group, None).is_err());
        assert!(configured_ownership(subscription, &account, Some("schema-evolution"), None, None).is_err());
        let dedicated_group = Some("rust-playground-schema-evo-qualification-20261108");
        let dedicated_account = format!("arrowcol{}", sandbox_identity(subscription, dedicated_group)?);
        assert!(configured_ownership(subscription, &account, Some("schema-evolution"), dedicated_group, None).is_err());
        assert_eq!(
            configured_ownership(
                subscription,
                &dedicated_account,
                Some("schema-evolution"),
                dedicated_group,
                None
            )?,
            sandbox_identity(subscription, dedicated_group)?
        );
        assert!(configured_ownership(subscription, &account, Some("unknown"), group, None).is_err());
        assert_eq!(
            configured_ownership(subscription, "arrowcollector1", None, None, None)?,
            "stamp-1"
        );
        assert_eq!(
            configured_ownership(subscription, &account, Some("schema-evolution"), group, None)?,
            sandbox_identity(subscription, group)?
        );
        Ok(())
    }

    #[test]
    fn deployment_ownership_binds_the_owned_resources_and_requires_workload_identity() -> Result<()> {
        let valid = Deployment {
            subscription: "{68FA0545-661C-4152-93F2-FC8AE1C231B8}",
            group: Some("HybridRelease-RG"),
            stamp: None,
            storage_account: Some("hybridarrowcol"),
            control_container: Some("arrowcol-control"),
            workload_identity: true,
        };
        assert_eq!(
            deployment_ownership(&valid, "hybridarrowcol")?,
            "deployment/68fa0545-661c-4152-93f2-fc8ae1c231b8/hybridrelease-rg/hybridarrowcol/arrowcol-control"
        );
        assert!(deployment_ownership(&valid, "otheraccount").is_err());
        for invalid in [
            Deployment {
                stamp: Some("1"),
                ..valid
            },
            Deployment {
                workload_identity: false,
                ..valid
            },
            Deployment { group: None, ..valid },
            Deployment {
                group: Some("rg."),
                ..valid
            },
            Deployment {
                group: Some("rg/../other"),
                ..valid
            },
            Deployment {
                storage_account: None,
                ..valid
            },
            Deployment {
                control_container: None,
                ..valid
            },
            Deployment {
                subscription: "default",
                ..valid
            },
        ] {
            assert!(deployment_ownership(&invalid, "hybridarrowcol").is_err());
        }
        let stamped = deployment_ownership(&valid, "hybridarrowcol")?;
        let mut metadata = authority("ready-v1");
        metadata.insert("sandboxid".into(), stamped.clone());
        assert!(Registry::parse(&metadata, &stamped).is_ok());
        let other_container = deployment_ownership(
            &Deployment {
                control_container: Some("checkpoints"),
                ..valid
            },
            "hybridarrowcol",
        )?;
        assert!(Registry::parse(&metadata, &other_container).is_err());
        Ok(())
    }

    #[derive(Debug, Clone)]
    struct Request {
        method: String,
        query: String,
        headers: BTreeMap<String, String>,
    }

    #[derive(Debug, Default)]
    struct Server {
        metadata: BTreeMap<String, String>,
        etag: u64,
        lease: Option<String>,
        /// A foreign holder keeps the lease.
        busy: bool,
        /// Apply the next metadata write, then drop the connection.
        drop_after_apply: bool,
        /// Change content between the caller's read and its leased re-read.
        mutate_on_acquire: u32,
        log: Vec<Request>,
    }

    type Shared = Arc<Mutex<Server>>;

    fn authority(state: &str) -> BTreeMap<String, String> {
        [
            ("sandboxid", SANDBOX),
            ("resetstate", state),
            ("resetgeneration", GENERATION),
            ("publisherregistryversion", "1"),
            ("publishers", "{}"),
            ("occupancy", "released"),
            ("operatornote", "keep"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
    }

    fn lock(server: &Shared) -> std::sync::MutexGuard<'_, Server> {
        server.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn serve(server: Shared, mut stream: TcpStream) {
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 4096];
        while !buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
        }
        let text = String::from_utf8_lossy(&buffer).into_owned();
        let mut lines = text.split("\r\n");
        let mut start = lines.next().unwrap_or_default().split(' ');
        let method = start.next().unwrap_or_default().to_owned();
        let target = start.next().unwrap_or_default();
        let query = target
            .split_once('?')
            .map(|(_, query)| query.to_owned())
            .unwrap_or_default();
        let headers: BTreeMap<String, String> = lines
            .take_while(|line| !line.is_empty())
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
            .collect();
        let request = Request {
            method: method.clone(),
            query: query.clone(),
            headers: headers.clone(),
        };
        let (status, extra, drop_connection) = {
            let mut state = lock(&server);
            state.log.push(request);
            let header = |name: &str| headers.get(name).cloned().unwrap_or_default();
            if method == "HEAD" {
                let mut extra = format!("ETag: \"{}\"\r\n", state.etag);
                for (name, value) in &state.metadata {
                    extra.push_str(&format!("x-ms-meta-{name}: {value}\r\n"));
                }
                ("200 OK", extra, false)
            } else if query.contains("comp=lease") {
                match header("x-ms-lease-action").as_str() {
                    "acquire" if state.busy || state.lease.is_some() => ("409 Conflict", String::new(), false),
                    "acquire" => {
                        state.lease = Some(header("x-ms-proposed-lease-id"));
                        if state.mutate_on_acquire > 0 {
                            state.mutate_on_acquire -= 1;
                            state.metadata.insert("operatornote".into(), "changed".into());
                            state.etag += 1;
                        }
                        ("201 Created", String::new(), false)
                    }
                    "release" if state.lease.as_deref() == Some(header("x-ms-lease-id").as_str()) => {
                        state.lease = None;
                        ("200 OK", String::new(), false)
                    }
                    _ => ("409 Conflict", String::new(), false),
                }
            } else if query.contains("comp=metadata") {
                if state.lease.is_none() || state.lease.as_deref() != Some(header("x-ms-lease-id").as_str()) {
                    ("412 Precondition Failed", String::new(), false)
                } else {
                    state.metadata = headers
                        .iter()
                        .filter_map(|(name, value)| {
                            name.strip_prefix("x-ms-meta-")
                                .map(|name| (name.to_owned(), value.clone()))
                        })
                        .collect();
                    state.etag += 1;
                    let drop_connection = std::mem::take(&mut state.drop_after_apply);
                    ("200 OK", String::new(), drop_connection)
                }
            } else {
                ("400 Bad Request", String::new(), false)
            }
        };
        if drop_connection {
            return;
        }
        let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n{extra}\r\n");
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.shutdown().await;
    }

    async fn start(metadata: BTreeMap<String, String>) -> Result<(Shared, Arc<AzureControlContainer>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server: Shared = Arc::new(Mutex::new(Server {
            metadata,
            ..Server::default()
        }));
        let accepted = Arc::clone(&server);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(Arc::clone(&accepted), stream));
            }
        });
        let credentials: AzureCredentialProvider = Arc::new(object_store::StaticCredentialProvider::new(
            AzureCredential::BearerToken("test-token".into()),
        ));
        let control =
            AzureControlContainer::with_endpoint(format!("http://{address}/checkpoints"), SANDBOX.into(), credentials)?;
        Ok((server, Arc::new(control)))
    }

    fn members(server: &Shared) -> Result<serde_json::Value> {
        Ok(serde_json::from_str(
            lock(server).metadata.get("publishers").context("publishers")?,
        )?)
    }

    /// Guarantees: registration acquires a fresh 15 s lease, writes all
    /// metadata with that lease id and no If-Match, releases it, and preserves
    /// foreign metadata; clean close removes only its own member.
    #[tokio::test]
    async fn leased_registration_preserves_metadata_and_releases() -> Result<()> {
        let (server, control) = start(authority("ready-v1")).await?;
        let session =
            PublisherSession::open_with_control(control, SANDBOX, "acct", SessionMode::Publisher, None).await?;
        let id = session.publisher_id().context("publisher id")?.to_string();
        assert_eq!(
            members(&server)?,
            serde_json::json!({ id.clone(): {"generation": GENERATION, "state": "active"} })
        );
        let log = lock(&server).log.clone();
        let acquire = log
            .iter()
            .find(|request| request.headers.get("x-ms-lease-action").map(String::as_str) == Some("acquire"))
            .context("acquire")?;
        assert_eq!(acquire.method, "PUT");
        assert_eq!(
            acquire.headers.get("x-ms-lease-duration").map(String::as_str),
            Some("15")
        );
        let lease = acquire
            .headers
            .get("x-ms-proposed-lease-id")
            .context("proposed")?
            .clone();
        let write = log
            .iter()
            .find(|request| request.query.contains("comp=metadata"))
            .context("write")?;
        assert_eq!(write.headers.get("x-ms-lease-id"), Some(&lease));
        assert_eq!(write.headers.get("content-length").map(String::as_str), Some("0"));
        assert_eq!(acquire.headers.get("content-length").map(String::as_str), Some("0"));
        assert!(!write.headers.contains_key("if-match"));
        assert_eq!(
            write.headers.get("authorization").map(String::as_str),
            Some("Bearer test-token")
        );
        assert!(log.iter().any(|request| {
            request.headers.get("x-ms-lease-action").map(String::as_str) == Some("release")
                && request.headers.get("x-ms-lease-id") == Some(&lease)
        }));
        let snapshot = lock(&server).metadata.clone();
        assert_eq!(snapshot.get("operatornote").map(String::as_str), Some("keep"));
        assert_eq!(snapshot.get("occupancy").map(String::as_str), Some("released"));
        assert!(lock(&server).lease.is_none());
        session.close_after_drain_async().await?;
        assert_eq!(members(&server)?, serde_json::json!({}));
        assert_eq!(
            lock(&server).metadata.get("operatornote").map(String::as_str),
            Some("keep")
        );
        Ok(())
    }

    /// Guarantees: content changed between read and leased re-read is a
    /// conflict that writes nothing; the next attempt applies to fresh content.
    #[tokio::test]
    async fn changed_content_under_lease_retries_without_clobbering() -> Result<()> {
        let (server, control) = start(authority("ready-v1")).await?;
        lock(&server).mutate_on_acquire = 1;
        PublisherSession::open_with_control(control, SANDBOX, "acct", SessionMode::Publisher, None).await?;
        let state = lock(&server);
        assert_eq!(state.metadata.get("operatornote").map(String::as_str), Some("changed"));
        assert_eq!(
            state
                .log
                .iter()
                .filter(|request| request.query.contains("comp=metadata"))
                .count(),
            1
        );
        Ok(())
    }

    /// Guarantees: a foreign lease holder exhausts the bounded budget with an
    /// explicit error and no metadata write.
    #[tokio::test]
    async fn busy_lease_exhausts_without_writing() -> Result<()> {
        let (server, control) = start(authority("ready-v1")).await?;
        lock(&server).busy = true;
        let error = PublisherSession::open_with_control(control, SANDBOX, "acct", SessionMode::Publisher, None)
            .await
            .err()
            .context("busy lease must fail")?;
        assert!(format!("{error:#}").contains("contention budget exhausted"));
        let state = lock(&server);
        assert!(!state.log.iter().any(|request| request.query.contains("comp=metadata")));
        assert_eq!(state.metadata.get("publishers").map(String::as_str), Some("{}"));
        Ok(())
    }

    /// Guarantees: an applied write whose response is lost is an unknown
    /// transition; the member stays registered as a blocker and is not adopted.
    #[tokio::test]
    async fn lost_write_response_is_unknown_and_member_blocks() -> Result<()> {
        let (server, control) = start(authority("ready-v1")).await?;
        lock(&server).drop_after_apply = true;
        let error = PublisherSession::open_with_control(control, SANDBOX, "acct", SessionMode::Publisher, None)
            .await
            .err()
            .context("lost response must fail")?;
        let unknown = error.downcast_ref::<UnknownTransition>().context("typed unknown")?;
        let members = members(&server)?;
        assert_eq!(members.as_object().map(serde_json::Map::len), Some(1));
        assert!(members.get(unknown.publisher.to_string()).is_some());
        Ok(())
    }

    /// Guarantees: a write without the held lease id is refused by 412 (lease
    /// lost) and treated as definitely not applied.
    #[tokio::test]
    async fn write_without_matching_lease_is_412_conflict() -> Result<()> {
        let (server, control) = start(authority("ready-v1")).await?;
        let snapshot = control.read().await?;
        let mut next = snapshot.metadata.clone();
        next.insert("operatornote".into(), "late".into());
        let outcome = control
            .leased_write("00000000-0000-4000-8000-0000000000ff", &snapshot, &next)
            .await;
        assert!(matches!(outcome, CasOutcome::Conflict));
        assert_eq!(
            lock(&server).metadata.get("operatornote").map(String::as_str),
            Some("keep")
        );
        Ok(())
    }

    /// Guarantees: the reset fence accepts only versioned states, so binaries
    /// expecting legacy ready/fenced fail closed, and checks the generation.
    #[tokio::test]
    async fn reset_fence_requires_versioned_state_and_same_generation() -> Result<()> {
        for legacy in ["ready", "fenced"] {
            let (_, control) = start(authority(legacy)).await?;
            assert!(
                AzureResetFence::with_control(control, legacy == "fenced")
                    .await
                    .is_err()
            );
        }
        let (_, control) = start(authority("cleaning-v1")).await?;
        assert!(AzureResetFence::with_control(control, true).await.is_err());
        let mut no_occupancy = authority("ready-v1");
        no_occupancy.remove("occupancy");
        let (_, control) = start(no_occupancy).await?;
        assert!(AzureResetFence::with_control(control, false).await.is_err());
        let (server, control) = start(authority("ready-v1")).await?;
        let fence = AzureResetFence::with_control(control, false).await?;
        assert_eq!(fence.generation(), GENERATION);
        fence.check().await?;
        assert!(fence.check_mode(true).await.is_err());
        lock(&server)
            .metadata
            .insert("resetgeneration".into(), "00000000-0000-4000-8000-000000000002".into());
        assert!(fence.check().await.is_err());
        Ok(())
    }
}
