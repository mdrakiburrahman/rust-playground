mod policy;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrowcol_flight::{AuthenticationRequest, Authenticator, RuntimeError, RuntimeResult};
use arrowcol_protocol::{
    AuthContext, AuthMethod, AuthenticatedPrincipal, ErrorCode, PrincipalId, PrincipalIssuer, UnixMillis,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use linkme::distributed_slice;
use otel_arrow_dfe_config::{ExtensionId, error::Error as ConfigError, extension::ExtensionUserConfig};
use otel_arrow_dfe_engine::ExtensionFactory;
use otel_arrow_dfe_engine::capability::auth::bearer_token_authorizer::BearerTokenAuthorizer as AuthorizerCapability;
use otel_arrow_dfe_engine::capability::auth::{AuthorizedIdentity, AuthzDecision, BearerToken, DenyReason};
use otel_arrow_dfe_engine::capability::{CapabilityError, CapabilityErrorSource};
use otel_arrow_dfe_engine::config::ExtensionConfig;
use otel_arrow_dfe_engine::context::ExtensionContext;
use otel_arrow_dfe_engine::extension::{ExtensionBundle, ExtensionWrapper};
use otel_arrow_dfe_engine::extension_capabilities;
use otel_arrow_dfe_engine::shared::capability::auth::bearer_token_authorizer::BearerTokenAuthorizer;
use otel_arrow_dfe_otap::OTAP_EXTENSION_FACTORIES;
use reqwest::{
    Client, Url,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde::Deserialize;
use tonic::Code;

use policy::{CompiledPolicy, Policy};

const MAX_TOKEN_BYTES: usize = 16_384;
const MAX_POLICY_BYTES: u64 = 262_144;

/// Rust-owned bearer validation and declarative authorization extension.
pub const ENTRA_AUTH_URN: &str = "urn:arrowcol:extension:entra_auth";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    sidecar: Sidecar,
    claims: BTreeMap<String, ClaimHeaders>,
    identity: Identity,
    policy: Option<Policy>,
    policy_file: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sidecar {
    endpoint: String,
    #[serde(with = "humantime_serde")]
    timeout: Duration,
    authorization_header: String,
    #[serde(default)]
    request_headers: BTreeMap<String, String>,
    #[serde(default = "invalid_token_statuses")]
    invalid_token_statuses: Vec<u16>,
}

fn invalid_token_statuses() -> Vec<u16> {
    vec![401]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaimHeaders {
    request_header: String,
    response_header: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    subject: String,
    issuer: String,
}

struct Prepared {
    endpoint: Url,
    timeout: Duration,
    authorization_header: HeaderName,
    request_headers: HeaderMap,
    claims: BTreeMap<String, HeaderName>,
    identity: Identity,
    invalid_token_statuses: Vec<u16>,
    policy: CompiledPolicy,
}

impl Config {
    fn prepare(self) -> Result<Prepared, String> {
        let endpoint = Url::parse(&self.sidecar.endpoint).map_err(|_| "invalid validation endpoint".to_owned())?;
        let loopback = endpoint.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        });
        if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && loopback))
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
            || endpoint.query().is_some()
        {
            return Err(
                "validation endpoint requires HTTPS or loopback HTTP, without credentials, query or fragment"
                    .to_owned(),
            );
        }
        if self.sidecar.timeout.is_zero() || self.sidecar.timeout > Duration::from_secs(30) {
            return Err("validation timeout must be greater than zero and at most 30s".to_owned());
        }
        if self
            .sidecar
            .invalid_token_statuses
            .iter()
            .any(|status| !matches!(status, 401 | 403))
            || self.sidecar.invalid_token_statuses.len() > 2
        {
            return Err("invalid_token_statuses may contain only 401 and 403".to_owned());
        }
        if self.claims.is_empty() || self.claims.len() > 64 || self.sidecar.request_headers.len() > 16 {
            return Err("authentication header mappings exceed their bounds".to_owned());
        }
        let authorization_header = header_name(&self.sidecar.authorization_header)?;
        let mut used = BTreeSet::from([authorization_header.as_str().to_owned()]);
        let mut request_headers = HeaderMap::new();
        for (name, value) in self.sidecar.request_headers {
            let name = header_name(&name)?;
            if !used.insert(name.as_str().to_owned()) || value.trim().is_empty() || value.len() > 4096 {
                return Err("duplicate or invalid validation request header".to_owned());
            }
            request_headers.insert(
                name,
                HeaderValue::from_str(&value).map_err(|_| "invalid validation request header".to_owned())?,
            );
        }
        let mut claims = BTreeMap::new();
        let mut response_names = BTreeSet::new();
        for (field, mapping) in self.claims {
            if field.is_empty() || field.len() > 128 || field.trim() != field {
                return Err("claim aliases must contain 1..=128 bytes without surrounding whitespace".to_owned());
            }
            let request = header_name(&mapping.request_header)?;
            let response = header_name(&mapping.response_header)?;
            if !used.insert(request.as_str().to_owned()) || !response_names.insert(response.as_str().to_owned()) {
                return Err("claim header mappings must be unique".to_owned());
            }
            request_headers.insert(request, HeaderValue::from_static("1"));
            claims.insert(field, response);
        }
        let policy = match (self.policy, self.policy_file) {
            (Some(policy), None) => policy,
            (None, Some(path)) => {
                let mut bytes = Vec::new();
                std::fs::File::open(path)
                    .map_err(|_| "cannot open authorization policy file".to_owned())?
                    .take(MAX_POLICY_BYTES + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|_| "cannot read authorization policy file".to_owned())?;
                if bytes.len() as u64 > MAX_POLICY_BYTES {
                    return Err("authorization policy file is too large".to_owned());
                }
                let yaml: serde_yaml::Value =
                    serde_yaml::from_slice(&bytes).map_err(|_| "invalid authorization policy YAML".to_owned())?;
                let value = serde_json::to_value(yaml).map_err(|_| "invalid authorization policy YAML".to_owned())?;
                serde_json::from_value(value).map_err(|_| "invalid authorization policy rules".to_owned())?
            }
            _ => return Err("configure exactly one of policy or policy_file".to_owned()),
        }
        .compile(claims.keys().cloned().collect())?;
        if !policy.has_field(&self.identity.subject) || !policy.has_field(&self.identity.issuer) {
            return Err("identity must reference validated claims or derived policy fields".to_owned());
        }
        Ok(Prepared {
            endpoint,
            timeout: self.sidecar.timeout,
            authorization_header,
            request_headers,
            claims,
            identity: self.identity,
            invalid_token_statuses: self.sidecar.invalid_token_statuses,
            policy,
        })
    }
}

fn header_name(name: &str) -> Result<HeaderName, String> {
    let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| "invalid authentication header name".to_owned())?;
    if matches!(
        name.as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "upgrade"
            | "trailer"
            | "te"
    ) {
        return Err("transport headers cannot be used for authentication mappings".to_owned());
    }
    Ok(name)
}

fn parse_config(value: &serde_json::Value) -> Result<Prepared, ConfigError> {
    // Parser diagnostics can contain configured policy values; never echo them.
    let config: Config =
        serde_json::from_value(value.clone()).map_err(|_| config_error("invalid Entra Auth configuration"))?;
    config.prepare().map_err(config_error)
}

fn config_error(error: impl Into<String>) -> ConfigError {
    ConfigError::InvalidUserConfig { error: error.into() }
}

#[derive(Clone)]
struct EntraAuthorizer {
    inner: Arc<AuthorizerInner>,
}

struct AuthorizerInner {
    config: Prepared,
    client: Client,
    errors: CapabilityErrorSource<AuthorizerCapability>,
}

impl EntraAuthorizer {
    fn new(name: ExtensionId, config: Prepared) -> Result<Self, ConfigError> {
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(config.timeout)
            .build()
            .map_err(|_| config_error("cannot initialize validation HTTP client"))?;
        Ok(Self {
            inner: Arc::new(AuthorizerInner {
                config,
                client,
                errors: CapabilityErrorSource::new(name),
            }),
        })
    }
}

#[async_trait]
impl BearerTokenAuthorizer for EntraAuthorizer {
    async fn authorize(&self, credential: &BearerToken) -> Result<AuthzDecision, CapabilityError> {
        let inner = &self.inner;
        let token = credential.expose_token();
        if token.is_empty() || token.len() > MAX_TOKEN_BYTES {
            return Ok(AuthzDecision::deny(DenyReason::InvalidCredential));
        }
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| inner.errors.error("invalid bearer header"))?;
        authorization.set_sensitive(true);
        let response = inner
            .client
            .post(inner.config.endpoint.clone())
            .headers(inner.config.request_headers.clone())
            .header(inner.config.authorization_header.clone(), authorization)
            .send()
            .await
            .map_err(|_| inner.errors.error("validation service unavailable"))?;
        if inner
            .config
            .invalid_token_statuses
            .contains(&response.status().as_u16())
        {
            return Ok(AuthzDecision::deny(DenyReason::InvalidCredential));
        }
        if response.status() != reqwest::StatusCode::OK {
            return Err(inner
                .errors
                .error("validation service returned an indeterminate response"));
        }
        // Only this standard lifetime value is decoded locally, after successful validation.
        if token_expiry(token).is_err() {
            return Ok(AuthzDecision::deny(DenyReason::InvalidCredential));
        }
        let mut fields = BTreeMap::new();
        for (field, header) in &inner.config.claims {
            let mut values = response.headers().get_all(header).iter();
            if let Some(value) = values.next() {
                if values.next().is_some() || value.as_bytes().len() > 4096 {
                    return Err(inner.errors.error("invalid validation claim response"));
                }
                let value = value
                    .to_str()
                    .map_err(|_| inner.errors.error("invalid validation claim response"))?;
                if !value.trim().is_empty() {
                    fields.insert(field.clone(), value.to_owned());
                }
            }
        }
        if !inner.config.policy.evaluate(&mut fields) {
            return Ok(AuthzDecision::deny(DenyReason::NotPermitted));
        }
        let (Some(subject), Some(issuer)) = (
            fields.get(&inner.config.identity.subject),
            fields.get(&inner.config.identity.issuer),
        ) else {
            return Ok(AuthzDecision::deny(DenyReason::NotPermitted));
        };
        if PrincipalId::new(subject).is_err() || PrincipalIssuer::new(issuer).is_err() {
            return Ok(AuthzDecision::deny(DenyReason::NotPermitted));
        }
        Ok(AuthzDecision::allow(
            AuthorizedIdentity::new()
                .with_principal(subject)
                .with_scheme("bearer")
                .with_claim_str("iss", issuer),
        ))
    }
}

fn create(
    _context: &ExtensionContext,
    name: ExtensionId,
    config: Arc<ExtensionUserConfig>,
    extension_config: &ExtensionConfig,
) -> Result<ExtensionBundle, ConfigError> {
    let authorizer = EntraAuthorizer::new(name.clone(), parse_config(&config.config)?)?;
    ExtensionWrapper::builder(name, config, extension_config)
        .passive()
        .cloned()
        .shared::<EntraAuthorizer>(authorizer)
        .build()
        .map_err(|_| config_error("cannot construct Entra Auth extension"))
}

/// Registers the extension without modifying the pinned engine.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Extension)]
#[distributed_slice(OTAP_EXTENSION_FACTORIES)]
pub static ENTRA_AUTH_EXTENSION: ExtensionFactory = ExtensionFactory {
    name: ENTRA_AUTH_URN,
    description: "Bearer validation with config-declared claim rules",
    documentation_url: "",
    capabilities: Some(extension_capabilities!(shared: EntraAuthorizer => [AuthorizerCapability])),
    create,
    validate_config: |value| parse_config(value).map(|_| ()),
};

pub(crate) struct CapabilityAuthenticator {
    pub(crate) authorizer: Arc<dyn BearerTokenAuthorizer>,
}

#[async_trait]
impl Authenticator for CapabilityAuthenticator {
    async fn authenticate(&self, request: AuthenticationRequest) -> RuntimeResult<AuthContext> {
        self.authenticate_metadata(request.metadata()).await
    }
}

impl CapabilityAuthenticator {
    async fn authenticate_metadata(&self, metadata: &tonic::metadata::MetadataMap) -> RuntimeResult<AuthContext> {
        let mut headers = metadata.get_all("authorization").iter();
        let header = headers
            .next()
            .ok_or_else(|| authentication_failure(Code::Unauthenticated))?;
        if headers.next().is_some() {
            return Err(authentication_failure(Code::Unauthenticated));
        }
        let header = header
            .to_str()
            .map_err(|_| authentication_failure(Code::Unauthenticated))?;
        let credential = BearerToken::from_header_value(header)
            .filter(|token| token.expose_token().len() <= MAX_TOKEN_BYTES)
            .ok_or_else(|| authentication_failure(Code::Unauthenticated))?;
        let identity = match self.authorizer.authorize(&credential).await {
            Ok(AuthzDecision::Allow { identity }) => identity,
            Ok(AuthzDecision::Deny {
                reason: DenyReason::MissingCredential | DenyReason::InvalidCredential,
                ..
            }) => {
                return Err(authentication_failure(Code::Unauthenticated));
            }
            Ok(AuthzDecision::Deny { .. }) => return Err(authentication_failure(Code::PermissionDenied)),
            Err(_) => return Err(authentication_failure(Code::Unavailable)),
        };
        let expiry =
            token_expiry(credential.expose_token()).map_err(|_| authentication_failure(Code::Unauthenticated))?;
        let principal = AuthenticatedPrincipal::new(
            PrincipalId::new(
                identity
                    .principal()
                    .ok_or_else(|| authentication_failure(Code::PermissionDenied))?,
            )
            .map_err(|_| authentication_failure(Code::PermissionDenied))?,
            PrincipalIssuer::new(
                identity
                    .claim_str("iss")
                    .ok_or_else(|| authentication_failure(Code::PermissionDenied))?,
            )
            .map_err(|_| authentication_failure(Code::PermissionDenied))?,
            BTreeSet::new(),
        )
        .map_err(|_| authentication_failure(Code::PermissionDenied))?;
        AuthContext::new(principal, AuthMethod::BearerToken, now()?, Some(expiry))
            .map_err(|_| authentication_failure(Code::Unauthenticated))
    }
}

fn now() -> RuntimeResult<UnixMillis> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| authentication_failure(Code::Unavailable))?;
    UnixMillis::new(millis).map_err(|_| authentication_failure(Code::Unavailable))
}

fn token_expiry(token: &str) -> Result<UnixMillis, ()> {
    #[derive(Deserialize)]
    struct Lifetime {
        exp: u64,
    }
    if token.len() > MAX_TOKEN_BYTES {
        return Err(());
    }
    let mut segments = token.split('.');
    let header = segments.next().ok_or(())?;
    let payload = segments.next().ok_or(())?;
    let signature = segments.next().ok_or(())?;
    if header.is_empty() || payload.is_empty() || signature.is_empty() || segments.next().is_some() {
        return Err(());
    }
    let payload = URL_SAFE_NO_PAD.decode(payload).map_err(|_| ())?;
    let lifetime: Lifetime = serde_json::from_slice(&payload).map_err(|_| ())?;
    let expiry = UnixMillis::new(lifetime.exp.checked_mul(1000).ok_or(())?).map_err(|_| ())?;
    if expiry <= now().map_err(|_| ())? {
        return Err(());
    }
    Ok(expiry)
}

fn authentication_failure(code: Code) -> RuntimeError {
    let (error, message) = match code {
        Code::Unauthenticated => (ErrorCode::AuthenticationInvalid, "unauthenticated"),
        Code::PermissionDenied => (ErrorCode::AuthenticationForbidden, "permission denied"),
        _ => (ErrorCode::PoolUnavailable, "authorization unavailable"),
    };
    tracing::warn!(category = message, "Arrow Flight authentication rejected");
    RuntimeError::new(error, code, message)
}
