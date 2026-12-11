use std::net::IpAddr;
use std::time::{Duration, Instant};

use otel_arrow_dfe_engine::capability::auth::BearerToken;
use otel_arrow_dfe_engine::capability::auth::bearer_token_provider::{
    BearerTokenProvider as BearerTokenCapability, TOKEN_USABLE_MARGIN,
};
use otel_arrow_dfe_engine::capability::registry::Capabilities;
use otel_arrow_dfe_engine::local::capability::auth::bearer_token_provider::BearerTokenProvider;
use serde::Deserialize;
use tonic::Request;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::Endpoint;

use crate::exporter::ExportFailure;

/// Authentication for an Arrow Flight sender.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum SenderAuthConfig {
    /// Read tokens from the node's bound `bearer_token_provider` capability.
    Bearer {
        /// Permit plaintext transport only to a literal loopback IP, for synthetic local tests.
        #[serde(default)]
        allow_insecure_loopback: bool,
    },
}

impl SenderAuthConfig {
    pub(crate) fn validate_endpoint(&self, endpoint: &Endpoint) -> Result<(), String> {
        let Self::Bearer {
            allow_insecure_loopback,
        } = self;
        let uri = endpoint.uri();
        let loopback = uri
            .host()
            .map(|host| host.trim_matches(['[', ']']))
            .and_then(|host| host.parse::<IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if uri.scheme_str() == Some("https")
            || (*allow_insecure_loopback && uri.scheme_str() == Some("http") && loopback)
        {
            Ok(())
        } else {
            Err("bearer authentication requires HTTPS; only explicit loopback test traffic may use HTTP".to_owned())
        }
    }
}

pub(crate) struct SenderAuth {
    provider: Box<dyn BearerTokenProvider>,
}

impl SenderAuth {
    pub(crate) fn new(provider: Box<dyn BearerTokenProvider>) -> Self {
        Self { provider }
    }

    pub(crate) fn from_capabilities(
        config: Option<&SenderAuthConfig>,
        capabilities: &Capabilities,
    ) -> Result<Option<Self>, String> {
        match config {
            Some(_) => capabilities
                .require_local::<BearerTokenCapability>()
                .map(|provider| Some(Self::new(provider)))
                .map_err(|_| "bearer authentication requires a bound bearer_token_provider capability".to_owned()),
            None => match capabilities.optional_local::<BearerTokenCapability>() {
                Ok(None) => Ok(None),
                _ => Err("a bound bearer_token_provider requires explicit bearer authentication".to_owned()),
            },
        }
    }

    pub(crate) async fn attach<T>(
        &self,
        request: &mut Request<T>,
        timeout: Duration,
    ) -> Result<BearerToken, ExportFailure> {
        // The extension owns refresh and caching; this read cannot invalidate or force-refresh its token.
        let token = tokio::time::timeout(timeout, self.provider.get_token())
            .await
            .map_err(|_| ExportFailure::Transient("bearer token acquisition timed out".to_owned()))?
            .map_err(|_| ExportFailure::Transient("bearer token acquisition failed".to_owned()))?;
        let usable_for = timeout.saturating_add(TOKEN_USABLE_MARGIN);
        if token
            .expires_on()
            .is_some_and(|expiry| expiry.saturating_duration_since(Instant::now()) <= usable_for)
        {
            return Err(ExportFailure::Transient(
                "bearer token expires before the request safety window".to_owned(),
            ));
        }
        let secret = token.expose_token();
        if secret.len() > 16 * 1024 {
            return Err(ExportFailure::Permanent(
                "bearer token exceeds the metadata limit".to_owned(),
            ));
        }
        let header = format!("Bearer {secret}");
        if secret.is_empty()
            || secret.bytes().any(|byte| byte.is_ascii_whitespace())
            || BearerToken::from_header_value(&header).is_none()
        {
            return Err(ExportFailure::Permanent("bearer token has invalid syntax".to_owned()));
        }
        let mut value = MetadataValue::<Ascii>::try_from(header.as_str())
            .map_err(|_| ExportFailure::Permanent("bearer token has invalid metadata syntax".to_owned()))?;
        value.set_sensitive(true);
        request.metadata_mut().insert("authorization", value);
        Ok(token)
    }
}
