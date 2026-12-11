//! Sends two synthetic rows using a caller-provided JWT file, without logging credentials.

use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use arrowcol_catalog::{
    CatalogControlPlane, CatalogStore, DdlParser, FlightSqlDdlHandler, FlightSqlDdlRequest, MemoryCatalogStore,
};
use arrowcol_dataflow_components::{ArrowFlightExporter, FlightExporterConfig};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use otel_arrow_dfe_engine::capability::auth::BearerToken;
use otel_arrow_dfe_engine::capability::auth::bearer_token_provider::{
    BearerTokenProvider as BearerTokenCapability, TokenStream,
};
use otel_arrow_dfe_engine::capability::{CapabilityError, CapabilityErrorSource};
use otel_arrow_dfe_engine::local::capability::auth::bearer_token_provider::BearerTokenProvider;
use serde_json::json;

struct TokenFile(PathBuf);

fn decode_token(value: &str) -> Result<BearerToken, &'static str> {
    let value = value.trim();
    if value.len() > 16 * 1024 {
        return Err("token file exceeds the metadata limit");
    }
    let mut segments = value.split('.');
    let header = segments.next().filter(|part| !part.is_empty()).ok_or("invalid JWT")?;
    let claims = segments.next().filter(|part| !part.is_empty()).ok_or("invalid JWT")?;
    let signature = segments.next().filter(|part| !part.is_empty()).ok_or("invalid JWT")?;
    if segments.next().is_some()
        || [header, claims, signature].iter().any(|part| {
            !part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
    {
        return Err("invalid JWT");
    }
    let claims = URL_SAFE_NO_PAD
        .decode(claims)
        .map_err(|_| "invalid JWT claims encoding")?;
    let claims: serde_json::Value = serde_json::from_slice(&claims).map_err(|_| "invalid JWT claims JSON")?;
    let expiry = claims
        .get("exp")
        .and_then(serde_json::Value::as_u64)
        .ok_or("JWT requires exp")?;
    let expiry = UNIX_EPOCH
        .checked_add(Duration::from_secs(expiry))
        .ok_or("invalid JWT expiry")?;
    // This only bounds sender lifetime; the receiver must independently verify signature, issuer and audience.
    Ok(BearerToken::from_absolute_expiry(value.to_owned(), expiry))
}

#[async_trait(?Send)]
impl BearerTokenProvider for TokenFile {
    async fn get_token(&self) -> Result<BearerToken, CapabilityError> {
        let errors = CapabilityErrorSource::<BearerTokenCapability>::new("synthetic_token_file".into());
        let mut value = String::new();
        File::open(&self.0)
            .and_then(|file| file.take(16 * 1024 + 1).read_to_string(&mut value))
            .map_err(|_| errors.error("could not read token file"))?;
        if value.len() > 16 * 1024 {
            return Err(errors.error("token file exceeds the metadata limit"));
        }
        decode_token(&value).map_err(|error| errors.error(error))
    }

    fn token_stream(&self) -> TokenStream {
        Box::pin(futures::stream::empty())
    }
}

async fn run() -> Result<(), &'static str> {
    let mut args = std::env::args().skip(1);
    let endpoint = args.next().ok_or("expected endpoint")?;
    let token_file = args.next().ok_or("expected JWT file path")?;
    let ddl_file = args.next().ok_or("expected CREATE TABLE file path")?;
    let mut allow_insecure_loopback = false;
    let mut register = false;
    for argument in args {
        match argument.as_str() {
            "--allow-insecure-loopback" if !allow_insecure_loopback => allow_insecure_loopback = true,
            "--register" if !register => register = true,
            _ => return Err("unexpected or repeated argument"),
        }
    }
    let ddl = std::fs::read_to_string(ddl_file).map_err(|_| "could not read DDL file")?;
    let catalog = Arc::new(MemoryCatalogStore::new());
    let control = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>);
    let completion = control
        .execute_ddl(FlightSqlDdlRequest::new(&ddl))
        .await
        .map_err(|_| "expected one valid CREATE TABLE statement")?;
    let version = catalog
        .current_schema(completion.identity())
        .await
        .map_err(|_| "could not resolve synthetic schema")?
        .ok_or("missing synthetic schema")?;
    let schema = Arc::new(version.arrow_schema().map_err(|_| "invalid synthetic schema")?);
    if schema.fields().len() != 2
        || schema.field(0).name() != "id"
        || schema.field(0).data_type() != &DataType::Int64
        || schema.field(0).is_nullable()
        || schema.field(1).name() != "body"
        || schema.field(1).data_type() != &DataType::Utf8
        || !schema.field(1).is_nullable()
    {
        return Err("expected columns (id BIGINT NOT NULL, body STRING)");
    }
    let config: FlightExporterConfig = serde_json::from_value(json!({
        "endpoint": endpoint,
        "registration": "shared_catalog",
        "auth": { "mode": "bearer", "allow_insecure_loopback": allow_insecure_loopback }
    }))
    .map_err(|_| "invalid sender configuration")?;
    let sender = ArrowFlightExporter::with_token_provider(&config, Box::new(TokenFile(token_file.into())))
        .map_err(|_| "sender requires HTTPS or explicit loopback test transport")?;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("synthetic-one"), Some("synthetic-two")])),
        ],
    )
    .map_err(|_| "could not build synthetic batch")?;
    let downstream_version = if register {
        sender
            .register_ddl(completion.identity(), version.canonical_ddl(), version.fingerprint())
            .await
            .map_err(|_| "DDL failed; contract registration was not confirmed")?
    } else {
        version.version()
    };
    sender
        .send_batch(completion.identity(), downstream_version, batch)
        .await
        .map_err(|_| "send failed; admission was not confirmed")?;
    println!("two synthetic rows admitted");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            eprintln!(
                "usage: generic_jwt_sender <endpoint> <JWT-file> <DDL-file> [--register] [--allow-insecure-loopback]"
            );
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;

    fn jwt(claims: serde_json::Value) -> String {
        format!(
            "{}.{}.synthetic",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string()),
        )
    }

    #[test]
    fn synthetic_claims_supply_expiry_without_authorizing_the_caller() {
        let token = jwt(json!({ "exp": 1, "caller": "synthetic", "group": "test", "resource": "demo" }));
        let parsed = decode_token(&token).expect("synthetic JWT");
        assert_eq!(parsed.expose_token(), token);
        assert!(
            parsed
                .expires_on()
                .is_some_and(|expiry| expiry <= std::time::Instant::now())
        );
        assert!(decode_token(&jwt(json!({ "caller": "synthetic" }))).is_err());
        assert!(decode_token(&format!("{token}.extra")).is_err());
        assert!(decode_token(&format!("{token}\ninjected")).is_err());
        assert!(decode_token(&"a".repeat(16 * 1024 + 1)).is_err());
    }
}
