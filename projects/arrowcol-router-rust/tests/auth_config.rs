use arrowcol_protocol::{AuthMethod, UnixMillis};
use arrowcol_router_rust::{
    AllowAllAuthenticator, AuthFailureKind, Authenticator, EDGE_SIGNATURE_HEADER, EdgeRequestSigner,
    EdgeVerificationMode, EdgeVerifier, ExternalRequest, INTERNAL_AUTH_CONTEXT_HEADER, InternalIdentitySigner,
    RouterConfig, insert_edge_signature_headers,
};
use http::{HeaderMap, HeaderValue, Method};

fn now(value: u64) -> UnixMillis {
    UnixMillis::new(value).unwrap_or_else(|error| panic!("invalid test timestamp: {error}"))
}

fn request_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/grpc"));
    headers.insert("x-arrowcol-protocol-version", HeaderValue::from_static("1"));
    headers.insert("x-arrowcol-implementation-pool", HeaderValue::from_static("dataflow"));
    headers.insert("x-arrowcol-catalog", HeaderValue::from_static("telemetry"));
    headers.insert("x-arrowcol-schema", HeaderValue::from_static("prod"));
    headers.insert("x-arrowcol-table", HeaderValue::from_static("traces"));
    headers.insert(
        "x-arrowcol-schema-fingerprint",
        HeaderValue::from_static("sha256:0000000000000000000000000000000000000000000000000000000000000000"),
    );
    headers
}

#[test]
fn trusted_edge_signature_rejects_direct_forged_tampered_and_replayed_requests() {
    let secret = vec![7_u8; 32];
    let signer = EdgeRequestSigner::new(secret.clone()).unwrap_or_else(|error| panic!("create edge signer: {error}"));
    let verifier = EdgeVerifier::new(secret, 30_000).unwrap_or_else(|error| panic!("create edge verifier: {error}"));
    let method = Method::POST;
    let path = "/arrow.flight.protocol.FlightService/DoPut";

    let Err(direct) = verifier.verify(&method, path, &request_headers(), now(100_000)) else {
        panic!("direct traffic without trusted edge proof must fail");
    };
    assert_eq!(direct.kind(), AuthFailureKind::Missing);

    let mut signed = request_headers();
    insert_edge_signature_headers(&mut signed, &signer, &method, path, now(100_000), "nonce-1")
        .unwrap_or_else(|error| panic!("sign edge request: {error}"));
    verifier
        .verify(&method, path, &signed, now(100_001))
        .unwrap_or_else(|error| panic!("valid edge request failed: {error}"));
    let Err(replay) = verifier.verify(&method, path, &signed, now(100_002)) else {
        panic!("nonce replay must fail");
    };
    assert_eq!(replay.kind(), AuthFailureKind::Invalid);

    let mut tampered = request_headers();
    insert_edge_signature_headers(&mut tampered, &signer, &method, path, now(100_010), "nonce-2")
        .unwrap_or_else(|error| panic!("sign edge request: {error}"));
    tampered.insert("x-arrowcol-table", HeaderValue::from_static("metrics"));
    let Err(tamper) = verifier.verify(&method, path, &tampered, now(100_011)) else {
        panic!("routing metadata tampering must fail");
    };
    assert_eq!(tamper.kind(), AuthFailureKind::Invalid);

    let mut forged = request_headers();
    insert_edge_signature_headers(&mut forged, &signer, &method, path, now(100_020), "nonce-3")
        .unwrap_or_else(|error| panic!("sign edge request: {error}"));
    forged.insert(INTERNAL_AUTH_CONTEXT_HEADER, HeaderValue::from_static("forged"));
    let Err(forgery) = verifier.verify(&method, path, &forged, now(100_021)) else {
        panic!("external internal-identity injection must fail");
    };
    assert_eq!(forgery.kind(), AuthFailureKind::ForgedInternalIdentity);

    let mut bad_signature = request_headers();
    insert_edge_signature_headers(&mut bad_signature, &signer, &method, path, now(100_030), "nonce-4")
        .unwrap_or_else(|error| panic!("sign edge request: {error}"));
    bad_signature.insert(EDGE_SIGNATURE_HEADER, HeaderValue::from_static("AAAA"));
    let Err(invalid) = verifier.verify(&method, path, &bad_signature, now(100_031)) else {
        panic!("forged edge HMAC must fail");
    };
    assert_eq!(invalid.kind(), AuthFailureKind::Invalid);
}

#[test]
fn signed_client_send_observations_are_optional_and_immutable() {
    const OBSERVATION_ID: &str = "x-arrowcol-client-observation-id";
    const SEND_UNIX_NS: &str = "x-arrowcol-client-send-unix-ns";
    let secret = vec![8_u8; 32];
    let signer = EdgeRequestSigner::new(secret.clone()).unwrap_or_else(|error| panic!("create signer: {error}"));
    let verifier = EdgeVerifier::new(secret, 30_000).unwrap_or_else(|error| panic!("create verifier: {error}"));
    let method = Method::POST;
    let path = "/arrow.flight.protocol.FlightService/DoPut";

    let mut legacy = request_headers();
    insert_edge_signature_headers(&mut legacy, &signer, &method, path, now(300_000), "legacy-observation")
        .unwrap_or_else(|error| panic!("sign legacy request: {error}"));
    verifier
        .verify(&method, path, &legacy, now(300_001))
        .unwrap_or_else(|error| panic!("legacy signature without observation headers must remain valid: {error}"));

    let mut signed = request_headers();
    signed.insert(OBSERVATION_ID, HeaderValue::from_static("1234-7-1700000000000000000"));
    signed.insert(SEND_UNIX_NS, HeaderValue::from_static("1700000000000000000"));
    insert_edge_signature_headers(&mut signed, &signer, &method, path, now(300_010), "observation-pair")
        .unwrap_or_else(|error| panic!("sign observation request: {error}"));
    verifier
        .verify(&method, path, &signed, now(300_011))
        .unwrap_or_else(|error| panic!("valid observation signature failed: {error}"));

    for (header, replacement) in [
        (OBSERVATION_ID, "1234-8-1700000000000000000"),
        (SEND_UNIX_NS, "1700000000000000001"),
    ] {
        let mut tampered = signed.clone();
        tampered.insert(header, HeaderValue::from_static(replacement));
        let Err(failure) = verifier.verify(&method, path, &tampered, now(300_012)) else {
            panic!("tampering with {header} must invalidate the edge signature");
        };
        assert_eq!(failure.kind(), AuthFailureKind::Invalid);
    }

    let mut incomplete = request_headers();
    incomplete.insert(OBSERVATION_ID, HeaderValue::from_static("1234-7-1700000000000000000"));
    assert!(
        insert_edge_signature_headers(&mut incomplete, &signer, &method, path, now(300_020), "incomplete").is_err()
    );
}

#[tokio::test]
async fn allow_all_identity_is_signed_with_a_bounded_expiry() {
    let authenticator = AllowAllAuthenticator;
    let context = authenticator
        .authenticate(
            &ExternalRequest {
                method: Method::GET,
                path: "/arrow.flight.protocol.FlightService/DoPut".to_owned(),
                edge_assertion_verified: true,
            },
            now(200_000),
        )
        .await
        .unwrap_or_else(|error| panic!("allow-all authentication failed: {error}"));
    assert_eq!(context.method(), AuthMethod::WorkloadIdentity);
    let signer = InternalIdentitySigner::new(vec![9_u8; 32], 30_000)
        .unwrap_or_else(|error| panic!("create internal signer: {error}"));
    let signed = signer
        .sign(&context, now(200_000))
        .unwrap_or_else(|error| panic!("sign internal identity: {error}"));
    assert!(signed.encoded_context.len() < 3_072);
    assert_eq!(signed.expires_at_unix_ms.get(), 230_000);
    assert!(!signed.signature.is_empty());
}

#[test]
fn strict_yaml_rejects_unknown_fields_and_accepts_the_checked_in_config() {
    let valid = include_bytes!("../config.yaml");
    for config in [
        valid.as_slice(),
        include_bytes!("../config.docker.yaml").as_slice(),
        include_bytes!("../config.smoke.yaml").as_slice(),
        include_bytes!("../../loadtest/config/router.yaml").as_slice(),
    ] {
        RouterConfig::from_yaml(config).unwrap_or_else(|error| panic!("checked-in config is invalid: {error}"));
    }

    let mut retired =
        String::from_utf8(valid.to_vec()).unwrap_or_else(|error| panic!("checked-in config is not UTF-8: {error}"));
    retired.push_str("\nreceipts:\n  max_batch_size: 256\n");
    assert!(RouterConfig::from_yaml(retired.as_bytes()).is_err());

    let mut unknown =
        String::from_utf8(valid.to_vec()).unwrap_or_else(|error| panic!("checked-in config is not UTF-8: {error}"));
    unknown.push_str("\nunknown_router_option: true\n");
    assert!(RouterConfig::from_yaml(unknown.as_bytes()).is_err());
}

#[test]
fn startup_requires_explicit_development_authentication_mode() {
    let valid = std::str::from_utf8(include_bytes!("../config.yaml"))
        .unwrap_or_else(|error| panic!("checked-in config is not UTF-8: {error}"));
    for mode in ["allow_all", "production", ""] {
        let invalid = valid.replace("authenticator: dev_only_allow_all", &format!("authenticator: {mode}"));
        assert!(
            RouterConfig::from_yaml(invalid.as_bytes()).is_err(),
            "accepted mode {mode:?}"
        );
    }
    let missing = valid.replace("  authenticator: dev_only_allow_all\n", "");
    assert!(RouterConfig::from_yaml(missing.as_bytes()).is_err());
}

#[test]
fn replay_capacity_configuration_is_bounded_and_preserves_the_default() -> anyhow::Result<()> {
    let valid = std::str::from_utf8(include_bytes!("../config.yaml"))?;
    assert_eq!(
        RouterConfig::from_yaml(valid.as_bytes())?.auth.edge_replay_max_nonces,
        65_536
    );
    for capacity in [1, 1_048_576] {
        let configured = valid.replace("auth:\n", &format!("auth:\n  edge_replay_max_nonces: {capacity}\n"));
        assert_eq!(
            RouterConfig::from_yaml(configured.as_bytes())?
                .auth
                .edge_replay_max_nonces,
            capacity
        );
    }
    for capacity in [0, 1_048_577] {
        let configured = valid.replace("auth:\n", &format!("auth:\n  edge_replay_max_nonces: {capacity}\n"));
        assert!(RouterConfig::from_yaml(configured.as_bytes()).is_err());
    }
    Ok(())
}

#[test]
fn edge_verification_defaults_to_hmac_and_unsigned_mode_is_explicit() -> anyhow::Result<()> {
    let valid = std::str::from_utf8(include_bytes!("../config.yaml"))?;
    let edge_secret = "  edge_secret_file: projects/arrowcol-router-rust/secrets/edge-hmac.txt\n";
    let default_mode = valid.replace("  edge_verification: hmac_sha256\n", "");
    assert_eq!(
        RouterConfig::from_yaml(default_mode.as_bytes())?.auth.edge_verification,
        EdgeVerificationMode::HmacSha256
    );
    assert!(RouterConfig::from_yaml(default_mode.replace(edge_secret, "").as_bytes()).is_err());

    let unsigned = valid.replace("edge_verification: hmac_sha256", "edge_verification: dev_only_unsigned");
    let unsigned_config = RouterConfig::from_yaml(unsigned.replace(edge_secret, "").as_bytes())?;
    assert_eq!(
        unsigned_config.auth.edge_verification,
        EdgeVerificationMode::DevOnlyUnsigned
    );
    assert_eq!(unsigned_config.auth.edge_secret_file, None);
    assert!(
        RouterConfig::from_yaml(unsigned.as_bytes()).is_err(),
        "an ignored edge secret must be rejected"
    );
    let unknown = valid.replace("edge_verification: hmac_sha256", "edge_verification: none");
    assert!(RouterConfig::from_yaml(unknown.as_bytes()).is_err());
    Ok(())
}

#[test]
fn unsigned_edge_verifier_admits_unsigned_requests_but_rejects_forged_internal_identity() {
    let verifier = EdgeVerifier::dev_only_unsigned();
    assert!(!verifier.verifies_edge_assertion());
    let path = "/arrow.flight.protocol.FlightService/DoPut";
    for _ in 0..2 {
        verifier
            .verify(&Method::POST, path, &request_headers(), now(100_000))
            .unwrap_or_else(|error| panic!("unsigned request must pass: {error}"));
    }
    for forged_header in [
        INTERNAL_AUTH_CONTEXT_HEADER,
        "x-arrowcol-internal-auth-method",
        "x-arrowcol-internal-auth-future",
    ] {
        let mut forged = request_headers();
        forged.insert(forged_header, HeaderValue::from_static("forged"));
        let Err(forgery) = verifier.verify(&Method::POST, path, &forged, now(100_001)) else {
            panic!("external internal-identity injection must fail for {forged_header}");
        };
        assert_eq!(forgery.kind(), AuthFailureKind::ForgedInternalIdentity);
    }
}

#[tokio::test]
async fn unsigned_edge_requests_are_not_reported_as_validated_workload_identity() {
    let context = AllowAllAuthenticator
        .authenticate(
            &ExternalRequest {
                method: Method::POST,
                path: "/arrow.flight.protocol.FlightService/DoPut".to_owned(),
                edge_assertion_verified: false,
            },
            now(100_000),
        )
        .await
        .unwrap_or_else(|error| panic!("allow-all authentication failed: {error}"));
    assert_eq!(context.method(), AuthMethod::Unauthenticated);
}

#[test]
fn oat_run_id_cannot_be_added_removed_or_changed_after_edge_signing() {
    let signer = EdgeRequestSigner::new(vec![7_u8; 32]).unwrap_or_else(|error| panic!("create edge signer: {error}"));
    let path = "/arrow.flight.protocol.FlightService/DoPut";
    for (original, tampered) in [
        (None, Some("00000000-0000-0000-0000-000000000001")),
        (Some("00000000-0000-0000-0000-000000000001"), None),
        (
            Some("00000000-0000-0000-0000-000000000001"),
            Some("00000000-0000-0000-0000-000000000002"),
        ),
    ] {
        let verifier =
            EdgeVerifier::new(vec![7_u8; 32], 30_000).unwrap_or_else(|error| panic!("create edge verifier: {error}"));
        let mut headers = request_headers();
        if let Some(run_id) = original {
            headers.insert("x-arrowcol-oat-run-id", HeaderValue::from_static(run_id));
        }
        insert_edge_signature_headers(&mut headers, &signer, &Method::POST, path, now(100_000), "run-id")
            .unwrap_or_else(|error| panic!("sign edge request: {error}"));
        let signed = headers.clone();
        headers.remove("x-arrowcol-oat-run-id");
        if let Some(run_id) = tampered {
            headers.insert("x-arrowcol-oat-run-id", HeaderValue::from_static(run_id));
        }
        let Err(failure) = verifier.verify(&Method::POST, path, &headers, now(100_001)) else {
            panic!("unsigned OAT run-ID change must fail");
        };
        assert_eq!(failure.kind(), AuthFailureKind::Invalid);
        assert_eq!(failure.message(), "edge signature verification failed");
        verifier
            .verify(&Method::POST, path, &signed, now(100_001))
            .unwrap_or_else(|error| panic!("unchanged signed run ID must pass: {error}"));
    }
}
