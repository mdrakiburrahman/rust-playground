# Arrow Flight sender authentication

| Setting | Contract |
| --- | --- |
| `config.auth` omitted | Existing unauthenticated behavior; no token-provider binding is permitted. |
| `config.auth.mode: bearer` | Require the node's `bearer_token_provider` capability; missing bindings fail startup. |
| `config.auth.allow_insecure_loopback` | Default `false`; when `true`, permit HTTP only to a literal loopback IP for synthetic tests. |
| HTTPS | Use the existing operating-system trust store and host-name verification. |
| Token lifetime | Read the provider before each DDL/data RPC; require remaining lifetime greater than the remaining request budget plus the provider's 30-second safety margin when expiry is known. |
| Authentication retry | On the initial RPC's `Unauthenticated` status, read the provider once more and retry only if the opaque credential differs. |
| Request budget | Initial token acquisition, initial RPC and any replacement-token acquisition/retry share the configured `timeout`; a retry never resets it. |
| No authentication retry | `PermissionDenied`, other status codes, malformed/missing acknowledgements, or any error after response headers. |

## Capability binding

The existing `azure_identity_auth` extension can provide Entra Auth tokens without
changing the upstream source or pin. Enable its `azure-identity-auth` feature in
the host's existing contrib-extensions dependency. Its background task owns token
acquisition and proactive refresh; the exporter uses only the public capability.

```yaml
extensions:
  sender_tokens:
    type: urn:microsoft:extension:azure_identity_auth
    config:
      method: managed_identity
      scope: "api://arrow-ingest/.default"
nodes:
  forward:
    type: urn:otel:exporter:arrow_flight
    capabilities:
      bearer_token_provider: sender_tokens
    config:
      endpoint: https://collector.example.test:4319
      timeout: 30s
      registration: shared_catalog
      auth:
        mode: bearer
```

Place these sections inside the intended pipeline. The scope and endpoint are
illustrative: configure the provider for the receiver's audience. One extension
instance serves one configured scope. Do not put tokens in pipeline YAML.

The public provider has no cache-invalidation or force-refresh method. A
`get_token` call reads its current credential; only the provider owns background
refresh. After an initial authentication rejection, the sender performs one
bounded re-read and compares the credential bytes without parsing or logging them.
An identical credential (even with different expiry metadata), unavailable
replacement or exhausted acquisition budget returns sanitized, permanent
`Unauthenticated` without replay. A different credential permits at most one
retry within the original request budget; a second rejection is final.
Initial provider failures and acquisition timeouts fail closed without sending a request.
Authorization metadata is marked sensitive, and provider/downstream status text
is not included in exporter errors.

The retry boundary depends on the receiver rejecting authentication before
admission. A response stream is never restarted, even when its first result is
progress or its terminal status is `Unauthenticated`. A valid admission must still
be followed by a clean end of stream. Existing upstream delivery policy remains
separate from this bounded authentication retry.

## Generic JWT test sender

`generic_jwt_sender` reuses the exporter's provider, transport, retry and
acknowledgement path. By default it sends two synthetic rows for an already
registered v1 contract. Explicit `--register` first sends the supplied supported
DDL, then uses the confirmed downstream schema version for ingestion.
The SDK currently has no token-provider hook, so this example does not modify the SDK.

| Input | Requirement |
| --- | --- |
| Endpoint | HTTPS; explicit `--allow-insecure-loopback` permits a literal loopback HTTP endpoint. |
| JWT file | Bare signed JWT, at most 16 KiB, with `exp`; use synthetic claims such as `caller`, `group`, and `resource`. |
| DDL file | One `CREATE TABLE` with columns `(id BIGINT NOT NULL, body STRING)` and the desired table identity. |
| Receiver | Register exactly that v1 contract beforehand, or explicitly pass `--register` with a credential authorized for DDL and ingestion. |
| Result | `two synthetic rows admitted`, or nonzero exit with no credential contents. |

```bash
cargo run --locked --package arrowcol-dataflow-components --example generic_jwt_sender -- \
  https://collector.example.test:4319 \
  .local-test/token.jwt .local-test/events.sql
```

`--register` **changes the downstream catalog**. It uses the same bearer provider,
freshness-gated retry and DDL completion path, verifies the returned table identity
and fingerprint, and sends no rows unless registration succeeds:

```bash
cargo run --locked --package arrowcol-dataflow-components --example generic_jwt_sender -- \
  https://collector.example.test:4319 \
  .local-test/token.jwt .local-test/events.sql --register
```

Keep token files outside version control and pass only their paths, never their
contents, as arguments. The file is re-read for each attempt, allowing atomic
replacement between attempts. The sender reads `exp` only to bound lifetime:
the receiver must verify the signature, issuer, audience and authorization
claims. Synthetic fixtures are not trusted authentication credentials.

## Focused checks

```bash
cargo test --locked --package arrowcol-dataflow-components sender_auth --lib
cargo test --locked --package arrowcol-dataflow-components --example generic_jwt_sender
cargo test --locked --package arrowcol-dataflow-components flight_exporter --lib
```
