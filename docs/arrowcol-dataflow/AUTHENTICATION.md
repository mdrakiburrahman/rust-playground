# Entra Auth

The Rust-owned `urn:arrowcol:extension:entra_auth` extension uses the pinned
engine's `bearer_token_authorizer` capability. It validates bearer tokens through
a configured HTTP sidecar and authorizes only the sidecar's returned claim
headers. No engine source or pin change is needed.

| Operation | Behavior |
| --- | --- |
| Enable | Declare the extension under the pipeline's `extensions`, then bind `capabilities.bearer_token_authorizer` on `receiver:arrow_flight`. |
| Disable | Remove the receiver capability binding; the existing unsigned behavior is unchanged. Remove the unused extension too if its configuration is absent. |
| Validate config | `target/debug/arrowcol-dataflow-rust --validate-and-exit --config projects/arrowcol-dataflow-rust/config.auth-smoke.yaml` |
| Restart | Required after changing the extension or a policy file. |
| Authenticate | Before reading the first message of every Flight `DoPut`, for both Flight SQL DDL and ingest, at the receiving collector. |
| Lifetime | Require a future standard JWT `exp`, decoded only after successful validation. Admission is checked at stream start; the existing maximum stream duration still bounds admitted streams. |

The [synthetic configuration](../../projects/arrowcol-dataflow-rust/config.auth-smoke.yaml)
is a complete configuration-validation example, not a token validator. It
requires a real validator implementing the configured contract to accept data.
The sidecar owns signature, issuer, audience and lifetime validation; decoding
`exp` locally is an additional lifetime bound, not a substitute for validation.

## Extension configuration

```yaml
extensions:
  entra:
    type: urn:arrowcol:extension:entra_auth
    config:
      sidecar:
        endpoint: http://127.0.0.1:5000/validate
        timeout: 5s
        authorization_header: Authorization
        request_headers:
          Original-Method: POST
          Original-Uri: /arrow.flight.protocol.FlightService/DoPut
        invalid_token_statuses: [401, 403]
      claims:
        caller:
          request_header: Request-Caller
          response_header: Validated-Caller
        issuer:
          request_header: Request-Issuer
          response_header: Validated-Issuer
      identity:
        subject: caller
        issuer: issuer
      policy:
        version: 1
        required: [caller, issuer]
        allow:
          all:
            - in: {field: caller, values: [sender-a, sender-b]}
            - eq: {field: issuer, value: "https://issuer.example"}
nodes:
  flight:
    type: receiver:arrow_flight
    capabilities:
      bearer_token_authorizer: entra
    config:
      # Keep the existing listener, catalog, routing and limits settings.
```

| Setting | Contract |
| --- | --- |
| `sidecar.endpoint` | Full URL including the path. HTTPS, or HTTP on a loopback host only. User information, query strings and fragments are rejected. |
| `sidecar.timeout` | Required, greater than zero and at most 30 seconds. |
| `sidecar.authorization_header` | Required destination header for `Bearer <token>`. Client credentials always come from exactly one gRPC `authorization` metadata value. |
| `sidecar.request_headers` | Optional trusted static headers. Set the original method to `POST` and URI to the actual Flight `DoPut` route, with a full public URI if the validator requires it. Never fabricate a client IP. |
| `sidecar.invalid_token_statuses` | Explicit token-rejection status codes; default `[401]`. Only 401 and 403 may be configured. All other non-200 responses, including 400, are indeterminate failures. |
| `claims` | 1-64 local aliases mapped to exact request/response header names. Request headers carry `1`; response header values are strings, not JSON. Names are case-insensitive. |
| `identity` | Subject and issuer aliases from validated claim headers or derived policy fields; both must be present, nonempty and satisfy the protocol's identity limits. |
| `policy` / `policy_file` | Exactly one inline policy or startup-loaded YAML file (at most 256 KiB). |

The HTTP request is `POST` with no body. HTTP 200 alone establishes successful
validation, not authorization; the configured claim rules must also allow the
request. Response bodies and diagnostic headers are never used or echoed.
Redirects and environment proxies are disabled. Headers that affect HTTP
framing cannot be mapped, and conflicting mappings are rejected at startup.
Duplicate, malformed or oversized returned claim headers fail closed.

The pinned capability accepts only a token, not per-request peer metadata.
Static validator context is trusted configuration, not caller-supplied headers
or a client identity source. A validator requiring accurate dynamic peer
context needs a transport-aware integration instead of static substitutions.
There is no authorization cache: every stream consults the sidecar.

| Outcome | gRPC status |
| --- | --- |
| Missing, repeated, invalid or expired bearer credential | `Unauthenticated` |
| Validated credential rejected by policy or missing identity claim | `PermissionDenied` |
| Sidecar transport failure, timeout, 5xx or unexpected response | `Unavailable` |

Only bounded error categories are logged and returned. Credentials, decoded
payloads, validated claim values, policy values and raw upstream diagnostics
are not included in authentication errors. The policy configuration itself is
operator data and may appear in the engine's configuration/admin snapshot;
protect those endpoints and do not put secrets in policy files.

## Rules DSL

Every policy declares `version: 1`, optional `required` and `derived` lists, and
one `allow` rule. An absent/empty claim is missing, never an empty-string match.
Only a final true rule allows access. Missing operands are unknown, including
under `not`; an unknown final result denies. `all` and `any` use three-valued
logic (a false `all` or true `any` can decide without other operands).
The independent `required` list must still hold even when an alternate branch
or preferred alias matches.

| Rule | YAML value |
| --- | --- |
| All / any | `all: [<rule>, ...]` / `any: [<rule>, ...]`, nonempty |
| Negation | `not: <rule>` |
| Nonempty | `present: caller` |
| Literal equality | `eq: {field: caller, value: sender-a, case_insensitive: true}` |
| Field equality | `eq_field: {left: path_owner, right: owner, case_insensitive: true}` |
| Allowlist | `in: {field: caller, values: [sender-a, sender-b], case_insensitive: true}` |
| Full regex match | `regex: {field: path, pattern: '/orgs/[^/]+/workers/[^/]+'}` |

Equality/list matching is case-sensitive by default; `case_insensitive: true`
uses ASCII case folding. Regexes use Rust's bounded regex engine and are always
wrapped in full-input anchors, even if the pattern contains alternatives.
Use `(?i:...)` for case-insensitive regex sections. Patterns are compiled at
startup, limited to 4096 bytes and a 1 MiB compiled size. Rules are bounded to
256 nodes and 16 levels. Allowlists are limited to 1024 nonempty values.

Derived fields are an ordered list of `{name, value}` objects. They may
reference declared claims and earlier derived fields only. Duplicate names,
claim shadowing, cycles/forward references and unknown fields fail startup.
No product-specific field names or parsers are built in.

| Expression | YAML value |
| --- | --- |
| First nonempty alias | `first_nonempty: [preferred_path, legacy_path]` |
| ASCII lowercase | `lowercase: selected_path` |
| Full-match capture | `capture: {field: selected_path, pattern: '/orgs/(?P<owner>[^/]+)/workers/[^/]+', group: owner}` |
| Indexed capture | Same `capture`, with `group: 1` (integer; group 0 is the entire match) |

A nonmatching regex or absent optional capture produces a missing derived
field. This synthetic policy enforces an exact path shape, compares its owner
with another claim, compares an issuer capture, and preserves a mandatory
legacy claim even when the preferred alias is supplied:

```yaml
version: 1
required: [legacy_path, caller, owner, issuer]
derived:
  - name: selected_path
    value: {first_nonempty: [preferred_path, legacy_path]}
  - name: path_owner
    value:
      capture:
        field: selected_path
        pattern: '/a/(?P<owner>[^/]+)/c/d/e/f/g/h'
        group: owner
  - name: normalized_owner
    value: {lowercase: path_owner}
  - name: issuer_owner
    value:
      capture:
        field: issuer
        pattern: 'https://id[123]\.example/([^/]+)'
        group: 1
allow:
  all:
    - eq_field: {left: normalized_owner, right: owner, case_insensitive: true}
    - eq_field: {left: issuer_owner, right: owner, case_insensitive: true}
    - any:
        - in: {field: caller, values: [sender-a], case_insensitive: true}
        - in: {field: caller, values: [sender-b], case_insensitive: true}
```

Declare every input alias in `claims`; derived fields do not request additional
headers. To load this document separately, replace the inline `policy` with
`policy_file: /etc/arrowcol/authorization.yaml`.

## Outbound tokens

See [Sender authentication](../arrowcol/SENDER_AUTH.md) for the existing Azure
identity provider binding and the generic JWT-file sender. Receiver validation
and sender credential acquisition are separate capabilities. Only enable bearer
mode with a bound token provider and verified HTTPS transport.
