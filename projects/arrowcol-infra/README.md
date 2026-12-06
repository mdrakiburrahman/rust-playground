# Arrowcol local routing SQL Server

| Component | Purpose |
| --- | --- |
| SQL Server 2022 | Router registrations, pressure snapshots, routing/fencing leases and immutable OAT run ownership in the arrowcol database |
| Remote Schema Catalog | Authoritative schemas and schema events; runs separately as arrowcol-catalog-rust |
| Retired | SQL catalog persistence, Java Hive/Thrift sidecar, and client delivery-receipt storage/APIs |

Services use Compose DNS (sqlserver), project-scoped SQL volumes, and loopback-only host ports. SQL Server is retained only for router routing/fencing; it is not the Schema Catalog or a delivery ledger. Clients receive no durable receipt IDs and have no receipt polling or purge API. DFE completion is best-effort admission unless durable_buffer is enabled; durable admission confirms buffer persistence, not Delta publication.

## Bootstrap and run

| Prerequisite | Requirement |
| --- | --- |
| Tools | Docker Engine with Compose v2, OpenSSL, Bash |
| Platform | SQL Server's Linux image is amd64; arm64 requires emulation |
| Memory | Reserve memory for SQL Server and the separate catalog/collector services |

```bash
npx --no-install nx run arrowcol-infra:bootstrap
npx --no-install nx run arrowcol-infra:config-check
npx --no-install nx run arrowcol-infra:up
npx --no-install nx run arrowcol-infra:integration-verify
```

Bootstrap copies .env.example to ignored .env and creates three independent mode-0600 secret files under ignored secrets/. Existing values are preserved and never printed. **Rotate credentials with scripts/bootstrap-secrets.sh --force only after arrowcol-infra:reset.** Rotation is refused while the persistent SQL volume exists. Never reuse these development credentials elsewhere; .dockerignore excludes configuration and secrets from image contexts.

| Database | Principal | Local role |
| --- | --- | --- |
| arrowcol | arrowcol_app | db_datareader, db_datawriter for ordinary routing state; explicit write DENYs on the three OAT authority tables |
| arrowcol | arrowcol_migrator | db_owner for migrations and finite trusted OAT pin setup |
| master | sa | Local bootstrap/administration |

The wrapper reads the Docker secret immediately before launching SQL Server. File permissions are part of the local secret boundary. Production requires platform secret management, trusted TLS certificates, and separately scoped runtime/migration principals.

## Operations

| Command | Effect |
| --- | --- |
| npx --no-install nx run arrowcol-infra:logs | Follow project logs |
| npx --no-install nx run arrowcol-infra:down | Remove project containers/network; preserve SQL volume |
| npx --no-install nx run arrowcol-infra:reset | **Delete this project's SQL volume and routing state, including OAT ownership tombstones** |
| npx --no-install nx run arrowcol-infra:clean | **Delete project SQL volume and locally built images**; preserve secret files |

No command performs a global Docker prune. SQLSERVER_PORT defaults to 14333 and is configurable in .env. SQL readiness executes SELECT 1 through sqlcmd; Compose waits for SQL health and initialization jobs. Initialization fails on the first error; shutdown is bounded by STACK_STOP_SECONDS (default 30s).

## Migrations and verification

| Contract | Behavior |
| --- | --- |
| Migration application | Sorted V*.sql under an exclusive SQL application lock; transactional checksum ledger |
| Reapplication | Identical recorded checksum skips; changed applied file fails |
| Current state | Routing registrations, pressure history, routing/fencing leases and V0011 immutable OAT authority; retirement migration removes SQL catalog and delivery tables |
| OAT authority | Immutable expected set/digest/expiry, pending-to-bound initialization markers and immutable table-owner pins; expiry does not permit owner recreation |
| OAT privileges | App SELECT and exact digest-function EXECUTE only; authority-table INSERT/UPDATE/DELETE DENYs override inherited db_datawriter |
| Payloads | No Arrow payload bytes in SQL |
| Integration verification | SQL health, routing tables/indexes/constraints/triggers, eleven migration checksums, expected-set/digest integrity, app permissions and actual app digest invocation, retired-table absence, then idempotent bootstrap/migration rerun |

Finite OAT setup uses the dedicated migrator credential and the actual router's
selection policy to bind every expected pin before admitting the client fleet.
Creating only the expected set is not readiness, and runtime app pods must
never receive that credential. See [OAT run authority](../../docs/operations/OAT_RUN_AUTHORITY.md)
for the digest, trusted binding, secret mounts and retention contract.

Historical migration files remain immutable; they do not describe the current supported topology. Verification stops the stack on exit without deleting its durable volume.

## Reproducibility

SQL Server pins the amd64 manifest:
`mcr.microsoft.com/mssql/server:2022-CU27-ubuntu-22.04@sha256:4402d880dd4c34bfa7d8705e56a86cd6c88da80a1f6bbbe741f999e76264a090`.
Registry retention and host architecture/emulation remain external constraints.

| Published image | Contract |
| --- | --- |
| `ghcr.io/mdrakiburrahman/rust-playground/arrowcol-sqlserver` | This Dockerfile; Nx project `arrowcol-sqlserver` (`image`, `image-smoke`, `publish`) |
| Server secret | `MSSQL_SA_PASSWORD_FILE` (default `/run/secrets/sqlserver_sa_password`) |
| One-shot jobs | Entrypoints `/usr/local/bin/database-bootstrap` then `/usr/local/bin/arrowcol-migrate`, with `SQLSERVER_HOST`/`SQLSERVER_PORT` and `/run/secrets/{sqlserver_sa_password,arrowcol_app_password,arrowcol_migrator_password}` |
| Restricted runtime | Supports UID/GID 10001, `allowPrivilegeEscalation: false` and dropped `ALL` capabilities on SQL port 1433. The image removes upstream `sqlservr`'s `cap_net_bind_service` file capability; non-root mounts must permit secret reads and parent-directory traversal |
| Image smoke | Exercises both the default wrapper and restricted runtime, including health, repeatable bootstrap/migrations and SQL contract verification |

See [DFE collector setup](../arrowcol-dataflow-rust/README.md) and [Azure custody/reset details](../../docs/operations/AZURE_SANDBOX.md).

| Campaign infrastructure | Purpose |
| --- | --- |
| Perf69 AKS custody | Observe-only external heartbeat/reconciliation controller for the existing AKS/Kusto stamp; see [custody operations](../../docs/operations/PERF69_AKS_CUSTODY.md) |

## Perf69 custody

The ACA deployment path is denied by the subscription Network_Injection policy. The stamp VNet has only an occupied AKS system subnet and an AKS-delegated API-server subnet; do not bypass the policy or add an out-of-band subnet that drifts from `infra/azure/aks.bicep`. Custody runs as a watchdog on a separate leased devbox instead. See [custody operations](../../docs/operations/PERF69_AKS_CUSTODY.md).
