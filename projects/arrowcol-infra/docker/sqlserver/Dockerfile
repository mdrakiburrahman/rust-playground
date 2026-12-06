# syntax=docker/dockerfile:1.7

# SQL Server 2022 CU27, Ubuntu 22.04. MCR currently publishes this as an
# amd64-only manifest, so the exact manifest digest is intentionally pinned.
FROM mcr.microsoft.com/mssql/server:2022-CU27-ubuntu-22.04@sha256:4402d880dd4c34bfa7d8705e56a86cd6c88da80a1f6bbbe741f999e76264a090

ARG VCS_REF=local
LABEL org.opencontainers.image.title="arrowcol-sqlserver" \
      org.opencontainers.image.description="SQL Server 2022 with ArrowCol routing database bootstrap, migrations and file-based secrets" \
      org.opencontainers.image.source="https://github.com/mdrakiburrahman/rust-playground" \
      org.opencontainers.image.revision="${VCS_REF}"

USER root

COPY --chmod=0555 docker/sqlserver/entrypoint.sh /usr/local/bin/sqlserver-secret-entrypoint
COPY --chmod=0555 docker/sqlserver/healthcheck.sh /usr/local/bin/sqlserver-healthcheck
COPY --chmod=0555 docker/sqlserver/sqlcmd-secret.sh /usr/local/bin/sqlcmd-secret
COPY --chmod=0555 scripts/container/bootstrap-databases.sh /usr/local/bin/database-bootstrap
COPY --chmod=0555 scripts/container/run-migrations.sh /usr/local/bin/arrowcol-migrate
COPY --chmod=0444 sql/bootstrap-databases.sql /opt/arrowcol/sql/bootstrap-databases.sql
COPY --chmod=0444 migrations/ /opt/arrowcol/migrations/
COPY --chmod=0444 verification/verify.sql /opt/arrowcol/verification/verify.sql

# The upstream file capability prevents exec when the runtime drops ALL capabilities.
# Newer BuildKit versions also apply COPY's read-only mode to destination directories.
RUN setcap -r /opt/mssql/bin/sqlservr \
    && chown -R mssql:mssql /opt/arrowcol \
    && chmod 0555 /opt/arrowcol /opt/arrowcol/sql \
        /opt/arrowcol/migrations /opt/arrowcol/verification

ENTRYPOINT ["/usr/local/bin/sqlserver-secret-entrypoint"]
CMD ["/opt/mssql/bin/sqlservr"]
