#!/usr/bin/env bash
set -Eeuo pipefail

image="ghcr.io/mdrakiburrahman/rust-playground/arrowcol-sqlserver:dev"
name="arrowcol-sqlserver-image-smoke-$$"
secrets="$(mktemp -d)"

cleanup() {
  docker rm --force "$name" >/dev/null 2>&1 || true
  rm -rf "$secrets"
}
trap cleanup EXIT

for secret in sqlserver_sa_password arrowcol_app_password arrowcol_migrator_password; do
  printf 'Aa1!%s' "$(head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')" > "$secrets/$secret"
done
chmod 0444 "$secrets"/*

docker create --platform linux/amd64 --name "$name" \
  --env ACCEPT_EULA=Y --env MSSQL_PID=Developer --env MSSQL_MEMORY_LIMIT_MB=2048 \
  --env MSSQL_SA_PASSWORD_FILE=/run/secrets/sqlserver_sa_password \
  --health-cmd /usr/local/bin/sqlserver-healthcheck \
  --health-interval=5s --health-timeout=8s --health-start-period=20s --health-retries=60 \
  "$image" >/dev/null
docker cp "$secrets/." "$name:/run/secrets" >/dev/null
docker start "$name" >/dev/null

status=starting
for _ in $(seq 1 180); do
  status="$(docker inspect --format '{{.State.Health.Status}}' "$name")"
  [[ "$status" == healthy || "$status" == unhealthy ]] && break
  sleep 1
done
if [[ "$status" != healthy ]]; then
  docker logs "$name" >&2
  echo "SQL Server did not become healthy: $status" >&2
  exit 1
fi

for _ in 1 2; do
  docker exec --env SQLSERVER_HOST=127.0.0.1 --env SQLSERVER_PORT=1433 \
    "$name" /usr/local/bin/database-bootstrap >/dev/null
  docker exec --env SQLSERVER_HOST=127.0.0.1 --env SQLSERVER_PORT=1433 \
    "$name" /usr/local/bin/arrowcol-migrate >/dev/null
done

docker exec "$name" /usr/local/bin/sqlcmd-secret \
  -S tcp:127.0.0.1,1433 -U sa -b -r 1 -l 30 -d master \
  -i /opt/arrowcol/verification/verify.sql >/dev/null

docker stop --time 30 "$name" >/dev/null
echo "arrowcol-sqlserver image smoke passed"
