#!/usr/bin/env bash
set -Eeuo pipefail

image="ghcr.io/mdrakiburrahman/rust-playground/arrowcol-sqlserver:dev"
scratch="$(mktemp -d)"
secrets="$scratch/secrets"
mkdir "$secrets"
container=""

cleanup() {
  if [[ -n "$container" ]]; then
    docker rm --force --volumes "$container" >/dev/null 2>&1 || true
  fi
  chmod 0700 "$secrets"
  rm -rf "$scratch"
}
trap cleanup EXIT

for secret in sqlserver_sa_password arrowcol_app_password arrowcol_migrator_password; do
  printf 'Aa1!%s' "$(head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')" > "$secrets/$secret"
done
chmod 0444 "$secrets"/*
chmod 0555 "$secrets"

for mode in default hardened; do
  name="arrowcol-sqlserver-image-smoke-$mode-$$"
  security=()
  if [[ "$mode" == hardened ]]; then
    security=(--user 10001:10001 --security-opt no-new-privileges=true --cap-drop ALL)
  fi

  container="$(docker create --platform linux/amd64 \
    "${security[@]}" --cpus 2 --memory 4g --volume /var/opt/mssql \
    --env ACCEPT_EULA=Y --env MSSQL_PID=Developer --env MSSQL_MEMORY_LIMIT_MB=2048 \
    --env MSSQL_SA_PASSWORD_FILE=/run/secrets/sqlserver_sa_password \
    --health-cmd /usr/local/bin/sqlserver-healthcheck \
    --health-interval=5s --health-timeout=8s --health-start-period=20s --health-retries=60 \
    "$image")"
  docker cp "$secrets/." "$container:/run/secrets" >/dev/null
  docker start "$container" >/dev/null

  status=starting
  for _ in $(seq 1 180); do
    status="$(docker inspect --format '{{if .State.Running}}{{.State.Health.Status}}{{else}}exited{{end}}' "$container")"
    [[ "$status" == healthy || "$status" == unhealthy || "$status" == exited ]] && break
    sleep 1
  done
  if [[ "$status" != healthy ]]; then
    docker logs "$container" >&2
    echo "SQL Server did not become healthy ($mode): $status" >&2
    exit 1
  fi

  for _ in 1 2; do
    docker exec --env SQLSERVER_HOST=127.0.0.1 --env SQLSERVER_PORT=1433 \
      "$container" /usr/local/bin/database-bootstrap >/dev/null
    docker exec --env SQLSERVER_HOST=127.0.0.1 --env SQLSERVER_PORT=1433 \
      "$container" /usr/local/bin/arrowcol-migrate >/dev/null
  done

  docker exec "$container" /usr/local/bin/sqlcmd-secret \
    -S tcp:127.0.0.1,1433 -U sa -b -r 1 -l 30 -d master \
    -i /opt/arrowcol/verification/verify.sql >/dev/null

  docker stop --time 30 "$container" >/dev/null
  docker rm --volumes "$container" >/dev/null
  container=""
  echo "arrowcol-sqlserver image smoke passed ($mode)"
done
echo "arrowcol-sqlserver image smoke passed"
