#!/usr/bin/env bash
# Starts a throwaway Postgres in docker on a free port, puts the superuser address
# into PG_TEST_URL and runs the given command. If the address is already
# set (a CI service), docker is not needed. The container is removed together with its volumes
# (`rm -f -v`: without -v the anonymous volume stays on disk after every run).
set -euo pipefail
if [[ -n "${PG_TEST_URL:-}" ]]; then
  exec "$@"
fi
IMAGE="${PG_TEST_IMAGE:-postgres:17-alpine}"
NAME="pg-saga-test-$$"
docker run -d --rm --name "${NAME}" -e POSTGRES_PASSWORD=test -e POSTGRES_USER=test \
  -p 127.0.0.1:0:5432 "${IMAGE}" >/dev/null
trap 'docker rm -f -v "${NAME}" >/dev/null 2>&1 || true' EXIT
PORT="$(docker port "${NAME}" 5432/tcp | head -1 | sed 's/.*://')"
# Readiness is checked by a real query OVER TCP. The temporary initdb server listens
# only on a unix socket and answers select 1, and then restarts: a check
# through the socket hit it, and the first test query landed in the restart.
for _ in $(seq 1 120); do
  if docker exec "${NAME}" psql -h 127.0.0.1 -U test -d postgres -tAc 'select 1' 2>/dev/null | grep -q 1; then
    break
  fi
  sleep 0.5
done
docker exec "${NAME}" psql -h 127.0.0.1 -U test -d postgres -tAc 'select 1' | grep -q 1 || { echo "postgres did not start" >&2; exit 1; }
PG_TEST_URL="postgres://test:test@127.0.0.1:${PORT}/postgres" "$@"
