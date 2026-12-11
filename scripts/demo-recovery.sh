#!/usr/bin/env bash
# Own the database lifecycle: never accept a caller's DATABASE_URL or Compose project.
set -euo pipefail
cd "$(dirname "$0")/.."

container_id=''
cleanup() {
  if [[ -n "$container_id" ]]; then
    docker rm --force --volumes "$container_id" > /dev/null
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

container_id=$(docker run --detach \
  --name "pgjobq-recovery-$$-$RANDOM" \
  --label pgjobq.test=recovery-demo \
  --publish 127.0.0.1::5432 \
  --env POSTGRES_USER=pgjobq \
  --env POSTGRES_PASSWORD=pgjobq_test_only \
  --env POSTGRES_DB=pgjobq_recovery \
  --env TZ=UTC --env PGTZ=UTC \
  postgres:18.6-alpine)

ready=false
for ((i = 0; i < 60; i++)); do
  if docker exec "$container_id" pg_isready -U pgjobq -d pgjobq_recovery > /dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  docker logs "$container_id"
  echo 'Disposable Postgres did not become ready.' >&2
  exit 1
fi

port=$(docker inspect --format '{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}' "$container_id")
export DATABASE_URL="postgres://pgjobq:pgjobq_test_only@127.0.0.1:$port/pgjobq_recovery"
export NODE_ENV=test
printf 'Disposable recovery database: localhost:%s (removed on exit)\n' "$port"
npm run migrate:up
npm run verify
