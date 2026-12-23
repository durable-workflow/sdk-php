#!/usr/bin/env bash
# Run the live tests against a Server image with a new SQLite database.
#
#   scripts/ci/live-tests.sh IMAGE [phpunit arguments]
#
# Tests that need a specially prepared Server skip themselves.
# With SDK_PHP_CI_IMAGE, which setup-php-container.sh sets, PHP runs in that image.
set -euo pipefail

image="$1"; shift
port="${LIVE_TESTS_PORT:-8080}"
url="http://127.0.0.1:$port"
work="$(mktemp -d)"
mkdir "$work/payloads"

# SQLITE_TMPDIR: on a busy disk, SQLite's temporary files stop all writes for
# seconds (durable-workflow/server#2102). The two history limits are the ones that
# NativeTimeoutCleanupHistoryBudgetTest needs. The payload tests change stored files,
# so the Server and the tests see them under the same path.
server="$(docker run --detach --rm --init --memory 2g --user "$(id -u):$(id -g)" --publish "127.0.0.1:$port:8080" \
  --tmpfs /data:mode=1777 --volume "$work/payloads:$work/payloads" \
  --env DB_CONNECTION=sqlite --env DB_DATABASE=/data/server.sqlite --env SQLITE_TMPDIR=/dev/shm \
  --env DW_AUTH_DRIVER=token --env DW_AUTH_TOKEN=test-token --env DW_WORKFLOW_TASK_TIMEOUT=10 \
  --env DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=40 --env DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=20 "$image")"
trap 'docker logs --tail 60 "$server" || true; docker stop "$server" >/dev/null || true; rm -rf "$work"' EXIT
for _ in $(seq 1 60); do
  if curl --fail --silent "$url/api/ready" > /dev/null; then break; fi
  sleep 1
done
curl --fail --silent --show-error "$url/api/ready" > /dev/null

export DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT="$work/payloads"
for name in RUNTIME SERVER SCOPED_ABANDON SCOPES SCOPE_WAITS SELECTION_PAIRS SESSION_CAPABILITIES TIMEOUT_CLEANUP; do
  export "DURABLE_WORKFLOW_${name}_URL=$url"
done
for name in AUTH CLIENT WORKER; do
  export "DURABLE_WORKFLOW_${name}_TOKEN=test-token"
done
for name in ACTIVITY_FAILURE CHILD_POLICY CONTINUATION_V2 COOPERATIVE EXTERNAL_PAYLOAD; do
  export "DURABLE_WORKFLOW_${name}_QUALIFICATION=1"
done

php=(php)
if [[ -n "${SDK_PHP_CI_IMAGE:-}" ]]; then
  env | grep '^DURABLE_WORKFLOW_' > "$work/env"
  php=(docker run --rm --init --network host --memory 4g --user "$(id -u):$(id -g)" --env HOME=/tmp
    --env-file "$work/env" --volume "$PWD:$PWD" --volume "$work:$work" --workdir "$PWD" "$SDK_PHP_CI_IMAGE" php)
fi
"${php[@]}" vendor/bin/phpunit --testdox --display-skipped "$@" tests/Integration
