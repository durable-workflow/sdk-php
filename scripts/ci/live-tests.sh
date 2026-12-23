#!/usr/bin/env bash
# Run the live tests against the development Server of a released dw.
#
#   scripts/ci/live-tests.sh DW [phpunit arguments]
#
# DW is the program. Tests that need a specially prepared Server skip themselves.
# With SDK_PHP_CI_IMAGE, which setup-php-container.sh sets, PHP runs in that image.
set -euo pipefail

dw="$1"; shift
url=http://127.0.0.1:8080
work="$(mktemp -d)"
printf 'test-token\n' > "$work/token"
chmod 600 "$work/token"

# SQLITE_TMPDIR: on a busy disk, SQLite's temporary files stop all writes for
# seconds (durable-workflow/server#2102). The two history limits are the ones that
# NativeTimeoutCleanupHistoryBudgetTest needs.
SQLITE_TMPDIR=/dev/shm DW_WORKFLOW_TASK_TIMEOUT=10 \
  DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=40 DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=20 \
  "$dw" server:start-dev --port=8080 --data-dir="$work/data" --token-file="$work/token" > "$work/server.log" 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null || true; tail -n 60 "$work/server.log"; rm -rf "$work"' EXIT
for _ in $(seq 1 60); do
  if curl --fail --silent "$url/api/ready" > /dev/null; then break; fi
  sleep 1
done
curl --fail --silent --show-error "$url/api/ready" > /dev/null

mkdir "$work/payloads"
export DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT="$work/payloads"
for name in RUNTIME SERVER SCOPED_ABANDON SCOPES SCOPE_WAITS SELECTION_PAIRS SESSION_CAPABILITIES TIMEOUT_CLEANUP; do
  export "DURABLE_WORKFLOW_${name}_URL=$url"
done
for name in AUTH CLIENT WORKER; do
  export "DURABLE_WORKFLOW_${name}_TOKEN=test-token"
done
for name in ACTIVITY_FAILURE CHILD_POLICY CONDITION_CLOCK CONTINUATION_V2 COOPERATIVE EXTERNAL_PAYLOAD; do
  export "DURABLE_WORKFLOW_${name}_QUALIFICATION=1"
done

php=(php)
if [[ -n "${SDK_PHP_CI_IMAGE:-}" ]]; then
  env | grep '^DURABLE_WORKFLOW_' > "$work/env"
  php=(docker run --rm --init --network host --memory 4g --user "$(id -u):$(id -g)" --env HOME=/tmp
    --env-file "$work/env" --volume "$PWD:$PWD" --volume "$work:$work" --workdir "$PWD" "$SDK_PHP_CI_IMAGE" php)
fi
"${php[@]}" vendor/bin/phpunit --testdox --display-skipped "$@" tests/Integration
