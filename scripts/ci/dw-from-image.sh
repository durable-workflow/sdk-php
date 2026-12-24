#!/bin/sh
# Stands in for `dw server:start-dev` with the Server image of the guides, because the `dw` with
# that Server may be released after this SDK. run-first-install.py puts it in place of the download.
# The settings are those of `dw server:start-dev`: its token, and Avro JSON on.
set -eu
[ "${1:-}" = server:start-dev ] || { echo "Only server:start-dev is there." >&2; exit 2; }
set --
for name in ACTIVITY_ARGUMENTS ACTIVITY_WORKER_INPUT STRICT_ACTIVITY_WORKERS WORKFLOW_WORKER_INPUT \
    WORKFLOW_TASK_RESPONSES STRICT_WORKFLOW_WORKERS SIGNAL_INPUT UPDATE_INPUT MESSAGE_STREAM_INPUT; do
  set -- "$@" -e "DW_AVRO_JSON_${name}_ENABLED=true"
done
docker run --rm --name dw-from-image -p 127.0.0.1:8080:8080 -e DW_AUTH_TOKEN=dev-token "$@" "$DW_FROM_IMAGE" &
trap 'docker stop dw-from-image >/dev/null 2>&1; exit 0' INT TERM
until curl -sf http://localhost:8080/api/ready >/dev/null; do kill -0 $! || exit 1; sleep 1; done
echo "listening on http://localhost:8080"
wait
