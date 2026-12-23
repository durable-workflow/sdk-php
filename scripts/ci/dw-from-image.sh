#!/bin/sh
# Stands in for `dw server:start-dev` with the Server image of the guides, because the `dw` with
# that Server may be released after this SDK. run-first-install.py puts it in place of the download.
set -eu
[ "${1:-}" = server:start-dev ] || { echo "Only server:start-dev is there." >&2; exit 2; }
docker run --rm --name dw-from-image -p 127.0.0.1:8080:8080 -e DW_AUTH_DRIVER=none "$DW_FROM_IMAGE" &
trap 'docker stop dw-from-image >/dev/null 2>&1; exit 0' INT TERM
until curl -sf http://localhost:8080/api/ready >/dev/null; do kill -0 $! || exit 1; sleep 1; done
echo "listening on http://localhost:8080"
wait
