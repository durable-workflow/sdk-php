#!/usr/bin/env sh
set -eu

apt_with_network_retry() (
    diagnostics="$(mktemp)"
    trap 'rm -f -- "$diagnostics"' EXIT

    for attempt in 1 2 3; do
        # Every attempt starts a new APT process with its internal retries off.
        if LC_ALL=C apt-get -o Acquire::Retries=0 "$@" 2>"$diagnostics"; then
            cat "$diagnostics" >&2
            exit
        else
            status=$?
        fi
        cat "$diagnostics" >&2
        if [ "$status" -ne 100 ] || [ "$attempt" -eq 3 ]; then
            exit "$status"
        fi

        # An unrelated diagnostic such as a signature or hash failure vetoes
        # the retry even when APT also reports a transport failure.
        if ! awk '
            /^[EW]: Failed to fetch https?:\/\/[^[:space:]]+[[:space:]]+/ {
                sub(/^[EW]: Failed to fetch https?:\/\/[^[:space:]]+[[:space:]]+/, "")
                sub(/[[:space:]]+\[IP: [^]]+\]$/, "")
                if ($0 ~ /^Error reading from server - read \(104: Connection reset by peer\)$/ ||
                    $0 ~ /^Temporary failure resolving \047[^\047]+\047$/ ||
                    $0 == "Connection timed out") {
                    network = 1
                    next
                }
                failed = 1
                next
            }
            /^E: Unable to fetch some archives, maybe run apt-get update or try with --fix-missing\?$/ { next }
            /^[EW]: Some index files failed to download\. They have been ignored, or old ones used instead\.$/ { next }
            /^[EW]:/ { failed = 1 }
            END { exit !network || failed }
        ' "$diagnostics"; then
            exit "$status"
        fi

        for partial in /var/cache/apt/archives/partial /var/lib/apt/lists/partial; do
            if [ -d "$partial" ]; then
                find "$partial" -mindepth 1 -delete
            fi
        done
        printf 'APT transport failure (attempt %s of 3). Retrying in 5s.\n' "$attempt" >&2
        sleep 5
    done
)

inputs="${1:?Brotli verification input directory is required.}"
shift
version="$(cat "$inputs/version")"
test -n "$version"

apt_with_network_retry --error-on=any update
apt_with_network_retry install -y --no-install-recommends \
    "libbrotli1=$version" "libbrotli-dev=$version" "$@"
