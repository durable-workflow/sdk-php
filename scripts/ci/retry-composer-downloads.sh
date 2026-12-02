#!/usr/bin/env bash
# Sourced by run-php-container.sh. The stderr capture and backoff follow
# durable-workflow/server's reviewed scripts/ci/run-composer.sh.
composer_dependency_command() {
    while (($#)); do
        case "$1" in
            -d|--working-dir)
                (($# >= 2)) || return 1
                shift 2 ;;
            -*) shift ;;
            install|update|require) return 0 ;;
            *) return 1 ;;
        esac
    done
    return 1
}

retry_composer_downloads() (
    local errors diagnostic attempt status
    local -a statuses
    errors="$(mktemp "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/sdk-php-composer-stderr.XXXXXX")"
    trap 'rm -- "$errors"' EXIT

    # Composer can wrap the HTTP version across lines. Only select download
    # failures and veto TLS diagnostics even after a separate transient error.
    local transient='could not be downloaded \(http[[:space:]]*/[[:space:]]*[0-9.]+[[:space:]]+(429|5[0-9][0-9])([^0-9]|$)|curl error (6|7|18|28|52|55|56) while downloading https://'
    local tls='curl error (35|51|53|54|58|59|60|64|66|77|80|82|83|90|91|98)([^0-9]|$)|certificate (problem|verification|verify failed)|ssl[ _](connect|read|write|certificate|peer|error)|tls (handshake|alert|error|certificate)'

    for attempt in 1 2 3; do
        # Preserve stdout for callers and stream stderr while inspecting a copy.
        set +o errexit
        { "$@" 2>&1 1>&3 3>&- | tee "$errors" >&2 3>&-; } 3>&1
        statuses=("${PIPESTATUS[@]}")
        set -o errexit

        status=${statuses[0]}
        ((statuses[1] == 0)) || return "${statuses[1]}"
        if ((status == 0 || attempt == 3)); then
            return "$status"
        fi
        diagnostic="$(tr '[:upper:]\r\n\t' '[:lower:]   ' < "$errors")"
        if [[ "$diagnostic" =~ $tls || ! "$diagnostic" =~ $transient ]]; then
            return "$status"
        fi

        echo "Composer transient download failure (attempt $attempt of 3). Retrying in $((attempt * 20))s." >&2
        sleep "$((attempt * 20))"
    done
)
