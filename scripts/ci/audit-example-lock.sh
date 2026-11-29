#!/usr/bin/env bash
set -euo pipefail
umask 077

composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
verifier_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371

verify_sha256() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict
}

if [[ "${0##*/}" == audit-example-lock.sh ]]; then
    root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
    state="$(mktemp -d "${RUNNER_TEMP:?Private CI temporary directory is required}/example-audit.XXXXXX")"
    mkdir "$state/bin" "$state/tools"
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 \
        https://getcomposer.org/download/2.10.3/composer.phar -o "$state/tools/composer.phar"
    verify_sha256 "$composer_sha256" "$state/tools/composer.phar"
    ln -s "$root/scripts/ci/audit-example-lock.sh" "$state/bin/php"
    ln -s "$root/scripts/ci/audit-example-lock.sh" "$state/bin/composer"
    printf 'SDK_EXAMPLE_AUDIT_ROOT=%s\nSDK_EXAMPLE_AUDIT_STATE=%s\n' "$root" "$state" >> "${GITHUB_ENV:?}"
    printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
    exit
fi

root="${SDK_EXAMPLE_AUDIT_ROOT:?}"
state="${SDK_EXAMPLE_AUDIT_STATE:?}"
project="$root/examples/laravel-http"
image=docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8
bundle="${COMPOSER_CAFILE:?The authenticated CI bundle is required}"
roots="${COMPOSER_CAPATH:?The empty CI root directory is required}"
: "${DW_CI_CA_SHA256:?The authenticated CI bundle digest is required}"
test -f "$project/composer.lock"
verify_sha256 "$composer_sha256" "$state/tools/composer.phar"

case "${0##*/}" in
    php)
        guard="${GITHUB_ACTION_PATH:?Use the approved live Composer trust action}/verify.php"
        [[ "$#" -eq 3 && "$1" == "$guard" && "$2" == "$state/bin/composer" && "$3" == examples/laravel-http ]]
        verify_sha256 "$verifier_sha256" "$guard"
        controls=(--network none --mount "type=bind,src=$guard,dst=/verify.php,readonly")
        command=(php /verify.php /tools/composer.phar /example)
        ;;
    composer)
        [[ "$(pwd -P)" == "$project" && "$*" == 'audit --locked --no-plugins --no-scripts --no-interaction' ]]
        controls=(--network bridge)
        command=(php /tools/composer.phar "$@")
        ;;
    *)
        echo 'Invoke this launcher through the approved verifier or the locked audit.' >&2
        exit 2
        ;;
esac

trust=()
for variable in DW_CI_CA_SHA256 SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH REQUESTS_CA_BUNDLE PIP_CERT NPM_CONFIG_CAFILE \
    CARGO_HTTP_CAINFO CARGO_HTTP_PROXY_CAINFO; do
    if [[ -v "$variable" ]]; then
        trust+=(--env "$variable")
    fi
done

scratch="$(mktemp -d "$state/container.XXXXXX")"
cleanup() {
    local container=""
    if [[ -f "$scratch/id" ]]; then
        read -r container < "$scratch/id" || true
        if [[ "$container" =~ ^[a-f0-9]{64}$ ]]; then
            docker rm -f "$container" >/dev/null 2>&1 || true
        fi
    fi
    rm -rf -- "$scratch"
}
trap cleanup EXIT
docker run --rm --init --read-only --tmpfs /tmp:rw,nosuid,nodev,size=96m \
    --name "${SDK_EXAMPLE_AUDIT_CONTAINER_NAME:-sdk-php-example-lock-audit-$BASHPID}" \
    --cidfile "$scratch/id" --cpus 1 --memory 512m --pids-limit 96 \
    --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$project,dst=/example,readonly" \
    --mount "type=bind,src=$state/tools,dst=/tools,readonly" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PHPRC=/usr/local/etc/php/php.ini-production \
    --env COMPOSER_HOME=/tmp/composer --env COMPOSER_CACHE_DIR=/tmp/composer-cache \
    "${trust[@]}" "${controls[@]}" --workdir /example --entrypoint "${command[0]}" "$image" "${command[@]:1}"
