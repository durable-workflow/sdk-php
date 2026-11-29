#!/usr/bin/env bash
set -euo pipefail
umask 077

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
project="$root/examples/laravel-http"
image=docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8
verifier_revision=242c2a7fb23459db2e1ada5f84dbee6d61d9b1e5
bundle="${COMPOSER_CAFILE:?The authenticated CI bundle is required}"
roots="${COMPOSER_CAPATH:?The empty CI root directory is required}"
: "${DW_CI_CA_SHA256:?The authenticated CI bundle digest is required}"
test -f "$project/composer.lock"
tools="$(mktemp -d "${TMPDIR:?Private CI temporary directory is required}/example-audit.XXXXXX")"

cleanup() {
    local container=""
    if [[ -f "$tools/container-id" ]]; then
        read -r container < "$tools/container-id" || true
        if [[ "$container" =~ ^[a-f0-9]{64}$ ]]; then
            docker rm -f "$container" >/dev/null 2>&1 || true
        fi
    fi
    rm -rf -- "$tools"
}
trap cleanup EXIT

curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 \
    https://getcomposer.org/download/2.10.3/composer.phar -o "$tools/composer.phar"
curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 \
    "https://raw.githubusercontent.com/durable-workflow/.github/$verifier_revision/.github/actions/verify-composer-trust/verify.php" \
    -o "$tools/verify.php"
(
    cd "$tools"
    sha256sum --check --strict <<'SHA'
7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6  composer.phar
d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371  verify.php
SHA
)

trust=()
for variable in DW_CI_CA_SHA256 SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH REQUESTS_CA_BUNDLE PIP_CERT NPM_CONFIG_CAFILE \
    CARGO_HTTP_CAINFO CARGO_HTTP_PROXY_CAINFO; do
    if [[ -v "$variable" ]]; then
        trust+=(--env "$variable")
    fi
done

docker run --rm --init --read-only --tmpfs /tmp:rw,nosuid,nodev,size=96m \
    --name "${SDK_EXAMPLE_AUDIT_CONTAINER_NAME:-sdk-php-example-lock-audit-$BASHPID}" \
    --cidfile "$tools/container-id" --cpus 1 --memory 512m --pids-limit 96 \
    --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$project,dst=/example,readonly" \
    --mount "type=bind,src=$tools,dst=/tools,readonly" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PHPRC=/usr/local/etc/php/php.ini-production \
    --env COMPOSER_HOME=/tmp/composer --env COMPOSER_CACHE_DIR=/tmp/composer-cache \
    "${trust[@]}" --workdir /example --entrypoint sh "$image" -ec '
        php /tools/verify.php /tools/composer.phar /example
        exec php /tools/composer.phar audit --locked --no-plugins --no-scripts --no-interaction
    '
