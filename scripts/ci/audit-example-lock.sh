#!/usr/bin/env bash
set -euo pipefail
umask 077

: "${COMPOSER_CAFILE:?Use the authenticated CI CA bundle}"
: "${COMPOSER_CAPATH:?Use the authenticated CI additional-root directory}"
: "${DW_CI_CA_SHA256:?Use the authenticated CI CA digest}"

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
tools=$(mktemp -d)
trap 'rm -f -- "$tools/composer.phar" "$tools/verify.php"; rmdir -- "$tools"' EXIT

php_image='docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8'
trust_source=242c2a7fb23459db2e1ada5f84dbee6d61d9b1e5
curl_options=(--fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45)
curl "${curl_options[@]}" --max-filesize 8388608 \
    https://getcomposer.org/download/2.10.3/composer.phar -o "$tools/composer.phar"
curl "${curl_options[@]}" --max-filesize 65536 \
    "https://raw.githubusercontent.com/durable-workflow/.github/$trust_source/.github/actions/verify-composer-trust/verify.php" \
    -o "$tools/verify.php"

docker run --rm --init --name "${PHP_AUDIT_CONTAINER_PREFIX:-sdk-php-example-lock-audit}-$$" \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    --cpus 1 --memory 256m --pids-limit 64 --user "$(id -u):$(id -g)" \
    --tmpfs /tmp:rw,nosuid,nodev,size=64m,mode=1777 \
    --mount "type=bind,src=$root/examples/laravel-http,dst=/example,readonly" \
    --mount "type=bind,src=$tools,dst=/tools,readonly" \
    --mount "type=bind,src=$COMPOSER_CAFILE,dst=$COMPOSER_CAFILE,readonly" \
    --mount "type=bind,src=$COMPOSER_CAPATH,dst=$COMPOSER_CAPATH,readonly" \
    --env DW_CI_CA_SHA256 --env COMPOSER_CAFILE --env COMPOSER_CAPATH \
    --env SSL_CERT_FILE --env SSL_CERT_DIR --env CURL_CA_BUNDLE \
    --env GIT_SSL_CAINFO --env GIT_SSL_CAPATH \
    --env COMPOSER_HOME=/tmp/composer --env COMPOSER_CACHE_DIR=/tmp/composer-cache \
    --workdir /example --entrypoint sh "$php_image" -ec '
        cd /tools
        sha256sum --check --strict <<"SHA256"
7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6  composer.phar
d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371  verify.php
SHA256
        cd /example
        php -c /usr/local/etc/php/php.ini-production /tools/verify.php /tools/composer.phar .
        exec php -c /usr/local/etc/php/php.ini-production /tools/composer.phar \
            audit --locked --no-plugins --no-scripts --no-interaction
    '
