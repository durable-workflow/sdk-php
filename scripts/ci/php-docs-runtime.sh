#!/usr/bin/env bash
set -euo pipefail
umask 077

launcher="$(realpath -- "$0")"
tooling="$(cd "$(dirname "$launcher")/../.." && pwd -P)"
source="${GITHUB_WORKSPACE:?}"
state="${COMPOSER_HOME:?}"
state="${state%/home}"
[[ "$tooling" == "${RUNNER_TEMP:?}/docs-tooling" ]]
[[ "$state" == "$RUNNER_TEMP"/php-docs-composer-* && "$(realpath -e -- "$state")" == "$state" ]]
[[ "$COMPOSER_HOME" == "$state/home" ]]
[[ "$(realpath -e -- "$source")" == "$source" ]]

image=docker.io/library/php@sha256:5b8dd5a1c0930ff7757e8817d3ebbfc24d2ebddc4a158814776e8846af0ab347
tools="$state/tools"
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
verifier_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371
program="${0##*/}"

check_hash() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict --status
}

fetch_tool() {
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$1" -o "$2"
    check_hash "$3" "$2"
}

if [[ "$program" == php-docs-runtime.sh && "${1:-}" == setup ]]; then
    [[ "$#" == 1 ]]
    check_hash "${DW_CI_CA_SHA256:?}" "${COMPOSER_CAFILE:?}"
    mkdir "$state/bin" "$tools"
    fetch_tool https://getcomposer.org/download/2.10.3/composer.phar "$tools/composer.phar" "$composer_sha256"
    chmod 0500 "$tools/composer.phar"
    fetch_tool https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
        "$state/unzip.deb" "$unzip_package_sha256"
    dpkg-deb --extract "$state/unzip.deb" "$state/debian"
    install -m 0500 "$state/debian/usr/bin/unzip" "$tools/unzip"
    check_hash "$unzip_sha256" "$tools/unzip"
    docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$image"
    image_id="$(docker image inspect --format '{{.Id}}' "$image")"
    [[ "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]
    ln -s "$launcher" "$state/bin/php"
    ln -s "$launcher" "$state/bin/composer"
    printf 'DOCS_PHP_IMAGE=%s\n' "$image_id" >> "${GITHUB_ENV:?}"
    printf 'DOCS_PHP_LAUNCHER=%s\n' "$launcher" >> "$GITHUB_ENV"
    printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
    exit
fi

check_hash "$composer_sha256" "$tools/composer.phar"
check_hash "$unzip_sha256" "$tools/unzip"
[[ "${DOCS_PHP_IMAGE:?}" =~ ^sha256:[0-9a-f]{64}$ ]]
[[ "$(docker image inspect --format '{{.Id}}' "$image")" == "$DOCS_PHP_IMAGE" ]]
common=(--rm --init --pull never --platform linux/amd64 --read-only
    --name "${DOCS_PHP_CONTAINER_PREFIX:-sdk-php-docs}-$program-$BASHPID"
    --cpus 2 --memory 1g --pids-limit 128 --cap-drop ALL --security-opt no-new-privileges
    --user "$(id -u):$(id -g)" --env PHPRC=/usr/local/etc/php/php.ini-production
    --mount "type=bind,src=$tools,dst=/tools,readonly")

if [[ "$program" == php-docs-runtime.sh ]]; then
    [[ "$#" == 1 && "$1" == identity ]]
    exec docker run "${common[@]}" --network none --entrypoint php "$DOCS_PHP_IMAGE" -r '
        if (PHP_VERSION !== "8.3.37" || PHP_SAPI !== "cli"
            || php_ini_loaded_file() !== "/usr/local/etc/php/php.ini-production"
            || extension_loaded("xdebug") || extension_loaded("pcov")) {
            throw new RuntimeException("Unexpected documentation PHP profile");
        }
        $modules = get_loaded_extensions();
        sort($modules);
        echo json_encode([
            "image" => $argv[1],
            "version" => PHP_VERSION,
            "php" => hash_file("sha256", PHP_BINARY),
            "ini" => hash_file("sha256", php_ini_loaded_file()),
            "scanned_ini" => php_ini_scanned_files(),
            "modules" => $modules,
            "composer" => hash_file("sha256", "/tools/composer.phar"),
            "unzip" => hash_file("sha256", "/tools/unzip"),
        ], JSON_THROW_ON_ERROR), PHP_EOL;
    ' "$DOCS_PHP_IMAGE"
fi

bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
check_hash "${DW_CI_CA_SHA256:?}" "$bundle"
network=none
access=,readonly
workdir="$tooling"
doc_build=
mounts=()
variables=()
case "$program" in
    composer)
        [[ "$#" == 4 && "$1" == "--working-dir=$tooling" && "$2" == install &&
            "$3" == --no-interaction && "$4" == --prefer-dist ]]
        access=
        network=bridge
        set -- /tools/composer.phar "$@"
        ;;
    php)
        case "${1:-}" in
            -l)
                [[ "$#" == 2 && "$2" == "$source/"*.php && -f "$2" && "$(realpath -e -- "$2")" == "$2" ]]
                mounts+=(--mount "type=bind,src=$2,dst=/lint.php,readonly")
                set -- -l /lint.php
                ;;
            "${GITHUB_ACTION_PATH:-/unused}/verify.php")
                [[ "$#" == 3 && "$2" == "$state/bin/composer" && "$(realpath -e -- "$3")" == "$tooling" ]]
                check_hash "$verifier_sha256" "$1"
                mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
                set -- /verify-composer.php /tools/composer.phar "$tooling"
                ;;
            "$tooling/vendor/bin/phpdoc")
                workdir="${DOCS_PRESENTATION_DIRECTORY:-$source}"
                doc_build='write'
                set -- -d memory_limit=768M "$@"
                ;;
            "$tooling/scripts/finalize-api-reference.php")
                [[ "$#" == 2 && "$2" == build/api ]]
                workdir="$source"
                doc_build='write'
                mounts+=(--mount "type=bind,src=$source/docs/portal,dst=$source/docs/portal,readonly")
                variables+=(--env DOCS_PORTAL_DIRECTORY)
                ;;
            "$tooling/scripts/check-docs-analytics.php")
                [[ "$#" == 2 ]]
                variables+=(--env DOCS_TEMPLATE_DIRECTORY)
                if [[ "$2" == build/site ]]; then
                    workdir="$source"
                    doc_build='read'
                    variables+=(--env CLOUDFLARE_WEB_ANALYTICS_TOKEN)
                else
                    fixture="${2%/site}"
                    [[ "$2" == "$state/tmp/"*/site && "$(realpath -e -- "$fixture")" == "$fixture" &&
                        "${DOCS_SOURCE_DIRECTORY:-}" == "$fixture/sdk" ]]
                    mounts+=(--mount "type=bind,src=$fixture,dst=$fixture,readonly")
                    variables+=(--env DOCS_SOURCE_DIRECTORY)
                fi
                ;;
            *) exit 2 ;;
        esac
        ;;
    *) exit 2 ;;
esac
if [[ -n "$doc_build" ]]; then
    mkdir -p "$source/build"
    [[ "$(realpath -e -- "$source/build")" == "$source/build" ]]
    output_access=,readonly
    if [[ "$doc_build" == write ]]; then output_access=; fi
    mounts+=(--mount "type=bind,src=$source/src,dst=$source/src,readonly"
        --mount "type=bind,src=$source/.phpdoc,dst=$source/.phpdoc,readonly"
        --mount "type=bind,src=$source/build,dst=$source/build$output_access")
    variables+=(--env "DOCS_SOURCE_DIRECTORY=$source")
    if [[ -n "${DOCS_PRESENTATION_DIRECTORY:-}" ]]; then
        presentation="$RUNNER_TEMP/docs-presentation"
        [[ "$DOCS_PRESENTATION_DIRECTORY" == "$presentation" && "$(realpath -e -- "$presentation")" == "$presentation" ]]
        mounts+=(--mount "type=bind,src=$presentation,dst=$presentation,readonly")
    fi
fi

exec docker run "${common[@]}" --network "$network" --workdir "$workdir" \
    --mount "type=bind,src=$tooling,dst=$tooling$access" \
    --mount "type=bind,src=$state/home,dst=$state/home" \
    --mount "type=bind,src=$state/cache,dst=$state/cache" \
    --mount "type=bind,src=$state/tmp,dst=/tmp" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env "PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    --env "HOME=$state/home" --env "COMPOSER_HOME=$state/home" --env "COMPOSER_CACHE_DIR=$state/cache" --env TMPDIR=/tmp \
    --env DW_CI_CA_SHA256 --env SSL_CERT_FILE --env SSL_CERT_DIR --env COMPOSER_CAFILE --env COMPOSER_CAPATH \
    --env CURL_CA_BUNDLE --env GIT_SSL_CAINFO --env GIT_SSL_CAPATH --env REQUESTS_CA_BUNDLE --env PIP_CERT \
    "${mounts[@]}" "${variables[@]}" --entrypoint php "$DOCS_PHP_IMAGE" "$@"
