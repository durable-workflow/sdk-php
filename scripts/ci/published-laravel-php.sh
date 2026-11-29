#!/usr/bin/env bash
set -euo pipefail
umask 077

image=docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
guard_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371

check_hash() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict --status
}

fetch_tool() {
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$1" -o "$2"
    check_hash "$3" "$2"
}

consumer="${LARAVEL_CONSUMER:?}"
[[ "$consumer" == "${RUNNER_TEMP:?}"/published-laravel.*/consumer && ! -L "$consumer" && -d "$consumer" ]]
state="${consumer%/consumer}"
tools="$state/tools"
program="${0##*/}"
if [[ "$program" == published-laravel-php.sh ]]; then
    [[ "$#" == 1 && "$1" == setup ]]
    mkdir "$state/bin" "$tools"
    fetch_tool https://getcomposer.org/download/2.10.3/composer.phar "$tools/composer.phar" "$composer_sha256"
    fetch_tool https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
        "$state/unzip.deb" "$unzip_package_sha256"
    dpkg-deb --extract "$state/unzip.deb" "$state/debian"
    install -m 0555 "$state/debian/usr/bin/unzip" "$tools/unzip"
    check_hash "$unzip_sha256" "$tools/unzip"
    launcher="$(realpath -- "$0")"
    ln -s "$launcher" "$state/bin/php"
    ln -s "$launcher" "$state/bin/composer"
    docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$image"
    printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
    exit
fi

check_hash "$composer_sha256" "$tools/composer.phar"
check_hash "$unzip_sha256" "$tools/unzip"
bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
check_hash "${DW_CI_CA_SHA256:?}" "$bundle"
network=none
access=,readonly
mounts=()
workdir="${GITHUB_WORKSPACE:?}"

case "$program" in
    composer)
        [[ "$#" == 1 ]]
        workdir="$consumer"
        network=bridge
        case "$1" in
            install)
                access=
                set -- install --no-scripts --no-plugins --no-interaction --prefer-dist --no-progress
                ;;
            audit) set -- audit --locked --format=json ;;
            *) exit 2 ;;
        esac
        set -- /tools/composer.phar "$@"
        ;;
    php)
        case "${1:-}" in
            "${GITHUB_ACTION_PATH:-/unused}/verify.php")
                [[ "$#" == 3 && "$2" == "$state/bin/composer" && "$3" == "$consumer" ]]
                check_hash "$guard_sha256" "$1"
                mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
                set -- /verify-composer.php /tools/composer.phar "$consumer"
                ;;
            scripts/ci/assert-installed-version.php) [[ "$#" == 4 && "$2" == "$consumer" ]] ;;
            tests/compat/laravel.php|tests/compat/laravel-config-cache.php)
                [[ "$#" == 2 && "$2" == "$consumer/vendor/autoload.php" ]]
                ;;
            *) exit 2 ;;
        esac
        ;;
    *) exit 2 ;;
esac

trust=()
for variable in DW_CI_CA_SHA256 SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH REQUESTS_CA_BUNDLE PIP_CERT; do
    if [[ -v "$variable" ]]; then
        trust+=(--env "$variable")
    fi
done

exec docker run --rm --init --pull never --platform linux/amd64 --read-only --tmpfs /tmp:rw,nosuid,nodev,size=64m \
    --name "${PUBLISHED_LARAVEL_CONTAINER_PREFIX:-sdk-php-published-laravel}-$program-$BASHPID" \
    --cpus 1 --memory 512m --pids-limit 96 --network "$network" --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$GITHUB_WORKSPACE,dst=$GITHUB_WORKSPACE,readonly" \
    --mount "type=bind,src=$consumer,dst=$consumer$access" \
    --mount "type=bind,src=$tools,dst=/tools,readonly" \
    --mount "type=bind,src=$COMPOSER_HOME,dst=$COMPOSER_HOME" \
    --mount "type=bind,src=$COMPOSER_CACHE_DIR,dst=$COMPOSER_CACHE_DIR" \
    --mount "type=bind,src=$TMPDIR,dst=$TMPDIR" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PHPRC=/usr/local/etc/php/php.ini-production \
    --env PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    --env "HOME=$COMPOSER_HOME" --env COMPOSER_HOME --env COMPOSER_CACHE_DIR --env TMPDIR \
    --env DURABLE_WORKFLOW_CLIENT_TOKEN --env DURABLE_WORKFLOW_WORKER_TOKEN \
    --workdir "$workdir" "${trust[@]}" "${mounts[@]}" --entrypoint php "$image" "$@"
