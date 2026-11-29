#!/usr/bin/env bash
set -euo pipefail
umask 077

launcher="$(realpath -- "$0")"
image=docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
guard_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371

check_hash() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict >&2
}

fetch_tool() {
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$1" -o "$2"
    check_hash "$3" "$2"
}

program="${0##*/}"
if [[ "$program" == published-command-key-php.sh ]]; then
    [[ "$#" == 1 && "$1" == setup ]]
    tools="$(mktemp -d "${RUNNER_TEMP:?}/command-key-php.XXXXXX")"
    mkdir "$tools/bin" "$tools/runtime"
    fetch_tool https://getcomposer.org/download/2.10.3/composer.phar "$tools/runtime/composer.phar" "$composer_sha256"
    fetch_tool https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
        "$tools/unzip.deb" "$unzip_package_sha256"
    dpkg-deb --extract "$tools/unzip.deb" "$tools/debian"
    install -m 0555 "$tools/debian/usr/bin/unzip" "$tools/runtime/unzip"
    check_hash "$unzip_sha256" "$tools/runtime/unzip"
    ln -s "$launcher" "$tools/bin/php"
    ln -s "$launcher" "$tools/bin/composer"
    docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$image"
    printf 'COMMAND_KEY_PHP_TOOLS=%s\n' "$tools" >> "${GITHUB_ENV:?}"
    printf '%s\n' "$tools/bin" >> "${GITHUB_PATH:?}"
    exit
fi

tools="${COMMAND_KEY_PHP_TOOLS:?}"
consumer="${CONSUMER:?}"
[[ "$consumer" == "${COMMAND_KEY_STATE:?}/consumer" && ! -L "$consumer" ]]
check_hash "$composer_sha256" "$tools/runtime/composer.phar"
check_hash "$unzip_sha256" "$tools/runtime/unzip"
bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
: "${DW_CI_CA_SHA256:?}"
network=none
consumer_access=,readonly
mounts=()

case "$program" in
    composer)
        [[ "$#" == 1 ]]
        consumer_access=
        case "$1" in
            install)
                network=bridge
                set -- install --no-autoloader --no-scripts --no-plugins --prefer-dist --no-interaction --no-progress
                ;;
            dump-autoload)
                set -- dump-autoload --no-scripts --no-plugins --no-interaction
                ;;
            *) exit 2 ;;
        esac
        set -- /tools/composer.phar "$@"
        ;;
    php)
        [[ "$#" == 3 && "$1" == "${GITHUB_ACTION_PATH:?}/verify.php" && "$2" == "$tools/bin/composer" && "$3" == "$consumer" ]]
        check_hash "$guard_sha256" "$1"
        mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
        set -- /verify-composer.php /tools/composer.phar "$consumer"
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
    --name "${COMMAND_KEY_PHP_CONTAINER_PREFIX:-sdk-php-command-key-tools}-$program-$BASHPID" \
    --cpus 1 --memory 512m --pids-limit 96 --network "$network" --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$consumer,dst=$consumer$consumer_access" \
    --mount "type=bind,src=$tools/runtime,dst=/tools,readonly" \
    --mount "type=bind,src=$COMPOSER_HOME,dst=$COMPOSER_HOME" \
    --mount "type=bind,src=$COMPOSER_CACHE_DIR,dst=$COMPOSER_CACHE_DIR" \
    --mount "type=bind,src=$TMPDIR,dst=$TMPDIR" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PHPRC=/usr/local/etc/php/php.ini-production \
    --env PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    --env "HOME=$COMPOSER_HOME" --env COMPOSER_HOME --env COMPOSER_CACHE_DIR --env TMPDIR \
    --workdir "$consumer" "${trust[@]}" "${mounts[@]}" --entrypoint php "$image" "$@"
