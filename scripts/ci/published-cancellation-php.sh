#!/usr/bin/env bash
set -euo pipefail
umask 077

launcher="$(realpath -- "$0")"
root="$(cd "$(dirname "$launcher")/../.." && pwd -P)"
[[ "$root" == "${GITHUB_WORKSPACE:?}" ]]
state="${PUBLISHED_CANCELLATION_STATE:?}"
[[ "$state" == "${RUNNER_TEMP:?}"/published-cancellation.* && "$(realpath -e -- "$state")" == "$state" ]]
consumer="$root/build/consumer"
tools="$state/tools"
bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
program="${0##*/}"
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
verifier_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371
rust_image=docker.io/library/rust@sha256:878ca0e8df1305dcbbfffac5bb908cce6a4bc5f6b629c518e7112645ee8851d4

check_hash() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict --status
}

fetch_tool() {
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$1" -o "$2"
    check_hash "$3" "$2"
}

check_hash "${DW_CI_CA_SHA256:?}" "$bundle"
[[ "$(realpath -e -- "$consumer")" == "$consumer" ]]

prefix="${PUBLISHED_CANCELLATION_CONTAINER_PREFIX:-sdk-php-published-cancellation}"
common=(--rm --init --pull never --platform linux/amd64 --read-only
    --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)"
    --mount "type=bind,src=$bundle,dst=$bundle,readonly"
    --mount "type=bind,src=$roots,dst=$roots,readonly"
    --mount "type=bind,src=$state/tmp,dst=$state/tmp"
    --env "TMPDIR=$state/tmp")

if [[ "$program" == published-cancellation-php.sh ]]; then
    case "${1:-}" in
        setup)
            [[ "$#" == 1 ]]
            mkdir "$state/bin" "$tools" "$state/cargo"
            fetch_tool https://getcomposer.org/download/2.10.3/composer.phar "$tools/composer.phar" "$composer_sha256"
            chmod 0500 "$tools/composer.phar"
            fetch_tool https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
                "$state/unzip.deb" "$unzip_package_sha256"
            dpkg-deb --extract "$state/unzip.deb" "$state/debian"
            install -m 0500 "$state/debian/usr/bin/unzip" "$tools/unzip"
            check_hash "$unzip_sha256" "$tools/unzip"
            image="sdk-php-published-cancellation:${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
            docker build --platform linux/amd64 --network none --tag "$image" - < "$root/docker/php-ci/Dockerfile.published-cancellation"
            image_id="$(docker image inspect --format '{{.Id}}' "$image")"
            [[ "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]
            docker image inspect "$rust_image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$rust_image"
            ln -s "$launcher" "$state/bin/php"
            ln -s "$launcher" "$state/bin/composer"
            printf 'PUBLISHED_CANCELLATION_PHP_IMAGE=%s\n' "$image_id" >> "${GITHUB_ENV:?}"
            printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
            exit
            ;;
        cargo)
            shift
            case "${1:-}" in
                generate-lockfile|fetch) network=bridge ;;
                build) network=none ;;
                *) exit 2 ;;
            esac
            worker="$root/build/rust-worker"
            [[ "$(realpath -e -- "$worker")" == "$worker" ]]
            toolchain=/usr/local/rustup/toolchains/1.86.0-x86_64-unknown-linux-gnu/bin
            exec docker run "${common[@]}" --name "$prefix-cargo-$BASHPID" \
                --cpus 2 --memory 3g --pids-limit 256 --network "$network" \
                --mount "type=bind,src=$worker,dst=$worker" \
                --mount "type=bind,src=$state/cargo,dst=$state/cargo" \
                --env "PATH=$toolchain:/usr/bin:/bin" --env "CARGO_HOME=$state/cargo" \
                --env "CARGO_HTTP_SSL_CAINFO=$bundle" --env "SSL_CERT_FILE=$bundle" --env "SSL_CERT_DIR=$roots" \
                --workdir "$root" --entrypoint "$toolchain/cargo" "$rust_image" "$@"
            ;;
        test) [[ "$#" == 1 ]] ;;
        *) exit 2 ;;
    esac
fi

[[ "${PUBLISHED_CANCELLATION_PHP_IMAGE:?}" =~ ^sha256:[0-9a-f]{64}$ ]]
check_hash "$composer_sha256" "$tools/composer.phar"
check_hash "$unzip_sha256" "$tools/unzip"
network=none
access=,readonly
mounts=()
input=()
variables=()
case "$program" in
    composer)
        case "${1:-}" in
            init) access= ;;
            require) network=bridge; access= ;;
            *) exit 2 ;;
        esac
        set -- /tools/composer.phar "$@"
        ;;
    php)
        case "${1:-}" in
            "${GITHUB_ACTION_PATH:-/unused}/verify.php")
                [[ "$#" == 3 && "$2" == "$state/bin/composer" && "$(realpath -e -- "$3")" == "$consumer" ]]
                check_hash "$verifier_sha256" "$1"
                mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
                set -- /verify-composer.php /tools/composer.phar "$consumer"
                ;;
            -r) [[ "$#" == 2 ]] ;;
            build/dw.phar)
                [[ "$#" == 2 && "$2" == --version ]]
                mounts+=(--mount "type=bind,src=$root/$1,dst=$root/$1,readonly")
                ;;
            '')
                [[ "$#" == 0 ]]
                input=(--interactive)
                if [[ -f "$root/build/cluster-info.json" ]]; then
                    mounts+=(--mount "type=bind,src=$root/build/cluster-info.json,dst=$root/build/cluster-info.json,readonly")
                fi
                variables+=(--env PHP_SDK_VERSION --env SERVER_VERSION)
                ;;
            *) exit 2 ;;
        esac
        ;;
    published-cancellation-php.sh)
        network=host
        binary="${DURABLE_WORKFLOW_POLYGLOT_RUST_BINARY:?}"
        [[ "$binary" == "$root/build/rust-worker/target/"*/dw-polyglot-cancellation-activity && "$(realpath -e -- "$binary")" == "$binary" && -x "$binary" ]]
        [[ "${DURABLE_WORKFLOW_RUNTIME_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
        for file in build/dw.phar build/python-packages tests/Integration/CooperativeCancellationTest.php \
            tests/Integration/polyglot-python.py tests/Integration/ActivityLeaseObservationTransport.php; do
            mounts+=(--mount "type=bind,src=$root/$file,dst=$root/$file,readonly")
        done
        mounts+=(--mount "type=bind,src=$binary,dst=$binary,readonly"
            --mount "type=bind,src=$root/build/published-evidence,dst=$root/build/published-evidence"
            --mount "type=bind,src=$root/build/published-cancellation.xml,dst=$root/build/published-cancellation.xml")
        variables+=(--env PYTHONNOUSERSITE=1 --env PYTHONDONTWRITEBYTECODE=1 --env PYTHONSAFEPATH=1
            --env "PYTHONPATH=$root/build/python-packages"
            --env DURABLE_WORKFLOW_POLYGLOT_PYTHON_BINARY=/usr/local/bin/python3.12
            --env DURABLE_WORKFLOW_POLYGLOT_RUST_BINARY --env DURABLE_WORKFLOW_CANCELLATION_CLI_BINARY
            --env DURABLE_WORKFLOW_POLYGLOT_ARTIFACT_DIRECTORY --env DURABLE_WORKFLOW_RUNTIME_URL
            --env DURABLE_WORKFLOW_AUTH_TOKEN --env DURABLE_WORKFLOW_COOPERATIVE_QUALIFICATION
            --env DURABLE_WORKFLOW_PUBLISHED_CANCELLATION_QUALIFICATION --env DURABLE_WORKFLOW_POLYGLOT_QUALIFICATION)
        set -- build/consumer/vendor/bin/phpunit --no-configuration --bootstrap build/consumer/vendor/autoload.php \
            --filter testPolyglotCascadeRecoversPhpCleanupWithinOriginalThirtySeconds tests/Integration/CooperativeCancellationTest.php \
            --fail-on-warning --fail-on-skipped --log-junit build/published-cancellation.xml
        ;;
    *) exit 2 ;;
esac

exec docker run "${common[@]}" "${input[@]}" --name "$prefix-php-$BASHPID" \
    --cpus 1.5 --memory 768m --pids-limit 128 --network "$network" \
    --mount "type=bind,src=$consumer,dst=$consumer$access" \
    --mount "type=bind,src=$tools,dst=/tools,readonly" \
    --mount "type=bind,src=$state/home,dst=$state/home" \
    --mount "type=bind,src=$state/cache,dst=$state/cache" \
    --env "PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    --env "HOME=$state/home" --env "COMPOSER_HOME=$state/home" --env "COMPOSER_CACHE_DIR=$state/cache" \
    --env DW_CI_CA_SHA256 --env SSL_CERT_FILE --env SSL_CERT_DIR --env COMPOSER_CAFILE --env COMPOSER_CAPATH \
    --env CURL_CA_BUNDLE --env GIT_SSL_CAINFO --env GIT_SSL_CAPATH --env REQUESTS_CA_BUNDLE --env PIP_CERT \
    --workdir "$root" "${variables[@]}" "${mounts[@]}" --entrypoint php "$PUBLISHED_CANCELLATION_PHP_IMAGE" "$@"
