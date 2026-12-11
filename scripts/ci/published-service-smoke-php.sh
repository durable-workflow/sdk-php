#!/usr/bin/env bash
set -euo pipefail
umask 077

launcher="$(realpath -- "$0")"
root="$(cd "$(dirname "$launcher")/../.." && pwd)"
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
verifier_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371

check_hash() {
    local expected_hash="$1" path="$2"
    printf '%s  %s\n' "$expected_hash" "$path" | sha256sum --check --strict --status
}

fetch_tool() {
    local url="$1" output="$2" expected_hash="$3"
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$url" -o "$output"
    check_hash "$expected_hash" "$output"
}

bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
check_hash "${DW_CI_CA_SHA256:?}" "$bundle"
state="${SDK_PHP_SMOKE_STATE:?}"
[[ "$state" == "${RUNNER_TEMP:?}"/sdk-php-service-smoke.* && "$(realpath -e -- "$state")" == "$state" ]]
consumer="$state/consumer"
tools="$state/tools"
program="${0##*/}"

if [[ "$program" == published-service-smoke-php.sh ]]; then
    [[ "$#" == 1 ]]
    case "$1" in
        setup|setup-service|setup-published-service) mode=service ;;
        setup-history-limit|setup-history-transaction-limit) mode=history-limit ;;
        setup-worker-metrics) mode=worker-metrics ;;
        *) exit 2 ;;
    esac
    mkdir "$state/bin" "$tools"
    printf '%s\n' "$mode" > "$state/runtime-mode"
    fetch_tool https://getcomposer.org/download/2.10.3/composer.phar "$tools/composer.phar" "$composer_sha256"
    chmod 0500 "$tools/composer.phar"
    fetch_tool https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
        "$state/unzip.deb" "$unzip_package_sha256"
    dpkg-deb --extract "$state/unzip.deb" "$state/debian"
    install -m 0500 "$state/debian/usr/bin/unzip" "$tools/unzip"
    check_hash "$unzip_sha256" "$tools/unzip"
    image="sdk-php-service-smoke:${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
    docker build --platform linux/amd64 --network none --tag "$image" - < "$root/docker/php-ci/Dockerfile.published-service-smoke"
    image_id="$(docker image inspect --format '{{.Id}}' "$image")"
    [[ "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]
    ln -s "$launcher" "$state/bin/php"
    ln -s "$launcher" "$state/bin/composer"
    printf 'SDK_PHP_SMOKE_IMAGE=%s\n' "$image_id" >> "${GITHUB_ENV:?}"
    printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
    exit
fi

[[ -f "$state/runtime-mode" && ! -L "$state/runtime-mode" ]]
mode=$(cat "$state/runtime-mode")
[[ "$mode" == service || "$mode" == history-limit || "$mode" == worker-metrics ]]
[[ "${SDK_PHP_SMOKE_IMAGE:?}" =~ ^sha256:[0-9a-f]{64}$ ]]
[[ "$(realpath -e -- "$consumer")" == "$consumer" ]]
check_hash "$composer_sha256" "$tools/composer.phar"
check_hash "$unzip_sha256" "$tools/unzip"
network=none
consumer_access=,readonly
mounts=()
input=()

mount_metrics_probe() {
    local probe="$1"
    case "$probe" in
        tests/smoke/worker-metrics.php|tests/smoke/update-outcome.php|tests/smoke/workflow-completion-limits.php|\
        tests/smoke/query-results.php|tests/smoke/activity-retry-identity.php|tests/smoke/pagination.php|\
        tests/smoke/local-backoff.php) ;;
        *) exit 2 ;;
    esac
    mounts+=(--mount "type=bind,src=$root/$probe,dst=/probe/$probe,readonly")
    case "$probe" in
        tests/smoke/activity-retry-identity.php)
            mounts+=(--mount "type=bind,src=$root/tests/smoke/activity-retry-identity-assertions.php,dst=/probe/tests/smoke/activity-retry-identity-assertions.php,readonly")
            ;;
        tests/smoke/local-backoff.php)
            mounts+=(--mount "type=bind,src=$root/tests/smoke/local-backoff-assertions.php,dst=/probe/tests/smoke/local-backoff-assertions.php,readonly")
            local fixture=tests/fixtures/replay-regressions/local-activity-recorded-backoff-cold-replay.json
            mounts+=(--mount "type=bind,src=$root/$fixture,dst=/probe/$fixture,readonly")
            ;;
    esac
}

case "$program" in
    composer)
        case "$mode:${1:-}" in
            service:show) network=bridge ;;
            service:init|worker-metrics:init) consumer_access= ;;
            service:require|worker-metrics:require|worker-metrics:install) network=bridge; consumer_access= ;;
            history-limit:install)
                network=bridge
                consumer_access=
                mounts+=(--mount "type=bind,src=$root,dst=$root,readonly")
                ;;
            history-limit:show) ;;
            *) exit 2 ;;
        esac
        set -- /tools/composer.phar "$@"
        ;;
    php)
        case "${1:-}" in
            "${GITHUB_ACTION_PATH:-/unused}/verify.php")
                [[ "$#" == 3 && "$2" == "$state/bin/composer" && "$3" == "$consumer" ]]
                check_hash "$verifier_sha256" "$1"
                mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
                set -- /verify-composer.php /tools/composer.phar "$consumer"
                ;;
            tests/smoke/workflow-lifetime.php|tests/smoke/cooperative-worker-credentials.php)
                [[ "$#" == 2 && "$2" == "$consumer/vendor/autoload.php" ]]
                mounts+=(--mount "type=bind,src=$root/$1,dst=/published-smoke.php,readonly")
                set -- /published-smoke.php "$2"
                [[ "$mode" == service ]]
                network=host
                ;;
            -l)
                [[ "$#" == 2 ]]
                if [[ "$mode" == worker-metrics ]]; then
                    mount_metrics_probe "$2"
                    set -- -l "/probe/$2"
                else
                    [[ "$mode" == history-limit && "$2" == tests/smoke/history-transaction-limit.php ]]
                    mounts+=(--mount "type=bind,src=$root/$2,dst=/published-smoke.php,readonly")
                    set -- -l /published-smoke.php
                fi
                ;;
            tests/smoke/history-transaction-limit.php)
                [[ "$mode" == history-limit && "$#" == 2 && "$2" == "$consumer/vendor/autoload.php" ]]
                mounts+=(--mount "type=bind,src=$root/$1,dst=/published-smoke.php,readonly")
                set -- /published-smoke.php "$2"
                network=host
                ;;
            worker.php|client.php)
                [[ "$mode" == service && "$#" == 1 ]]
                network=host
                ;;
            -r)
                [[ "$#" == 2 ]]
                if [[ "$mode" == service && "${SDK_PHP_SMOKE_RUNTIME_PROBE:-}" == 1 ]]; then network=host; fi
                if [[ "$mode" == worker-metrics ]]; then input=(--interactive); fi
                ;;
            '') [[ "$#" == 0 ]]; input=(--interactive) ;;
            tests/smoke/*.php)
                [[ "$mode" == worker-metrics && "$#" == 2 && "$2" == "$consumer/vendor/autoload.php" ]]
                mount_metrics_probe "$1"
                set -- "/probe/$1" "$2"
                if [[ "$1" == /probe/tests/smoke/workflow-completion-limits.php ]]; then
                    # The worker serializes the oversized completion before the server refuses it.
                    set -- -d memory_limit=384M "$@"
                fi
                network=host
                ;;
            *) exit 2 ;;
        esac
        ;;
    *) exit 2 ;;
esac

variables=()
for variable in DW_CI_CA_SHA256 SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH REQUESTS_CA_BUNDLE PIP_CERT \
    SDK_VERSION SDK_EXPECTED_REFERENCE SERVER_VERSION SDK_LOCK_FILE QUALIFIED_SERVER_VERSION \
    DURABLE_WORKFLOW_SERVER_URL DURABLE_WORKFLOW_RUNTIME_URL DURABLE_WORKFLOW_NAMESPACE DURABLE_WORKFLOW_TASK_QUEUE \
    DURABLE_WORKFLOW_CLIENT_TOKEN DURABLE_WORKFLOW_WORKER_TOKEN LIFETIME_RUNTIME_URL LIFETIME_NAMESPACE \
    COOPERATIVE_SERVER_IMAGE COOPERATIVE_SERVER_VERSION; do
    if [[ -v "$variable" ]]; then variables+=(--env "$variable"); fi
done
if [[ "$mode" == history-limit && "$network" == host ]]; then
    variables+=(--env HISTORY_LIMIT_RUNTIME_URL --env HISTORY_LIMIT_TOKEN
        --env HISTORY_LIMIT_SERVER_VERSION --env HISTORY_LIMIT_BYTES)
fi
if [[ "$mode" == worker-metrics && "$network" == host ]]; then
    variables+=(--env METRICS_RUNTIME_URL --env METRICS_TOKEN --env SERVER_IMAGE --env GITHUB_SHA)
fi

exec docker run --rm --init "${input[@]}" --pull never --platform linux/amd64 --read-only \
    --name "${SDK_PHP_SMOKE_CONTAINER_PREFIX:-sdk-php-service-smoke}-$program-$BASHPID" \
    --cpus 1 --memory 512m --pids-limit 96 --network "$network" --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" --sig-proxy=true \
    --mount "type=bind,src=$state,dst=$state,readonly" \
    --mount "type=bind,src=$consumer,dst=$consumer$consumer_access" \
    --mount "type=bind,src=$tools,dst=/tools,readonly" \
    --mount "type=bind,src=$state/home,dst=$state/home" \
    --mount "type=bind,src=$state/cache,dst=$state/cache" \
    --mount "type=bind,src=$state/tmp,dst=/tmp" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    --env "HOME=$state/home" --env "COMPOSER_HOME=$state/home" --env "COMPOSER_CACHE_DIR=$state/cache" \
    --env TMPDIR=/tmp --env SDK_PHP_SMOKE_STATE --workdir "$consumer" \
    "${variables[@]}" "${mounts[@]}" --entrypoint php "$SDK_PHP_SMOKE_IMAGE" "$@"
