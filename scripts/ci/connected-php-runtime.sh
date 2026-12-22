#!/usr/bin/env bash
set -euo pipefail
umask 077

launcher="$(realpath -- "$0")"
source="$(cd "$(dirname "$launcher")/../.." && pwd -P)"
[[ "$source" == "${GITHUB_WORKSPACE:?}/sdk-php" ]]
runner="${RUNNER_TEMP:?}"
program="${0##*/}"
prefix="${CONNECTED_PHP_CONTAINER_PREFIX:-sdk-php-connected}"
[[ "$prefix" =~ ^[a-z0-9][a-z0-9-]*$ ]]

if [[ "$program" == connected-php-runtime.sh && "${1:-}" == setup ]]; then
    [[ "$#" == 1 ]]
    state="$(mktemp -d "$runner/published-cancellation.XXXXXXXX")"
    mkdir "$state/home" "$state/cache" "$state/tmp" "$state/connected-bin"
    mkdir -p "$source/build/consumer" "$source/vendor"
    [[ ! -L "$source/composer.lock" && "$(realpath -e "$source/vendor")" == "$source/vendor" ]]
    if [[ ! -e "$source/composer.lock" ]]; then printf '{}\n' > "$source/composer.lock"; fi
    GITHUB_WORKSPACE="$source" PUBLISHED_CANCELLATION_STATE="$state" \
        GITHUB_ENV="$state/image.env" GITHUB_PATH="$state/published.path" \
        "$source/scripts/ci/published-cancellation-php.sh" setup
    IFS='=' read -r key image < "$state/image.env"
    [[ "$key" == PUBLISHED_CANCELLATION_PHP_IMAGE && "$image" =~ ^sha256:[0-9a-f]{64}$ ]]
    for executable in php composer connected-php-test connected-cargo; do
        ln -s "$launcher" "$state/connected-bin/$executable"
    done
    {
        printf 'CONNECTED_PHP_STATE=%s\nCONNECTED_PHP_IMAGE=%s\n' "$state" "$image"
        printf 'COMPOSER_HOME=%s/home\nCOMPOSER_CACHE_DIR=%s/cache\nTMPDIR=%s/tmp\n' "$state" "$state" "$state"
    } >> "${GITHUB_ENV:?}"
    printf '%s\n' "$state/connected-bin" >> "${GITHUB_PATH:?}"
    exit
fi

state="${CONNECTED_PHP_STATE:?}"
image="${CONNECTED_PHP_IMAGE:?}"
[[ "$state" == "$runner"/published-cancellation.* && "$(realpath -e -- "$state")" == "$state" ]]
[[ "$image" =~ ^sha256:[0-9a-f]{64}$ ]]
bundle="${COMPOSER_CAFILE:?}"
roots="${COMPOSER_CAPATH:?}"
printf '%s  %s\n' "${DW_CI_CA_SHA256:?}" "$bundle" | sha256sum --check --strict --status
sha256sum --check --strict --status <<EOF
7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6  $state/tools/composer.phar
fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484  $state/tools/unzip
EOF

common=(--rm --init --pull never --platform linux/amd64 --read-only
    --name "$prefix-$program-$BASHPID" --cpus 2 --memory 2g --pids-limit 256
    --cap-drop ALL --security-opt no-new-privileges --user "$(id -u):$(id -g)"
    --mount "type=bind,src=$bundle,dst=$bundle,readonly"
    --mount "type=bind,src=$roots,dst=$roots,readonly"
    --mount "type=bind,src=$state/tmp,dst=$state/tmp"
    --env "TMPDIR=$state/tmp")

if [[ "$program" == connected-cargo ]]; then
    worker="$state/rust-worker"
    sdk="$GITHUB_WORKSPACE/sdk-rust"
    [[ "$(realpath -e "$worker")" == "$worker" && "$(realpath -e "$sdk")" == "$sdk" ]]
    case "${1:-}" in
        update|fetch) network=bridge ;;
        build) network=none ;;
        *) exit 2 ;;
    esac
    toolchain=/usr/local/rustup/toolchains/1.86.0-x86_64-unknown-linux-gnu/bin
    exec docker run "${common[@]}" --network "$network" --workdir "$worker" \
        --mount "type=bind,src=$worker,dst=$worker" \
        --mount "type=bind,src=$sdk,dst=$sdk,readonly" \
        --mount "type=bind,src=$state/cargo,dst=$state/cargo" \
        --env "PATH=$toolchain:/usr/bin:/bin" --env "CARGO_HOME=$state/cargo" \
        --env "CARGO_HTTP_SSL_CAINFO=$bundle" --env "SSL_CERT_FILE=$bundle" --env "SSL_CERT_DIR=$roots" \
        --entrypoint "$toolchain/cargo" \
        docker.io/library/rust@sha256:878ca0e8df1305dcbbfffac5bb908cce6a4bc5f6b629c518e7112645ee8851d4 "$@"
fi

project="$source"
cli="$GITHUB_WORKSPACE/cli-source"
network=none
write=,readonly
mounts=()
variables=()
case "$program" in
    composer)
        [[ "${1:-}" == install ]]
        if [[ "${2:-}" == "--working-dir=$cli" ]]; then project="$cli"; fi
        network=bridge
        write=
        set -- /tools/composer.phar "$@"
        ;;
    php)
        case "${1:-}" in
            "${GITHUB_ACTION_PATH:-/unused}/verify.php")
                [[ "$#" == 3 && "$2" == "$state/connected-bin/composer" ]]
                project="$(realpath -e -- "$3")"
                printf '%s  %s\n' d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371 "$1" \
                    | sha256sum --check --strict --status
                mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
                set -- /verify-composer.php /tools/composer.phar "$project"
                ;;
            -r) [[ "$#" == 2 ]] ;;
            *) exit 2 ;;
        esac
        ;;
    connected-php-test)
        [[ "$#" == 1 && "${DURABLE_WORKFLOW_RUNTIME_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
        case "$1" in
            cancellation) suite=CooperativeCancellationTest; result=cooperative-results.xml ;;
            memo) suite=PortableMemoRestartTest; result=memo-restart-results.xml ;;
            scope) suite=NativeCancellationScopeTest; result=scope-results.xml ;;
            sessions) suite=NativeWorkerSessionCapabilityTest; result=session-capability-results.xml ;;
            timeout-cleanup) suite=NativeTimeoutCleanupHistoryBudgetTest; result=timeout-cleanup-results.xml ;;
            continuation) suite=ActivityContinuationV2Test; result=continuation-results.xml ;;
            condition-clock) suite=ConditionWaitResolutionClockTest; result=condition-clock-results.xml ;;
            *) exit 2 ;;
        esac
        network=host
        output="$source/build/connected"
        [[ -d "$output" && "$(realpath -e -- "$output")" == "$output" ]]
        mounts+=(--mount "type=bind,src=$output,dst=$output")
        variables+=(--env DURABLE_WORKFLOW_RUNTIME_URL --env DURABLE_WORKFLOW_AUTH_TOKEN
            --env DURABLE_WORKFLOW_COOPERATIVE_QUALIFICATION --env DURABLE_WORKFLOW_CHILD_POLICY_QUALIFICATION)
        skips=()
        if [[ "$suite" == NativeCancellationScopeTest ]]; then
            # The published Native scope pair: one Server that advertises
            # cancellation_scopes and one that refuses it, each on loopback.
            # A case skipped for a missing endpoint fails the lane.
            [[ "${DURABLE_WORKFLOW_SCOPES_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
            [[ "${DURABLE_WORKFLOW_PRE_SCOPES_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
            [[ "$DURABLE_WORKFLOW_SCOPES_URL" != "$DURABLE_WORKFLOW_PRE_SCOPES_URL" ]]
            variables+=(--env DURABLE_WORKFLOW_SCOPES_URL --env DURABLE_WORKFLOW_PRE_SCOPES_URL)
            skips=(--fail-on-skipped)
        fi
        if [[ "$suite" == NativeWorkerSessionCapabilityTest ]]; then
            # One published Native Server (3.70.1 or later) on loopback. A
            # case skipped for a missing endpoint fails the lane.
            [[ "${DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
            variables+=(--env DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL)
            skips=(--fail-on-skipped)
        fi
        if [[ "$suite" == NativeTimeoutCleanupHistoryBudgetTest ]]; then
            # One published Native Server (3.70.1 or later) on loopback, started
            # with low continue-as-new thresholds. A skipped case fails the lane.
            [[ "${DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL:?}" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
            variables+=(--env DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL)
            skips=(--fail-on-skipped)
        fi
        case "$suite" in
            ActivityContinuationV2Test) variables+=(--env DURABLE_WORKFLOW_CONTINUATION_V2_QUALIFICATION=1) ;;
            ConditionWaitResolutionClockTest)
                variables+=(--env DURABLE_WORKFLOW_CONDITION_CLOCK_QUALIFICATION=1)
                skips=(--fail-on-skipped)
                ;;
        esac
        if [[ "${DURABLE_WORKFLOW_POLYGLOT_QUALIFICATION:-}" == 1 ]]; then
            binary="$state/rust-worker/target/debug/dw-polyglot-cancellation-activity"
            [[ -x "$binary" && "$(realpath -e -- "$binary")" == "$binary" ]]
            mounts+=(--mount "type=bind,src=$binary,dst=$binary,readonly"
                --mount "type=bind,src=$state/python-packages,dst=$state/python-packages,readonly")
            variables+=(--env DURABLE_WORKFLOW_POLYGLOT_QUALIFICATION
                --env "DURABLE_WORKFLOW_POLYGLOT_PYTHON_BINARY=/usr/local/bin/python3.12"
                --env "DURABLE_WORKFLOW_POLYGLOT_RUST_BINARY=$binary"
                --env "DURABLE_WORKFLOW_POLYGLOT_ARTIFACT_DIRECTORY=$output/polyglot-evidence"
                --env PYTHONNOUSERSITE=1 --env PYTHONDONTWRITEBYTECODE=1 --env PYTHONSAFEPATH=1
                --env "PYTHONPATH=$state/python-packages")
        fi
        if [[ "${DURABLE_WORKFLOW_CANCELLATION_CLI_BINARY:-}" == "$cli/bin/dw" ]]; then
            [[ "$(realpath -e -- "$cli/bin/dw")" == "$cli/bin/dw" ]]
            mounts+=(--mount "type=bind,src=$cli,dst=$cli,readonly")
            variables+=(--env DURABLE_WORKFLOW_CANCELLATION_CLI_BINARY)
        fi
        set -- vendor/bin/phpunit "tests/Integration/$suite.php" --display-warnings --fail-on-warning "${skips[@]}" \
            --do-not-cache-result --log-junit "$output/$result"
        ;;
    *) exit 2 ;;
esac

[[ "$project" == "$source" || "$project" == "$cli" ]]
[[ "$(realpath -e -- "$project")" == "$project" && ! -L "$project/vendor" && ! -L "$project/composer.lock" ]]
if [[ -z "$write" ]]; then
    mkdir -p "$project/vendor"
    if [[ ! -e "$project/composer.lock" ]]; then printf '{}\n' > "$project/composer.lock"; fi
    mounts+=(--mount "type=bind,src=$project/vendor,dst=$project/vendor"
        --mount "type=bind,src=$project/composer.lock,dst=$project/composer.lock")
fi
exec docker run "${common[@]}" --network "$network" --workdir "$project" \
    --mount "type=bind,src=$project,dst=$project,readonly" \
    --mount "type=bind,src=$state/tools,dst=/tools,readonly" \
    --mount "type=bind,src=$state/home,dst=$state/home" \
    --mount "type=bind,src=$state/cache,dst=$state/cache" \
    --env "PATH=/tools:/usr/local/bin:/usr/bin:/bin" \
    --env "HOME=$state/home" --env "COMPOSER_HOME=$state/home" --env "COMPOSER_CACHE_DIR=$state/cache" \
    --env DW_CI_CA_SHA256 --env SSL_CERT_FILE --env SSL_CERT_DIR --env COMPOSER_CAFILE --env COMPOSER_CAPATH \
    --env CURL_CA_BUNDLE --env GIT_SSL_CAINFO --env GIT_SSL_CAPATH --env REQUESTS_CA_BUNDLE --env PIP_CERT \
    "${mounts[@]}" "${variables[@]}" --entrypoint php "$image" "$@"
