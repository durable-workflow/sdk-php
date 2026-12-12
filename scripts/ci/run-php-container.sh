#!/usr/bin/env bash
set -euo pipefail

command="${0##*/}"
case "$command" in php|composer) ;; *) echo 'Invoke this launcher as php or composer.' >&2; exit 2 ;; esac
root="${SDK_PHP_CI_ROOT:?PHP CI repository root is required}"
state="${SDK_PHP_CI_STATE:?PHP CI state directory is required}"
image="${SDK_PHP_CI_IMAGE:?PHP CI image is required}"
if [[ ! "$image" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo 'PHP CI must use the inspected immutable image config ID.' >&2
    exit 1
fi

container_prefix="${SDK_PHP_CI_CONTAINER_PREFIX:-sdk-php-ci}"
[[ "$container_prefix" =~ ^[a-z0-9][a-z0-9-]*$ ]]
options=(--rm --init --interactive
    --cpus 2 --memory 2g --pids-limit 512 --network host
    --cap-drop ALL --security-opt no-new-privileges
    --user "$(id -u):$(id -g)" --workdir "$PWD"
    --mount "type=bind,source=$root,target=$root,readonly"
    --mount "type=bind,source=$state,target=$state,readonly"
    --mount "type=bind,source=$state/data,target=$state/data"
    --mount "type=bind,source=$root/vendor,target=$root/vendor"
    --mount "type=bind,source=$root/composer.lock,target=$root/composer.lock"
    --mount "type=bind,source=$root/build,target=$root/build"
    --mount "type=bind,source=$root/.phpunit.cache,target=$root/.phpunit.cache"
    --mount "type=bind,source=$root/docker/php-ci/ci-defaults.ini,target=/usr/local/etc/php/conf.d/zz-sdk-php-ci.ini,readonly")

# Only dist archives have a stable host path. Composer metadata and home
# stay inside this job's private state directory.
if [[ -n "${SDK_PHP_CI_COMPOSER_DIST_DIR:-}" ]]; then
    dist_cache="$SDK_PHP_CI_COMPOSER_DIST_DIR"
    [[ "$dist_cache" == "${RUNNER_TEMP:?RUNNER_TEMP is required}/sdk-php-composer-dist" ]]
    [[ -d "$dist_cache" && ! -L "$dist_cache" ]]
    options+=(--mount "type=bind,source=$dist_cache,target=$state/data/composer-home/cache/files")
fi

# Only the fixed Carbon 2 caller intentionally rewrites its root manifest.
# The host creates this marker before running any container; state stays RO.
if [[ -e "$state/writable-manifest" || -L "$state/writable-manifest" ]]; then
    [[ -f "$state/writable-manifest" && ! -L "$state/writable-manifest" ]]
    [[ "$(cat "$state/writable-manifest")" = carbon2 ]]
    options+=(--mount "type=bind,source=$root/composer.json,target=$root/composer.json")
fi

# Composer's guard is a composite action outside the repository checkout.
if [[ -n "${GITHUB_ACTION_PATH:-}" ]]; then
    options+=(--mount "type=bind,source=$GITHUB_ACTION_PATH,target=$GITHUB_ACTION_PATH,readonly")
fi
# A local worktree has its Git metadata outside the source mount.
git_directory="$(git -C "$root" rev-parse --path-format=absolute --git-common-dir)"
if [[ "$git_directory" != "$root/"* ]]; then
    options+=(--mount "type=bind,source=$git_directory,target=$git_directory,readonly")
fi

declare -A mounted=()
for variable in SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    REQUESTS_CA_BUNDLE PIP_CERT NPM_CONFIG_CAFILE CARGO_HTTP_CAINFO CARGO_HTTP_PROXY_CAINFO \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH; do
    if [[ -n "${!variable:-}" ]]; then
        selected="${!variable}"
        if [[ -z "${mounted[$selected]:-}" ]]; then
            options+=(--mount "type=bind,source=$selected,target=$selected,readonly")
            mounted[$selected]=1
        fi
        options+=(--env "$variable")
    fi
done

# Pass only SDK test configuration and synthetic runtime roles.
while IFS= read -r variable; do
    case "$variable" in
        APP_*|DB_*|SHARED_DB_*|REDIS_*|CACHE_*|QUEUE_*|SESSION_*|MAIL_*|BCRYPT_ROUNDS|\
        COMPOSER_HOME|COMPOSER_CACHE_DIR|COMPOSER_MAX_PARALLEL_*|COMPOSER_IPRESOLVE|\
        SDK_PATH|SOURCE_MODE|WORKFLOW_REQUIREMENT|LARAVEL_REQUIREMENT|RELEASE_TAG|\
        FRAMEWORK_BOOTSTRAP|FRAMEWORK_PACKAGE|FRAMEWORK_EXERCISED_PACKAGE|FRAMEWORK_CONSOLE_PACKAGE|COMPAT_SCRIPT|\
        DURABLE_WORKFLOW_RUNTIME_URL|DURABLE_WORKFLOW_SERVER_URL|DURABLE_WORKFLOW_NAMESPACE|\
        DURABLE_WORKFLOW_TASK_QUEUE|DURABLE_WORKFLOW_WORKER_ID|\
        DURABLE_WORKFLOW_TEST_TRACING|\
        DURABLE_WORKFLOW_PROCESS_ROLE|DURABLE_WORKFLOW_PROCESS_TOKEN|DURABLE_WORKFLOW_ROLE_PROBE_LOG|\
        DURABLE_WORKFLOW_WORKER_TOKEN|DURABLE_WORKFLOW_CLIENT_TOKEN|\
        DW_CI_CA_SHA256|GITHUB_ACTIONS|CI|TMPDIR|TZ)
            options+=(--env "$variable") ;;
        *) ;; # Host credentials and unrelated configuration stay outside.
    esac
done < <(compgen -e)

# The host verifier discovers the launcher, but must inspect the real PHAR.
arguments=()
for argument in "$@"; do
    if [[ "$argument" == "$state/bin/composer" ]]; then
        argument=/usr/local/bin/composer
    fi
    arguments+=("$argument")
done
run_php_container() {
    exec docker run --name "$container_prefix-$command-$BASHPID" "${options[@]}" "$image" "$command" "${arguments[@]}"
}

if [[ "$command" == composer ]]; then
    source "$root/scripts/ci/retry-composer-downloads.sh"
    if composer_dependency_command "${arguments[@]}"; then
        retry_composer_downloads run_php_container
        exit
    fi
fi
run_php_container
