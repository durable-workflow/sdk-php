#!/usr/bin/env bash
set -euo pipefail
umask 077

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
if [[ "${1:-}" = prepare ]]; then
    shift
fi
cache_downloads=false
if [[ "${1:-}" = --cache-downloads ]]; then
    cache_downloads=true
    shift
fi
minor="${1:?Usage: setup-php-container.sh prepare [--cache-downloads] 8.1|8.2|8.3|8.4 [carbon2]}"
mode="${2:-unit}"
case "$mode:$minor" in unit:8.1|unit:8.2|unit:8.3|unit:8.4|carbon2:8.1) ;; *) echo 'Unsupported PHP CI caller mode.' >&2; exit 2 ;; esac
container_prefix="${SDK_PHP_CI_CONTAINER_PREFIX:-sdk-php-ci}"
[[ "$container_prefix" =~ ^[a-z0-9][a-z0-9-]*$ ]]
image="$(python3 -I -S - "$root/scripts/ci/php-container-images.json" "$minor" <<'PY'
import json,re,sys
images=json.load(open(sys.argv[1]))
image=images[sys.argv[2]]
assert re.fullmatch(r'php:'+re.escape(sys.argv[2])+r'\.\d+-cli-bookworm@sha256:[0-9a-f]{64}', image)
print(image)
PY
)"
[[ -f "$root/.central-apt-source/docker/apt/require-fixed-bookworm-apt.sh" ]]
[[ "$(git -C "$root/.central-apt-source" rev-parse HEAD)" = 18783be6bef737cc778e4c7282a8797e39daa61a ]]
echo '2a36a2417e8947357ea6f6cbc2f6c53a834f3c069f8013a34d6d861b7123d576  '"$root/.central-apt-source/docker/apt/require-fixed-bookworm-apt.sh" | sha256sum --check --strict

runtime="sdk-php-ci:${minor}-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
dockerfile="$root/docker/php-ci/Dockerfile"
if [[ "$minor" = 8.1 ]]; then
    dockerfile="$root/docker/php-ci/Dockerfile.81"
fi
docker build --file "$dockerfile" --build-arg "PHP_IMAGE=$image" --tag "$runtime" "$root"
runtime_id="$(docker image inspect "$runtime" --format '{{.Id}}')"
docker run --rm --init --name "$container_prefix-probe-${minor}-${GITHUB_RUN_ID:-local}" \
    --cpus 1 --memory 512m --pids-limit 64 --network none --user "$(id -u):$(id -g)" \
    --mount "type=bind,source=$root/docker/php-ci/ci-defaults.ini,target=/usr/local/etc/php/conf.d/zz-sdk-php-ci.ini,readonly" "$runtime_id" \
    php -r '
        if (PHP_MAJOR_VERSION.".".PHP_MINOR_VERSION !== $argv[1]) { throw new RuntimeException("The PHP matrix minor does not match the image."); }
        foreach (["mbstring", "intl", "bcmath", "sockets", "zip", "curl", "pcntl", "posix", "dom", "xml", "xmlwriter", "pdo_sqlite", "sqlite3"] as $extension) {
            if (!extension_loaded($extension)) { throw new RuntimeException("Missing extension: ".$extension); }
        }
        foreach (["pcntl_fork", "pcntl_waitpid", "pcntl_signal", "pcntl_async_signals", "posix_kill"] as $function) {
            if (!function_exists($function)) { throw new RuntimeException("Missing function: ".$function); }
        }
        if (extension_loaded("xdebug") || extension_loaded("pcov")) { throw new RuntimeException("Coverage must remain none."); }
        if (php_ini_loaded_file() !== "/usr/local/etc/php/php.ini") { throw new RuntimeException("Production INI must be loaded."); }
        $defaults = ["date.timezone" => "UTC", "memory_limit" => "-1", "opcache.enable" => "1", "opcache.jit_buffer_size" => "256M", "opcache.jit" => "1235"];
        foreach ($defaults as $setting => $expected) {
            if (ini_get($setting) !== $expected) { throw new RuntimeException("Existing CI default changed: ".$setting); }
        }
        echo json_encode(["php" => PHP_VERSION, "extensions" => get_loaded_extensions(), "ini" => php_ini_loaded_file(), "ci_defaults" => $defaults, "coverage" => "none"]), PHP_EOL;
    ' "$minor"
printf 'php_ci_image=%s\n' "$runtime_id"

state="$(mktemp -d "${RUNNER_TEMP:?RUNNER_TEMP is required}/sdk-php-ci.XXXXXX")"
# actions/cache includes its input path in the cache version.
if [[ "$cache_downloads" = true ]]; then
    dist_cache="$RUNNER_TEMP/sdk-php-composer-dist"
    mkdir -m 0700 "$dist_cache"
fi
# Repository controls and host wrappers stay read-only in every container.
# Only dependencies, generated locks, bounded test output and private data write.
for path in vendor composer.lock build .phpunit.cache composer.json; do
    [[ ! -L "$root/$path" ]]
done
mkdir -p "$root/vendor" "$root/build" "$root/.phpunit.cache" "$state/bin" "$state/data/tmp" "$state/data/composer-home/cache/files"
if [[ ! -e "$root/composer.lock" ]]; then
    printf '{}\n' > "$root/composer.lock"
fi
[[ -d "$root/vendor" && -d "$root/build" && -d "$root/.phpunit.cache" && -f "$root/composer.lock" && -f "$root/composer.json" ]]
if [[ "$mode" = carbon2 ]]; then
    printf 'carbon2\n' > "$state/writable-manifest"
fi
ln -sf "$root/scripts/ci/run-php-container.sh" "$state/bin/php"
ln -sf "$root/scripts/ci/run-php-container.sh" "$state/bin/composer"
SDK_PHP_CI_TEST_IMAGE="$runtime_id" \
    python3 -I -S -B "$root/tests/ci/test_php_container_isolation.py" -v
SDK_PHP_CI_TEST_IMAGE="$runtime_id" SDK_PHP_CI_ROOT="$root" SDK_PHP_CI_STATE="$state" \
    python3 -I -S -B "$root/tests/ci/test_php_container_tls.py" -v
{
    echo "SDK_PHP_CI_IMAGE=$runtime_id"
    echo "SDK_PHP_CI_ROOT=$root"
    echo "SDK_PHP_CI_STATE=$state"
    if [[ "$cache_downloads" = true ]]; then
        echo "SDK_PHP_CI_COMPOSER_DIST_DIR=$dist_cache"
    fi
    echo "COMPOSER_HOME=$state/data/composer-home"
    echo "COMPOSER_CACHE_DIR=$state/data/composer-home/cache"
    echo "TMPDIR=$state/data/tmp"
} >> "${GITHUB_ENV:?GITHUB_ENV is required}"
echo "$state/bin" >> "${GITHUB_PATH:?GITHUB_PATH is required}"
