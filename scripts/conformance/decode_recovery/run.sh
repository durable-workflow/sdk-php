#!/usr/bin/env bash
# Run the five shared payload decode-recovery cases against a Composer-installed
# PHP SDK (the version in this directory's composer.json, from Packagist) and a
# published Native image.
#
#   scripts/conformance/decode_recovery/run.sh [native-image] [result-dir]
#
# Containers and the network are named after DR_CONTAINER_PREFIX and removed on exit.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
image=${1:-durableworkflow/server:3.53.0}
results=${2:-$here/results}
prefix=${DR_CONTAINER_PREFIX:-decode-recovery}
php_image=${DR_PHP_IMAGE:-php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8}
composer_image=${DR_COMPOSER_IMAGE:-composer:2}
mkdir -p "$results"
work=$(mktemp -d)
store="$work/external"
consumer="$work/consumer"
mkdir -m 0777 "$store"
mkdir "$consumer"
cp "$here/composer.json" "$here/run.php" "$consumer/"
token="dr-$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
cleanup() {
  docker rm -f "$prefix-server" >/dev/null 2>&1 || true
  docker network rm "$prefix" >/dev/null 2>&1 || true
  docker run --rm -v "$work:/w" "$php_image" sh -c 'rm -rf /w/external' >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
docker network create "$prefix" >/dev/null
docker run -d --rm --name "$prefix-server" --network "$prefix" \
  -e DB_CONNECTION=sqlite -e DB_DATABASE=/tmp/dw.sqlite -e DW_AUTH_TOKEN="$token" \
  -v "$store:/external" "$image" >/dev/null
timeout 60 bash -c "until docker logs '$prefix-server' 2>&1 | grep -q listening; do sleep 1; done"
docker inspect "$image" --format '{{index .RepoDigests 0}}' > "$results/server-image.txt"
# Resolve dependencies for the PHP that runs the cases, not the Composer image's PHP.
php_version=$(docker run --rm "$php_image" php -r 'echo PHP_VERSION;')
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e COMPOSER_HOME=/tmp/composer \
  -e PHP_VERSION_TARGET="$php_version" -v "$consumer:/app" -w /app "$composer_image" \
  sh -c 'composer config platform.php "$PHP_VERSION_TARGET" && composer install --no-dev --no-interaction --no-progress --prefer-dist --ignore-platform-req=ext-* >/dev/null && composer --version' \
  > "$results/composer.txt"
cp "$consumer/composer.lock" "$results/composer.lock"
status=0
for case in ${DR_CASES:-activity_result signal_input update_input child_result external_payload}; do
  if docker run --rm --network "$prefix" --user "$(id -u):$(id -g)" \
      -e DW_ENDPOINT="http://$prefix-server:8080" -e DW_AUTH_TOKEN="$token" \
      -e DR_PREFIX="$prefix" -e DR_EXTERNAL_ROOT=/external -v "$store:/external" \
      -v "$consumer:/app:ro" -w /app "$php_image" php run.php vendor/autoload.php "$case" > "$results/$case.json"; then
    echo "$case: pass"
  else
    echo "$case: FAIL" >&2
    status=1
  fi
done
exit "$status"
