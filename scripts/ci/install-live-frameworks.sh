#!/usr/bin/env bash
# Install this SDK with Laravel and Symfony in build/frameworks, for FrameworkStagedPatchTest.
set -euo pipefail

sdk="$PWD"
rm -rf build/frameworks
mkdir -p build/frameworks
cd build/frameworks
composer init --name=durable-workflow/live-frameworks --no-interaction
composer config repositories.sdk path "$sdk"
composer require durable-workflow/sdk:@dev 'laravel/framework:^12.77.0' 'symfony/framework-bundle:^7.0' 'symfony/console:^7.0' \
  --no-interaction --prefer-dist --no-progress
