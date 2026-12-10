<?php

declare(strict_types=1);

/**
 * Let a framework-compat consumer install the exact published Laravel bridge
 * minimum (12.74.0 or 13.44.1) while Composer blocks it for advisories fixed
 * in later patches. Blocking only: `composer audit` still reports them.
 * Remove with the floor raise in durable-workflow/sdk-php#658.
 *
 * Usage: php allow-laravel-floor-advisories.php <consumer composer.json>
 */

$path = $argv[1] ?? '';
if ($path === '' || !is_file($path)) {
    fwrite(STDERR, "usage: allow-laravel-floor-advisories.php <composer.json>\n");
    exit(2);
}

$reason = 'Qualifies the published Laravel bridge minimum only; the floor raise is tracked in durable-workflow/sdk-php#658.';
$advisories = [
    'PKSA-8xww-thk8-8pd2', // GHSA-c7rh-m4h3-jw44, fixed in 12.75.0 / 13.45.0
    'PKSA-72qz-99bg-gc1h', // GHSA-jrc9-gpx2-4p3r, fixed in 12.75.0 / 13.45.0
    'PKSA-9k58-88tz-n56v', // GHSA-w89r-9vfr-qfrm, fixed in 12.75.0 / 13.45.0
    'PKSA-d6ry-5qks-bts3', // GHSA-hr84-34m6-4g4j, fixed in 13.45.0
    'PKSA-3hwq-8887-7jyg', // GHSA-mgcq-m6gm-6rf9, fixed in 12.76.0 / 13.46.0
    'PKSA-5dj2-fd25-jhbd', // GHSA-95r9-r7qm-3h5q, fixed in 12.76.0 / 13.46.0
    'PKSA-wc5q-4dzj-9kcd', // GHSA-584h-q53v-xhgf, fixed in 12.76.0 / 13.46.0
    'PKSA-xdzw-wz88-g4fr', // GHSA-ghf7-h74p-xxrm, fixed in 12.76.0 / 13.46.0
    'PKSA-h3t8-9js4-fnmt', // GHSA-fm9p-5jp3-v552, fixed in 12.76.0 / 13.46.0
    'PKSA-t3j2-z489-s8s7', // GHSA-4829-mfp9-g3rr, fixed in 13.46.0; no Laravel 12 fix
];

$manifest = json_decode((string) file_get_contents($path), flags: JSON_THROW_ON_ERROR);
$manifest->config ??= new stdClass();
$manifest->config->audit ??= new stdClass();
$manifest->config->audit->ignore ??= new stdClass();
foreach ($advisories as $id) {
    $manifest->config->audit->ignore->{$id} = ['apply' => 'block', 'reason' => $reason];
}
file_put_contents($path, json_encode($manifest, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n");
