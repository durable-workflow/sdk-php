<?php

declare(strict_types=1);

require __DIR__.'/../vendor/autoload.php';
require __DIR__.'/program.php';

use DurableWorkflow\Client;

const QUEUE = 'programs';

function setting(string $name, string $default = ''): string
{
    $value = getenv($name);

    return is_string($value) && $value !== '' ? $value : $default;
}

function client(): Client
{
    $token = setting('DW_SERVER_TOKEN', 'ci-token');

    return new Client(setting('DW_SERVER_URL', 'http://127.0.0.1:8080'), controlToken: $token, workerToken: $token);
}

/** One line at once, so that a kill can't lose it. */
function put(string $file, array $line): void
{
    file_put_contents(setting('LOGDIR', 'chaos-out').'/'.$file, json_encode(['at' => microtime(true)] + $line, JSON_INVALID_UTF8_SUBSTITUTE)."\n", FILE_APPEND);
}
