<?php

declare(strict_types=1);

require __DIR__.'/../../vendor/autoload.php';
require __DIR__.'/program.php';

use DurableWorkflow\Client;

const QUEUE = 'programs';

function setting(string $name, string $default = ''): string
{
    $value = getenv($name);

    return is_string($value) && $value !== '' ? $value : $default;
}

/**
 * @param (Closure(string, bool): void)|null $around hears of every request, once before and once after it
 * @param (Closure(string, array<string, mixed>): void)|null $refused gets the path and the answer of every request that the Server refused with 409
 * @param (Closure(array<string, mixed>): void)|null $given gets every workflow task that the Server gives out
 */
function client(?Closure $around = null, ?Closure $refused = null, ?Closure $given = null): Client
{
    $token = setting('DW_SERVER_TOKEN', 'ci-token');
    $client = new Client(setting('DW_SERVER_URL', 'http://127.0.0.1:8080'), controlToken: $token, workerToken: $token);
    if ($around !== null) {
        // A transport with its own HTTP client couldn't run activities in processes, so the usual one gets the hook.
        $transport = (new ReflectionProperty(Client::class, 'transport'))->getValue($client);
        $http = (new ReflectionProperty($transport, 'client'))->getValue($transport);
        $handler = $http->getConfig('handler');
        $handler->push(static fn (callable $next): Closure => static function ($request, array $options) use ($next, $around): mixed {
            $around($request->getUri()->getPath(), true);

            return $next($request, $options)->then(static function ($response) use ($request, $around): mixed {
                $around($request->getUri()->getPath(), false);

                return $response;
            });
        });
    }
    if ($refused !== null) {
        // The transport sends some completions through a handler of its own. It hands the figures of every transfer on.
        $http = (new ReflectionProperty(Client::class, 'transport'))->getValue($client);
        $http = (new ReflectionProperty($http, 'client'))->getValue($http);
        $config = new ReflectionProperty(GuzzleHttp\Client::class, 'config');
        $config->setValue($http, ['on_stats' => static function (GuzzleHttp\TransferStats $stats) use ($refused, $given): void {
            $answer = $stats->getResponse();
            $path = $stats->getEffectiveUri()->getPath();
            $gives = $answer?->getStatusCode() === 200 && preg_match('~-tasks/(poll$|[^/]+/)~', $path) === 1;
            if (!$gives && $answer?->getStatusCode() !== 409) {
                return;
            }
            $body = '';
            if ($answer->getBody()->isSeekable()) {
                $body = (string) $answer->getBody();
                $answer->getBody()->rewind();
            }
            $body = str_starts_with($body, "\x1f\x8b") ? (string) gzdecode($body) : $body;
            $said = json_decode($body, true);
            if (!$gives) {
                $refused($path, $said ?: ['reason' => null, 'raw' => mb_substr($body, 0, 300)]);
            } elseif ($given !== null) {
                // An answer to a completion can carry the next task, under several names.
                foreach ([$said, ...array_filter($said ?? [], is_array(...))] as $part) {
                    foreach ([$part, $part['task'] ?? null] as $task) {
                        isset($task['task_id'], $task['workflow_id'], $task['run_id']) && $given($task);
                    }
                }
            }
        }] + $config->getValue($http));
    }

    return $client;
}

/** One line at once, so that a kill can't lose it. */
function put(string $file, array $line): void
{
    file_put_contents(setting('LOGDIR', 'random-programs-out').'/'.$file, json_encode(['at' => microtime(true)] + $line, JSON_INVALID_UTF8_SUBSTITUTE)."\n", FILE_APPEND);
}
