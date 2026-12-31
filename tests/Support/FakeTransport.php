<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Transport\Transport;
use Throwable;

final class FakeTransport implements Transport
{
    /** @var list<array{method: string, uri: string, headers: array<string, string>, body: ?array<string, mixed>}> */
    public array $requests = [];
    /** @var list<array<string, mixed>|Throwable|null> */
    private array $responses;
    /** @var (\Closure(string, string, array<string, string>, ?array<string, mixed>): ?array<string, mixed>)|null */
    private readonly ?\Closure $handler;
    private bool $passesStartCheck = false;

    /**
     * @param list<array<string, mixed>|Throwable|null> $responses
     * @param (\Closure(string, string, array<string, string>, ?array<string, mixed>): ?array<string, mixed>)|null $handler
     */
    public function __construct(array $responses = [], ?\Closure $handler = null)
    {
        $this->responses = $responses;
        $this->handler = $handler;
    }

    /**
     * For a worker that runs: answers the check of the Server's version that starts it, and doesn't record it.
     *
     * @param list<array<string, mixed>|Throwable|null> $responses
     * @param (\Closure(string, string, array<string, string>, ?array<string, mixed>): ?array<string, mixed>)|null $handler
     */
    public static function forWorker(array $responses = [], ?\Closure $handler = null): self
    {
        $transport = new self($responses, $handler);
        $transport->passesStartCheck = true;

        return $transport;
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        if ($this->passesStartCheck && str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.83.0'];
        }
        $this->requests[] = compact('method', 'uri', 'headers', 'body');

        $response = $this->handler !== null
            ? ($this->handler)($method, $uri, $headers, $body)
            : array_shift($this->responses);
        if ($response instanceof Throwable) {
            throw $response;
        }
        if (str_ends_with($uri, '/worker/register')) {
            $response = ($response ?? []) + Registration::accepted();
        }
        if (str_ends_with($uri, '/deregister')) {
            $response = ($response ?? []) + Registration::ended($uri);
        }
        if (str_ends_with($uri, '/query-tasks/poll') && is_array($response['task'] ?? null)) {
            $response['task'] += self::queryClaim($body['task_queue'] ?? '', $body['worker_id'] ?? '');
        }

        return $response;
    }

    /**
     * What the Server sends with each query about who has it and for how long.
     *
     * @return array<string, mixed>
     */
    public static function queryClaim(string $taskQueue, string $worker): array
    {
        $now = new \DateTimeImmutable('now', new \DateTimeZone('UTC'));
        $time = static fn (string $offset): string => $now->modify($offset)->format('Y-m-d\TH:i:s.u\Z');

        return ['query_task_attempt' => 1, 'task_queue' => $taskQueue, 'lease_owner' => $worker, 'server_time' => $time('now'),
            'query_admitted_at' => $time('now'), 'query_deadline_at' => $time('+30 seconds'), 'lease_expires_at' => $time('+30 seconds')];
    }
}
