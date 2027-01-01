<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DateTimeImmutable;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\Psr18Transport;

/**
 * A slow Server: a request about a local activity arrives before the activity's time limit and is answered just after it. The Server
 * decides by the arrival, so it still says yes, and the time in its answer is past the limit.
 */
final class LateAnswerTransport implements BoundedTransport
{
    private readonly Psr18Transport $inner;

    /**
     * @param string $log Gets the name of each request about a running local activity.
     * @param string $operation Which answer is late: `prepare`, `control` or `heartbeat`.
     */
    public function __construct(private readonly string $log, private readonly string $operation, private readonly float $secondsBefore)
    {
        $this->inner = new Psr18Transport();
    }

    public function supportsBoundedRequests(): bool
    {
        return $this->inner->supportsBoundedRequests();
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        $this->note($uri);

        return $this->late($uri, $this->inner->send($method, $uri, $headers, $body));
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        $this->note($uri);

        return $this->late($uri, $this->inner->sendBounded($method, $uri, $headers, $body, $timeoutSeconds));
    }

    private function note(string $uri): void
    {
        if (preg_match('#/local-activities/[^/]+/([^/]+)$#D', $uri, $request) === 1) {
            file_put_contents($this->log, $request[1]."\n", FILE_APPEND);
        }
    }

    /**
     * @param array<string, mixed>|null $answer
     * @return array<string, mixed>|null
     */
    private function late(string $uri, ?array $answer): ?array
    {
        $limit = $answer['start_to_close_deadline_at'] ?? null;
        if ($limit === null || !str_contains($uri, '/local-activities/') || !str_ends_with($uri, "/{$this->operation}")) {
            return $answer;
        }
        $left = (float) (new DateTimeImmutable($limit))->format('U.u') - microtime(true);
        if ($left <= 0 || $left > $this->secondsBefore) {
            return $answer;
        }
        usleep((int) (($left + 0.05) * 1e6));

        return ['server_time' => (new DateTimeImmutable())->format('Y-m-d\TH:i:s.up')] + $answer;
    }
}
