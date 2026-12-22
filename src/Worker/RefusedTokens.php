<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use Throwable;

/**
 * @internal How long the Server has been refusing this worker's token, for each kind of request
 * (durable-workflow/.github#911).
 *
 * A running worker goes on after a 401 or 403, because a proxy can have a short fault and a token can
 * be rotated. Only a success of the same kind ends a refusal: otherwise a worker whose heartbeats are
 * refused would stay alive for good because its polls succeed.
 */
final class RefusedTokens
{
    private const REASON = 'token_refused';

    /** @var array<string, array{since: float, status: int, count: int}> */
    private array $refused = [];

    private string $last = 'request';

    public function __construct(private readonly float $limitSeconds)
    {
    }

    public function answered(string $method, string $path, int $status, float $now): void
    {
        $kind = self::kind($method, $path);
        if (in_array($status, [401, 403], true)) {
            $this->last = $kind;
            $this->refused[$kind] = ['since' => $this->refused[$kind]['since'] ?? $now, 'status' => $status,
                'count' => ($this->refused[$kind]['count'] ?? 0) + 1];
        } elseif ($status > 0 && $status < 500) {
            unset($this->refused[$kind]);
        }
    }

    /** The refusal behind an error, if the worker goes on after it. */
    public function refusal(Throwable $error): ServerException|TransportException|null
    {
        for ($cause = $error; $cause !== null && $this->limitSeconds > 0; $cause = $cause->getPrevious()) {
            if (($cause instanceof ServerException || $cause instanceof TransportException) && in_array($cause->status, [401, 403], true)) {
                $reason = $cause instanceof ServerException ? $cause->reason : $cause->response['reason'] ?? null;

                // A refused registration isn't a refused token.
                return is_string($reason) && str_starts_with($reason, 'worker_registration') ? null : $cause;
            }
        }

        return null;
    }

    /** @return array{kind: string, status: int, count: int} the refusal that was seen last */
    public function last(): array
    {
        $refused = $this->refused[$this->last] ?? ['status' => 401, 'count' => 1];

        return ['kind' => $this->last, 'status' => $refused['status'], 'count' => $refused['count']];
    }

    /** The error that ends the worker, once the kind of request that was refused last was refused for the whole time. */
    public function expired(float $now, ?Throwable $previous = null): ?ServerException
    {
        if ($previous instanceof ServerException && $previous->reason === self::REASON) {
            return $previous;
        }
        $refused = $this->refused[$this->last] ?? null;
        if ($refused === null || $now - $refused['since'] < $this->limitSeconds) {
            return null;
        }

        return new ServerException(sprintf('The Server has refused the %s of this worker for %s (HTTP %d). Check the worker\'s token and its role.',
            $this->last, self::duration($now - $refused['since']), $refused['status']), $refused['status'], self::REASON, null, $previous);
    }

    public function limit(): string
    {
        return self::duration($this->limitSeconds);
    }

    private static function duration(float $seconds): string
    {
        [$count, $unit] = $seconds >= 120 ? [(int) floor($seconds / 60), 'minute'] : [max(1, (int) round($seconds)), 'second'];

        return "{$count} {$unit}".($count === 1 ? '' : 's');
    }

    private static function kind(string $method, string $path): string
    {
        $path = explode('?', $path)[0];
        if (preg_match('#^/worker/(workflow|activity|query)-tasks/(?:[^/]+/)?([a-z-]+)$#', $path, $found) === 1) {
            return $found[1].' '.(in_array($found[2], ['complete', 'fail'], true) ? 'completion' : str_replace('-', ' ', $found[2]));
        }

        return match (true) {
            $path === '/worker/heartbeat' => 'worker heartbeat',
            $path === '/worker/register' => 'worker registration',
            str_starts_with($path, '/cluster/') => 'Server information',
            default => 'request '.strtoupper($method).' '.(string) preg_replace('#/[^/]*[0-9A-Z][^/]*#', '/…', $path),
        };
    }
}
