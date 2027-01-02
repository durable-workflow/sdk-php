<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use Throwable;

/**
 * @internal The Server didn't answer, or its answer says nothing about the request: no connection, a reset, a timeout, any 5xx and
 * 429, whatever reason stands in it. Each request of a worker can be repeated as it is. It names its task, attempt and lease, so
 * the Server decides about one that it may have recorded already. Only a refusal (any other 4xx) counts at once.
 */
final class TransientFailure
{
    /** Shared by every SDK: 0.25 s doubling to a 4 s cap, with full random jitter. */
    private const FIRST_SECONDS = 0.25;
    private const MAX_SECONDS = 4.0;
    /** The longest Server-suggested delay honoured for an untyped outage. */
    private const MAX_RETRY_AFTER_SECONDS = 60;

    public static function is(Throwable $error): bool
    {
        if ($error instanceof ExternalPayloadException) {
            // A large value isn't stored, so the request itself wasn't sent. The worker then records the steps before it.
            return $error->isTransientConnectionFailure() || $error->isPayloadDiscoveryUnavailable();
        }
        $status = match (true) {
            $error instanceof ServerException => $error->isTransientConnectionFailure() ? 503 : $error->status,
            $error instanceof TransportException => $error->transientConnectionFailure ? 503 : $error->status,
            default => null,
        };

        return $status === 429 || ($status >= 500 && $status <= 599);
    }

    /**
     * A read of a client that waits for a result: nobody answered, or the answer was 429, 502, 503 or
     * 504. Unlike for is(), an HTTP 500 is an answer (durable-workflow/.github#928).
     */
    public static function isUnansweredRead(ServerException $error): bool
    {
        return $error->isTransientConnectionFailure() || $error->isPayloadDiscoveryUnavailable()
            || in_array($error->status, [429, 502, 503, 504], true);
    }

    /**
     * The Server's suggested wait for an untyped outage, in whole seconds,
     * capped at 60: the body's `retry_after_seconds`, else a `Retry-After`
     * header as delta-seconds or an HTTP-date (read against $now, Unix
     * seconds). Null when neither gives a positive wait.
     */
    public static function retryAfterSeconds(Throwable $error, float $now): ?int
    {
        $details = $error instanceof ServerException ? $error->details
            : ($error instanceof TransportException ? $error->response : null);
        $seconds = is_array($details) ? ($details['retry_after_seconds'] ?? null) : null;
        if (!is_int($seconds) || $seconds <= 0) {
            $seconds = null;
            for ($cause = $error; $cause !== null && $seconds === null; $cause = $cause->getPrevious()) {
                if ($cause instanceof TransportException) {
                    $seconds = self::retryAfterHeader($cause->headers, $now);
                }
            }
        }

        return $seconds === null ? null : min($seconds, self::MAX_RETRY_AFTER_SECONDS);
    }

    /** @param array<string, string> $headers */
    private static function retryAfterHeader(array $headers, float $now): ?int
    {
        $value = null;
        foreach ($headers as $name => $header) {
            if (strtolower((string) $name) === 'retry-after') {
                $value = trim($header);
            }
        }
        if ($value === null || $value === '') {
            return null;
        }
        if (preg_match('/\A\d{1,10}\z/', $value) === 1) {
            $seconds = (int) $value;

            return $seconds > 0 ? $seconds : null;
        }
        // RFC 9110 HTTP-date in its preferred IMF-fixdate form, always GMT.
        $at = \DateTimeImmutable::createFromFormat('!D, d M Y H:i:s \\G\\M\\T', $value, new \DateTimeZone('UTC'));
        $errors = \DateTimeImmutable::getLastErrors();
        if ($at === false || ($errors !== false && ($errors['warning_count'] > 0 || $errors['error_count'] > 0))) {
            return null;
        }
        $seconds = (int) ceil($at->getTimestamp() - $now);

        return $seconds > 0 ? $seconds : null;
    }

    /** Full-jitter delay for the given 1-based attempt, never shorter than a bounded retry_after. */
    public static function delay(int $attempt, mixed $retryAfterSeconds = null): float
    {
        $ceiling = min(self::MAX_SECONDS, self::FIRST_SECONDS * 2 ** min(max(0, $attempt - 1), 16));
        $delay = $ceiling * random_int(0, 1_000_000) / 1_000_000;

        return is_int($retryAfterSeconds) && $retryAfterSeconds > 0
            ? max($delay, (float) min($retryAfterSeconds, self::MAX_RETRY_AFTER_SECONDS)) : $delay;
    }
}
