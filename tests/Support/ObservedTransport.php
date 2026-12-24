<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Transport\BoundedPayloadTransport;
use DurableWorkflow\Transport\BoundedPayloadUploadTransport;
use DurableWorkflow\Transport\BoundedProgressPayloadTransport;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Transport\RawJsonTransport;
use DurableWorkflow\Transport\ResponseStatusTransport;

/**
 * A connected check's transport: the default HTTP transport, with a hook before each
 * request and after each reply. Live checks use it to hold a route until history
 * reaches a chosen shape, and to keep the workflow task claims their fixtures replay.
 */
final class ObservedTransport implements BoundedPayloadTransport, BoundedPayloadUploadTransport, BoundedTransport,
    BoundedProgressPayloadTransport, ResponseStatusTransport, RawJsonTransport
{
    private readonly Psr18Transport $inner;

    /**
     * @param (Closure(string, array<string, mixed>|null): void)|null $before Called with each request's URI and body.
     * @param (Closure(string, array<string, mixed>|list<mixed>|null): void)|null $after Called with each URI and its reply.
     */
    public function __construct(private readonly ?Closure $before = null, private readonly ?Closure $after = null)
    {
        $this->inner = new Psr18Transport();
    }

    /**
     * Append each workflow task claim a reply carries, without its history, to a JSON lines file.
     *
     * @return Closure(string, array<string, mixed>|list<mixed>|null): void
     */
    public static function claimRecorder(string $file): Closure
    {
        $record = static function (mixed $value) use (&$record, $file): void {
            if (!is_array($value)) {
                return;
            }
            if (is_string($value['task_id'] ?? null) && is_string($value['run_id'] ?? null) && array_key_exists('history_events', $value)) {
                unset($value['history_events']);
                file_put_contents($file, json_encode($value, JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n", FILE_APPEND | LOCK_EX);

                return;
            }
            foreach ($value as $nested) {
                $record($nested);
            }
        };

        return static function (string $uri, ?array $reply) use ($record): void {
            $record($reply);
        };
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        $this->before?->__invoke($uri, $body);

        return $this->observe($uri, $this->inner->send($method, $uri, $headers, $body));
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        $this->before?->__invoke($uri, $body);

        return $this->observe($uri, $this->inner->sendBounded($method, $uri, $headers, $body, $timeoutSeconds));
    }

    public function supportsBoundedRequests(): bool
    {
        return $this->inner->supportsBoundedRequests();
    }

    public function lastResponseStatus(): ?int
    {
        return $this->inner->lastResponseStatus();
    }

    public function sendForJsonText(string $method, string $uri, array $headers): string
    {
        return $this->inner->sendForJsonText($method, $uri, $headers);
    }

    public function fetchPayload(string $uri, array $headers, int $maxBytes): string
    {
        return $this->inner->fetchPayload($uri, $headers, $maxBytes);
    }

    public function fetchPayloadBounded(string $uri, array $headers, int $maxBytes, int $timeoutSeconds): string
    {
        return $this->inner->fetchPayloadBounded($uri, $headers, $maxBytes, $timeoutSeconds);
    }

    public function fetchPayloadWithProgress(string $uri, array $headers, int $maxBytes, Closure $progress): string
    {
        return $this->inner->fetchPayloadWithProgress($uri, $headers, $maxBytes, $progress);
    }

    public function fetchPayloadWithBoundedProgress(string $uri, array $headers, int $maxBytes, Closure $progress, ?int $timeoutSeconds = null): string
    {
        return $this->inner->fetchPayloadWithBoundedProgress($uri, $headers, $maxBytes, $progress, $timeoutSeconds);
    }

    public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->inner->uploadPayload($uri, $headers, $blob, $timeoutSeconds);
    }

    public function uploadPayloadBounded(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->inner->uploadPayloadBounded($uri, $headers, $blob, $timeoutSeconds);
    }

    /**
     * @param array<string, mixed>|list<mixed>|null $reply
     * @return array<string, mixed>|list<mixed>|null
     */
    private function observe(string $uri, ?array $reply): ?array
    {
        $this->after?->__invoke($uri, $reply);

        return $reply;
    }
}
