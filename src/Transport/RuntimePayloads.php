<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Exception\ExternalPayloadException;

/** Resolve only protocol envelope fields, never arbitrary application projections. */
final class RuntimePayloads
{
    public const SCHEMA = 'durable-workflow.v2.runtime-external-payload-reference.v1';

    /**
     * Marks a committed worker-history argument or result whose external bytes
     * differ from the recorded reference. Replay faults the workflow task at that
     * event instead of failing the whole poll; the marker carries no value.
     */
    private const UNVERIFIED_FIELD = 'external_payload_unverified';

    /** @var list<string> */
    private const VERIFIED_LATER_FIELDS = ['arguments', 'result'];

    /** @var array<string, string> */
    private array $fetched = [];
    private int $bytes = 0;

    /** @param array<string, string> $headers */
    public function __construct(
        private readonly Transport $transport,
        private readonly string $baseUri,
        private readonly array $headers,
        private readonly int $limit,
        private readonly ?RequestBudget $budget = null,
        /** @var (\Closure(): void)|null */
        private readonly ?\Closure $progress = null,
        private readonly bool $boundedProgress = false,
    ) {
    }

    /**
     * @param array<string, mixed> $response
     * @param list<list<int|string>>|null $payloadPaths
     * @return array<string, mixed>
     */
    public function response(array $response, string $requestPath, bool $worker, ?array $payloadPaths = null): array
    {
        $path = explode('?', $requestPath)[0];
        $paths = [];
        $deferred = [];
        if ($worker) {
            foreach (['arguments', 'workflow_arguments', 'query_arguments', 'signal_arguments', 'update_arguments'] as $field) {
                $paths[] = ['task', $field];
            }
            foreach ([['task', 'history_events'], ['history_events']] as $prefix) {
                foreach (self::VERIFIED_LATER_FIELDS as $field) {
                    $deferred[] = [...$prefix, '*', 'payload', $field];
                }
            }
            $paths = [...$paths, ...$this->historyPaths(['task', 'history_events']), ...$this->historyPaths(['history_events']),
                ...$this->exportPaths(['task', 'history_export'])];
        } else {
            $catalogCall = preg_match('~\A/service-catalog/calls/[^/]+\z~', $path) === 1;
            $catalogOutputAllowed = ($response['payloads_in_observer_namespace'] ?? null) === true;
            if ($catalogCall && $catalogOutputAllowed
                && !is_array($response['result_envelope'] ?? null)
                && is_array($response['output_payload_reference'] ?? null)) {
                // Keep the opaque reference while hydrating only the authorized
                // terminal output of this exact call, never arbitrary metadata.
                $response['result_envelope'] = ['codec' => 'avro', 'external_payload' => $response['output_payload_reference']];
            }
            foreach (['input_envelope', 'output_envelope', 'result_envelope'] as $field) {
                if ($catalogCall && !$catalogOutputAllowed) {
                    continue;
                }
                $paths[] = [$field];
            }
            if (preg_match('~\A/activities/[^/]+\z~', $path)) {
                $paths[] = ['result'];
            }
            if (str_starts_with($path, '/schedules')) {
                $paths[] = ['action', 'input'];
                $paths[] = ['schedules', '*', 'action', 'input'];
            }
            if (str_ends_with($path, '/history')) {
                $paths = [...$paths, ...$this->historyPaths(['events'])];
            }
            if (str_ends_with($path, '/export')) {
                $paths = [...$paths, ...$this->exportPaths([])];
            }
        }
        foreach ($payloadPaths ?? $paths as $segments) {
            $response = $this->at($response, $segments, $payloadPaths === null && in_array($segments, $deferred, true));
        }

        return $response;
    }

    /** @internal True for a committed history payload whose external bytes failed verification. */
    public static function isUnverifiedHistoryPayload(mixed $value): bool
    {
        return is_array($value) && count($value) === 2 && ($value['codec'] ?? null) === 'avro'
            && ($value[self::UNVERIFIED_FIELD] ?? null) === true;
    }

    /**
     * @param list<string> $prefix
     * @return list<list<string>>
     */
    private function historyPaths(array $prefix): array
    {
        $paths = [];
        foreach ([['arguments'], ['result'], ['output'], ['request_payload'], ['response_payload'],
            ['service_call', 'result_envelope'], ['response_or_failure_surface', 'result_envelope'],
            ['activity', 'arguments'], ['activity', 'result'],
            ['command', 'payload'], ['exception', 'details']] as $field) {
            $paths[] = [...$prefix, '*', 'payload', ...$field];
        }

        return $paths;
    }

    /**
     * @param list<string> $prefix
     * @return list<list<string>>
     */
    private function exportPaths(array $prefix): array
    {
        $paths = $this->historyPaths([...$prefix, 'history_events']);
        foreach ([['activities', '*', 'arguments'], ['activities', '*', 'result'], ['commands', '*', 'payload'],
            ['payloads', 'arguments', 'data'], ['payloads', 'output', 'data'], ['signals', '*', 'arguments'],
            ['timeline', '*', 'command', 'payload'], ['updates', '*', 'arguments'], ['updates', '*', 'result']] as $field) {
            $paths[] = [...$prefix, ...$field];
        }

        return $paths;
    }

    /** @param list<int|string> $segments */
    private function at(mixed $value, array $segments, bool $deferIntegrity = false): mixed
    {
        if ($segments === []) {
            if (!$deferIntegrity) {
                return $this->envelope($value);
            }
            try {
                return $this->envelope($value);
            } catch (ExternalPayloadException $exception) {
                // Only the bytes disagree with the committed reference. Replay
                // reports that event's sequence on the claimed task, so the run
                // stays open until the original object is restored.
                if ($exception->reason !== 'external_payload_integrity_mismatch') {
                    throw $exception;
                }

                return ['codec' => 'avro', self::UNVERIFIED_FIELD => true];
            }
        }
        if (!is_array($value)) {
            return $value;
        }
        $key = array_shift($segments);
        if ($key === '*') {
            foreach ($value as $index => $item) {
                $value[$index] = $this->at($item, $segments, $deferIntegrity);
            }
        } elseif (array_key_exists($key, $value)) {
            $value[$key] = $this->at($value[$key], $segments, $deferIntegrity);
        }

        return $value;
    }

    private function envelope(mixed $value): mixed
    {
        if (!is_array($value) || !array_key_exists('external_payload', $value)) {
            return $value;
        }
        if (count($value) !== 2 || ($value['codec'] ?? null) !== 'avro') {
            throw new ExternalPayloadException('Invalid runtime external payload reference.', 422, 'external_payload_unsupported');
        }
        $reference = self::validateReference($value['external_payload']);
        $key = $reference['reference_id'].':'.$reference['sha256'].':'.$reference['size_bytes'];
        if (!array_key_exists($key, $this->fetched)) {
            if ($reference['size_bytes'] > $this->limit - $this->bytes) {
                throw new ExternalPayloadException('External payloads exceed the configured per-response byte limit.', 413, 'external_payload_oversized');
            }
            if (!$this->transport instanceof PayloadTransport) {
                throw new ExternalPayloadException('The configured transport must implement PayloadTransport to read external payloads.', 415, 'external_payload_unsupported');
            }
            $headers = array_replace($this->headers, [
                'Accept' => 'application/octet-stream',
                'X-Durable-Workflow-Payload-Codec' => 'avro',
                'X-Durable-Workflow-Payload-Size' => (string) $reference['size_bytes'],
                'X-Durable-Workflow-Payload-SHA256' => $reference['sha256'],
            ]);
            // IDs cannot contain a URL or path. Use only the already authenticated runtime.
            $uri = $this->baseUri.'/api/external-payloads/v1/'.$reference['reference_id'];
            $this->progress?->__invoke();
            if ($this->boundedProgress && $this->progress !== null && $this->transport instanceof BoundedProgressPayloadTransport) {
                $blob = $this->transport->fetchPayloadWithBoundedProgress($uri, $headers, $reference['size_bytes'],
                    $this->progress, $this->budget?->remainingSeconds());
                $this->budget?->remainingSeconds();
            } elseif ($this->budget === null) {
                $blob = $this->progress !== null && $this->transport instanceof ProgressPayloadTransport
                    ? $this->transport->fetchPayloadWithProgress($uri, $headers, $reference['size_bytes'], $this->progress)
                    : $this->transport->fetchPayload($uri, $headers, $reference['size_bytes']);
            } else {
                if (!$this->transport instanceof BoundedPayloadTransport) {
                    throw new ExternalPayloadException('The cooperative transport must bound payload downloads.', 415, 'external_payload_unsupported');
                }
                $blob = $this->transport->fetchPayloadBounded($uri, $headers, $reference['size_bytes'], $this->budget->remainingSeconds());
                $this->budget->remainingSeconds();
            }
            if (strlen($blob) !== $reference['size_bytes'] || !hash_equals($reference['sha256'], hash('sha256', $blob))) {
                throw new ExternalPayloadException('Runtime payload bytes differ from the authenticated reference.', 422, 'external_payload_integrity_mismatch');
            }
            $this->bytes += strlen($blob);
            $this->fetched[$key] = $blob;
        }

        return ['codec' => 'avro', 'blob' => $this->fetched[$key]];
    }

    /** @return array{schema: string, reference_id: string, codec: string, size_bytes: int, sha256: string} */
    public static function validateReference(mixed $reference): array
    {
        if (!is_array($reference) || count($reference) !== 5 || ($reference['schema'] ?? null) !== self::SCHEMA
            || ($reference['codec'] ?? null) !== 'avro'
            || !is_string($reference['reference_id'] ?? null) || preg_match('/\Aep_[0-9A-HJKMNP-TV-Z]{26}\z/', $reference['reference_id']) !== 1
            || !is_string($reference['sha256'] ?? null) || preg_match('/\A[a-f0-9]{64}\z/', $reference['sha256']) !== 1
            || !is_int($reference['size_bytes'] ?? null) || $reference['size_bytes'] < 0) {
            throw new ExternalPayloadException('Invalid runtime external payload reference.', 422, 'external_payload_unsupported');
        }

        return $reference;
    }
}
