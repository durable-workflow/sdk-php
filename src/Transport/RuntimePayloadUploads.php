<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Version;
use DurableWorkflow\Failure\FailureReportLimiter;
use DurableWorkflow\Worker\TransientFailure;

/** Namespace-scoped discovery and request-local, content-addressed uploads.
 * @phpstan-type PayloadSlot array{path: list<int|string>, blob: string}
 * @phpstan-type UploadPolicy array{threshold_bytes: int, max_bytes: int, value_bytes: int, request_bytes: int, timeout_seconds: int, status: string, completion_request_bytes?: mixed, completion_context?: bool, scope_completion_context?: bool}
 * @phpstan-type UploadRequest array{headers: array<string, string>, path: string, worker: bool, budget: RequestBudget|null, until: float|null}
 */
final class RuntimePayloadUploads
{
    private const POLICY_SECONDS = 60;

    /** How long a policy kept through a discovery outage is used before discovery is tried again. */
    private const STALE_POLICY_RETRY_SECONDS = 10;

    /**
     * How long the uploads of a request may take together if all of its values also fit inline. A task's lease can be as short as
     * 10 seconds, and it was renewed up to 3 seconds ago.
     */
    private const OPTIONAL_UPLOAD_SECONDS = 5;

    private const COMPLETION_SCHEMA = 'durable-workflow.v2.payload-completion-context.v1';
    private const PREPARED_COMPLETION_SCHEMA = 'durable-workflow.v2.payload-completion-context.v2';
    private const COMPLETION_HEADER = 'X-Durable-Workflow-Payload-Completion';
    /** @var array<string, list<string>> */
    public const COMMAND_FIELDS = [
        'complete_workflow' => ['result'],
        'schedule_activity' => ['arguments'],
        'start_child_workflow' => ['arguments'],
        'continue_as_new' => ['arguments'],
        'complete_update' => ['result'],
        'record_side_effect' => ['result'],
        'record_local_activity' => ['arguments', 'result'],
        'prepare_local_activity' => ['arguments'],
        'start_service_operation' => ['request_payload'],
        'upsert_memo' => ['entries'],
        'signal_external_workflow' => ['arguments'],
    ];

    /**
     * Their values always go inline. The Server takes no reference as an update's result. A prepared local activity can be sent
     * again, and the Server takes the same arguments for others if they were inline before (durable-workflow/server#2341).
     */
    private const INLINE_COMMANDS = ['complete_update', 'prepare_local_activity'];

    /** @var array<int, array{expires: float, policy: array<string, mixed>}> */
    private array $policies = [];

    public function __construct(private readonly Transport $transport, private readonly string $baseUri)
    {
    }

    /**
     * Null if each value of the command fits, or else what to tell the user.
     *
     * @param array<array-key, mixed> $command
     */
    public static function refusal(array $command, PayloadLimits $limits): ?string
    {
        $bytes = array_map(static fn (string $field): int => self::bytes($command[$field] ?? null), self::COMMAND_FIELDS[$command['type'] ?? ''] ?? []);
        $items = array_map(static fn (mixed $item): int => self::bytes(is_array($item) ? $item['payload'] ?? null : null), $command['workflow_stream']['items'] ?? []);

        return $limits->inlineRefusal(max([0, ...$items])) ?? (in_array($command['type'] ?? null, self::INLINE_COMMANDS, true)
            ? $limits->inlineRefusal(max([0, ...$bytes])) : $limits->refusal(max([0, ...$bytes])));
    }

    private static function bytes(mixed $value): int
    {
        $blob = is_array($value) ? $value['blob'] ?? null : $value;

        return is_string($blob) ? strlen($blob) : 0;
    }

    /** @param array<string, string> $headers */
    public function payloadLimits(array $headers): ?PayloadLimits
    {
        if (!$this->transport instanceof PayloadUploadTransport) {
            return null;
        }
        try {
            $limits = self::limits($this->requestPolicy([], '', true, $headers, null));
        } catch (TransportException|ExternalPayloadException) {
            return null;
        }

        return !$this->isOld() ? $limits : $limits->withNewer(function () use ($headers): ?PayloadLimits {
            try {
                return self::limits($this->requestPolicy([], '', true, $headers, null, $this->isOld()));
            } catch (TransportException|ExternalPayloadException) {
                return null;
            }
        });
    }

    /**
     * What a worker has read about the Server anyway.
     *
     * @param array<string, mixed> $info
     */
    public function learn(array $info): void
    {
        if (!$this->transport instanceof PayloadUploadTransport) {
            return;
        }
        try {
            $this->policies[1] = ['expires' => hrtime(true) / 1e9 + self::POLICY_SECONDS, 'policy' => self::policyOf($info)];
        } catch (ExternalPayloadException) {
            unset($this->policies[1]); // The next request with a value reads it again, and says what's wrong.
        }
    }

    /** Whether the worker's policy could be another one by now. */
    public function isOld(): bool
    {
        return ($this->policies[1]['expires'] ?? INF) <= hrtime(true) / 1e9;
    }

    /** @param UploadPolicy $policy */
    private static function limits(array $policy): PayloadLimits
    {
        $storage = !in_array($policy['status'], PayloadLimits::WITHOUT_STORAGE, true);
        $completion = $policy['completion_request_bytes'] ?? null;

        return new PayloadLimits($storage ? $policy['max_bytes'] : $policy['value_bytes'], $policy['value_bytes'], is_int($completion) ? $completion : $policy['request_bytes'], $storage);
    }

    /**
     * @param array<string, mixed> $body
     * @param array<string, string> $headers
     * @return array<string, mixed>
     */
    public function request(array $body, string $method, string $path, bool $worker, array $headers, ?RequestBudget $budget = null, ?FailureReportLimiter $failureReports = null, bool $protectPayloads = false): array
    {
        try {
            return $this->stored($body, $method, $path, $worker, $headers, $budget, $failureReports, $protectPayloads);
        } catch (ExternalPayloadException $tooLarge) {
            if (!$worker || $tooLarge->reason !== 'external_payload_oversized' || !$this->isOld()) {
                throw $tooLarge;
            }

            return $this->stored($body, $method, $path, $worker, $headers, $budget, $failureReports, $protectPayloads, again: true);
        }
    }

    /**
     * @param array<string, mixed> $body
     * @param array<string, string> $headers
     * @return array<string, mixed>
     */
    private function stored(array $body, string $method, string $path, bool $worker, array $headers, ?RequestBudget $budget, ?FailureReportLimiter $failureReports, bool $protectPayloads, bool $again = false): array
    {
        if (!$this->transport instanceof PayloadUploadTransport || !in_array(strtoupper($method), ['POST', 'PUT', 'PATCH'], true)) {
            return $body;
        }
        $slots = $this->paths($body, explode('?', $path)[0], $worker, $protectPayloads);
        $payloads = $this->payloads($body, $slots);
        $requestBytesLimit = $failureReports?->limitForRequest($path, $body);
        if ($requestBytesLimit !== null) {
            $body = $this->failureMetadata($body, $payloads, $path, $failureReports);
            $payloads = $this->payloads($body, $slots);
        }
        $commandCompletion = $worker && preg_match('~\A/worker/(?:workflow-tasks/[^/]+/(?:complete|cancellation-scopes/checkpoint)|activity-tasks/[^/]+/continuation/complete)\z~', $path) === 1;
        if ($payloads === [] && !$commandCompletion) {
            return $body;
        }

        $policy = $this->requestPolicy($body, $path, $worker, $headers, $budget, $again);
        $inlineLimit = $policy['request_bytes'];
        $policy = $this->completionPolicy($policy, $commandCompletion);
        if ($this->maySubmitInlineCompletion($policy, $payloads, $inlineLimit, $requestBytesLimit, $commandCompletion)) {
            return $body;
        }
        if ($requestBytesLimit !== null) {
            $policy['request_bytes'] = min($policy['request_bytes'], $requestBytesLimit);
        }
        if ($commandCompletion && str_starts_with($path, '/worker/activity-tasks/')) {
            $payloads = $this->continuationUploads($body, $payloads, $policy, $inlineLimit, $requestBytesLimit);
            if ($payloads === null) {
                return $body;
            }
        }
        $inline = $body;
        $selected = $this->plan($body, $payloads, $policy);
        if ($selected === []) {
            return $inline;
        }
        // The threshold only says what goes to the storage while it takes something. If an upload fails, every value that fits
        // goes inline. Otherwise the task would fail, and its local activities would run again.
        $fits = strlen($payloads[0]['blob']) <= $policy['value_bytes'] && $this->jsonSize($inline) <= $policy['request_bytes'];
        $until = $fits ? hrtime(true) / 1e9 + min(self::OPTIONAL_UPLOAD_SECONDS, ($budget?->remainingSeconds() ?? INF) / 2) : null;
        try {
            return $this->uploadSelected($body, $payloads, $selected, $policy,
                ['headers' => $headers, 'path' => $path, 'worker' => $worker, 'budget' => $budget, 'until' => $until]);
        } catch (ExternalPayloadException $exception) {
            if ($fits) {
                $budget?->remainingSeconds();

                return $inline;
            }
            throw $exception;
        }
    }

    /** @param UploadPolicy $policy
     * @return UploadPolicy
     */
    private function completionPolicy(array $policy, bool $completion): array
    {
        if (!$completion || !array_key_exists('completion_request_bytes', $policy)) {
            return $policy;
        }
        $limit = $policy['completion_request_bytes'];
        if (!is_int($limit) || $limit < 1) {
            throw new ExternalPayloadException('Invalid workflow-task completion limit in runtime discovery.', 422, 'external_payload_unsupported');
        }
        $policy['request_bytes'] = $limit;

        return $policy;
    }

    /** @param UploadPolicy $policy
     * @param list<PayloadSlot> $payloads
     */
    private function maySubmitInlineCompletion(array $policy, array $payloads, int $inlineLimit, ?int $reportLimit, bool $completion): bool
    {
        // Individually valid values need no unavailable external storage. The
        // Server settles an oversized aggregate through its typed refusal.
        return $completion && $reportLimit === null && array_key_exists('completion_request_bytes', $policy)
            && in_array($policy['status'], PayloadLimits::WITHOUT_STORAGE, true)
            && array_filter($payloads, static fn (array $payload): bool => strlen($payload['blob']) > $inlineLimit) === [];
    }

    /** @param array<string, mixed> $body
     * @param list<PayloadSlot> $payloads
     * @param UploadPolicy $policy
     * @return list<PayloadSlot>|null Null means no authorized rewrite fits; submit unchanged once.
     */
    private function continuationUploads(array $body, array $payloads, array $policy, int $inlineLimit, ?int $reportLimit): ?array
    {
        $results = [];
        $smallest = $body;
        foreach ($payloads as $payload) {
            // Commands stay inline even when their bytes equal the result.
            if ($payload['path'] !== ['result']) {
                if (strlen($payload['blob']) > $inlineLimit) {
                    throw new ExternalPayloadException('Continuation command payload exceeds the inline value limit.', 413, 'external_payload_oversized');
                }
                continue;
            }
            if (strlen($payload['blob']) > $policy['max_bytes']) {
                throw new ExternalPayloadException('Encoded payload exceeds the runtime upload limit.', 413, 'external_payload_oversized');
            }
            $results[] = $payload;
            $this->placeholder($smallest, $payload);
        }
        if ($reportLimit === null && array_key_exists('completion_request_bytes', $policy)
            && $this->jsonSize($smallest) > $policy['request_bytes']) {
            // Avoid a futile partial result upload before structural settlement.
            return null;
        }

        return $results;
    }

    /** @internal Forget discovered policies; the next request reads cluster info again. */
    public function forgetPolicies(): void
    {
        $this->policies = [];
    }

    /** @param array<string, mixed> $body
     * @param array<string, string> $headers
     * @return UploadPolicy
     */
    private function requestPolicy(array $body, string $path, bool $worker, array $headers, ?RequestBudget $budget, bool $again = false): array
    {
        try {
            return $this->policy($headers, $worker, $budget, $again);
        } catch (TransportException $exception) {
            $key = (int) $worker;
            if (isset($this->policies[$key]) && TransientFailure::is($exception)) {
                // Discovery is read-only and the Server validates every request,
                // so an outage of it keeps the last policy this transport read.
                // The read is tried again later, not before every request.
                $this->policies[$key]['expires'] = hrtime(true) / 1e9 + self::STALE_POLICY_RETRY_SECONDS;

                return $this->policies[$key]['policy'];
            }
            $discovery = $exception->response;
            if ($worker
                && preg_match('~\A/worker/activity-tasks/([^/]+)/complete\z~', $path, $matches) === 1
                && $exception->status === 503
                && is_array($discovery) && !array_is_list($discovery)
                && ($discovery['reason'] ?? null) === 'backend_unavailable'
                && ($discovery['operation'] ?? null) === 'cluster_info'
                && ($discovery['retryable'] ?? null) === true
                && is_string($body['activity_attempt_id'] ?? null)
                && $body['activity_attempt_id'] !== ''
                && is_string($body['lease_owner'] ?? null)
                && $body['lease_owner'] !== '') {
                // Discovery failed before any upload or task completion was
                // sent. Preserve the completion bytes and its lease fence.
                $retryAfter = $discovery['retry_after_seconds'] ?? null;
                throw new ExternalPayloadException(
                    'Runtime payload policy discovery is temporarily unavailable.',
                    503,
                    'payload_discovery_unavailable',
                    [
                        'reason' => 'payload_discovery_unavailable',
                        'operation' => 'complete_activity_task',
                        'request_admitted' => false,
                        'retryable' => true,
                        'task_id' => rawurldecode($matches[1]),
                        'activity_attempt_id' => $body['activity_attempt_id'],
                        'lease_owner' => $body['lease_owner'],
                        'retry_after_seconds' => is_int($retryAfter) && $retryAfter > 0 ? $retryAfter : 1,
                    ],
                    $exception,
                );
            }
            if ($worker && TransientFailure::is($exception)) {
                // Nothing has been sent: the Worker may repeat this request
                // once discovery answers again.
                $retryAfter = is_array($discovery) ? ($discovery['retry_after_seconds'] ?? null) : null;
                throw new ExternalPayloadException('Runtime payload policy discovery is temporarily unavailable.', 503,
                    'payload_discovery_unavailable', ['reason' => 'payload_discovery_unavailable', 'operation' => 'cluster_info',
                        'request_admitted' => false, 'retryable' => true,
                        'retry_after_seconds' => is_int($retryAfter) && $retryAfter > 0 ? $retryAfter : 1], $exception);
            }

            throw $exception;
        }
    }

    /** @param array<string, mixed> $body
     * @param list<PayloadSlot> $payloads
     * @param UploadPolicy $policy
     * @return array<int, array<string, mixed>>
     */
    private function plan(array &$body, array &$payloads, array $policy): array
    {
        $wholeRequest = $this->jsonSize($body);
        $withoutStorage = in_array($policy['status'], PayloadLimits::WITHOUT_STORAGE, true);
        $threshold = $policy['status'] === 'available' ? $policy['threshold_bytes'] : $policy['value_bytes'];
        // Plan the entire request before uploading anything. Several individually
        // inline values can still exceed the ordinary JSON request limit.
        $selected = [];
        usort($payloads, static fn (array $a, array $b): int => strlen($b['blob']) <=> strlen($a['blob']));
        foreach ($payloads as $index => $payload) {
            if (strlen($payload['blob']) > ($withoutStorage ? $policy['value_bytes'] : $policy['max_bytes'])) {
                throw new ExternalPayloadException('The value is too large: '.self::limits($policy)->refusal(strlen($payload['blob'])), 413, 'external_payload_oversized');
            }
            if (strlen($payload['blob']) > $threshold) {
                $selected[$index] = $this->placeholder($body, $payload);
            }
        }
        foreach ($payloads as $index => $payload) {
            if ($this->jsonSize($body) <= $policy['request_bytes']) {
                break;
            }
            if (!isset($selected[$index])) {
                $selected[$index] = $this->placeholder($body, $payload);
            }
        }
        if ($selected !== [] && $withoutStorage) {
            $bytes = max(strlen($payloads[0]['blob']), $wholeRequest);
            throw new ExternalPayloadException('The value is too large: '.self::limits($policy)->refusal($bytes), 413, 'external_payload_oversized');
        }
        if ($this->jsonSize($body) > $policy['request_bytes']) {
            throw new ExternalPayloadException('Request metadata exceeds the ordinary API limit even with external payloads.', 413, 'payload_too_large');
        }
        if ($selected !== [] && $policy['status'] !== 'available') {
            throw new ExternalPayloadException('Namespace runtime external payload storage is not available.', 503, 'external_payload_unavailable',
                ['reason' => 'external_payload_unavailable', 'retryable' => false]); // Its setting is wrong, so waiting doesn't help.
        }

        return $selected;
    }

    /** @param array<string, string> $uploadHeaders
     * @param UploadPolicy $policy
     * @return array<string, mixed>
     */
    private function uploadBlob(array $uploadHeaders, string $blob, array $policy, ?RequestBudget $budget, ?float $until): array
    {
        $transport = $this->transport;
        if (!$transport instanceof PayloadUploadTransport) {
            throw new ExternalPayloadException('The transport must support payload uploads.', 415, 'external_payload_unsupported');
        }
        $uri = $this->baseUri.'/api/external-payloads/v1';
        if ($budget !== null && !$transport instanceof BoundedPayloadUploadTransport) {
            throw new ExternalPayloadException('The cooperative transport must bound payload uploads.', 415, 'external_payload_unsupported');
        }
        $deadline = hrtime(true) / 1e9 + $policy['timeout_seconds'];
        $timeout = $policy['timeout_seconds'];
        if ($until !== null) {
            $timeout = min($timeout, (int) ceil($until - hrtime(true) / 1e9));
            if ($timeout < 1) {
                throw new TransportException('The uploads took too long.', transientConnectionFailure: true);
            }
        }
        for ($attempt = 0; ; ++$attempt) {
            try {
                if ($budget === null) {
                    return $transport->uploadPayload($uri, $uploadHeaders, $blob, $timeout);
                }
                $response = $transport->uploadPayloadBounded($uri, $uploadHeaders, $blob, min($budget->remainingSeconds(), $timeout));
                $budget->remainingSeconds();

                return $response;
            } catch (TransportException $exception) {
                // A reservation or object can already exist after this refusal.
                // Retry only the upload, with identical bytes and completion
                // context, once within the original upload/request budget.
                $timeout = (int) floor($deadline - hrtime(true) / 1e9);
                if ($until !== null || $attempt !== 0 || $exception->status !== 503
                    || ($exception->response['schema'] ?? null) !== 'durable-workflow.v2.runtime-external-payload-error.v1'
                    || ($exception->response['reason'] ?? null) !== 'external_payload_unavailable'
                    || ($exception->response['retryable'] ?? null) !== true
                    || $timeout < 1) {
                    throw $exception;
                }
                $budget?->remainingSeconds();
            }
        }
    }

    /** @param array<string, mixed> $body
     * @param list<PayloadSlot> $payloads
     * @param array<int, array<string, mixed>> $selected
     * @param UploadPolicy $policy
     * @param UploadRequest $request
     * @return array<string, mixed>
     */
    private function uploadSelected(array $body, array $payloads, array $selected, array $policy, array $request): array
    {
        $uploaded = [];
        foreach ($selected as $index => $expected) {
            $key = $expected['sha256'].':'.$expected['size_bytes'];
            $uploaded[$key] ??= $this->uploadReference($body, $payloads[$index], $expected, $policy, $request);
            $this->replace($body, $payloads[$index]['path'], $uploaded[$key]);
        }
        return $body;
    }

    /** @param array<string, mixed> $body
     * @param PayloadSlot $payload
     * @param array<string, mixed> $expected
     * @param UploadPolicy $policy
     * @param UploadRequest $request
     * @return array<string, mixed>
     */
    private function uploadReference(array $body, array $payload, array $expected, array $policy, array $request): array
    {
        $blob = $payload['blob'];
        $headers = array_replace($request['headers'], [
            'Content-Type' => 'application/octet-stream', 'Accept' => 'application/json',
            'X-Durable-Workflow-Payload-Codec' => 'avro', 'X-Durable-Workflow-Payload-Size' => (string) strlen($blob),
            'X-Durable-Workflow-Payload-SHA256' => $expected['sha256'],
        ]);
        try {
            $response = $this->sendWithCompletionFallback($body, $payload, $headers, $policy, $request);
        } catch (TransportException $exception) {
            $reason = $exception->response['reason'] ?? null;
            $reason = is_string($reason) ? $reason : match ($exception->status) {
                401, 403 => 'external_payload_unauthorized', 413 => 'external_payload_oversized',
                415, 422 => 'external_payload_unsupported', default => 'external_payload_unavailable',
            };
            throw new ExternalPayloadException('Runtime external payload upload failed.', $exception->status ?? 0,
                $reason, $exception->response, $exception);
        }
        return $this->validateUploadReference($response, $blob, $expected);
    }

    /** @param array<string, mixed> $body
     * @param PayloadSlot $payload
     * @param array<string, string> $headers
     * @param UploadPolicy $policy
     * @param UploadRequest $request
     * @return array<string, mixed>
     */
    private function sendWithCompletionFallback(array $body, array $payload, array $headers, array $policy, array $request): array
    {
        try {
            return $this->uploadBlob($headers, $payload['blob'], $policy, $request['budget'], $request['until']);
        } catch (TransportException $refusal) {
            $cooperative = ($headers['X-Durable-Workflow-Protocol-Version'] ?? null) === Version::WORKER_PROTOCOL;
            $context = $request['worker'] && ($policy['completion_context'] ?? false)
                ? $this->completionContext($body, $request['path'], $payload['path'],
                    ($policy['scope_completion_context'] ?? false) && $cooperative) : null;
            if ($context === null || $refusal->status !== 503
                || ($refusal->response['reason'] ?? null) !== 'storage_pressure'
                || ($refusal->response['storage_state'] ?? null) !== 'draining'
                || ($refusal->response['request_admitted'] ?? null) !== false) {
                throw $refusal;
            }
            // Bind only the original completion after this exact refusal.
            $headers[self::COMPLETION_HEADER] = $context;
            return $this->uploadBlob($headers, $payload['blob'], $policy, $request['budget'], $request['until']);
        }
    }

    /** @param array<string, mixed> $response
     * @param array<string, mixed> $expected
     * @return array<string, mixed>
     */
    private function validateUploadReference(array $response, string $blob, array $expected): array
    {
        if (($response['schema'] ?? null) !== 'durable-workflow.v2.runtime-external-payload-upload.v1'
            || ($response['transport_version'] ?? null) !== 1) {
            throw new ExternalPayloadException('Unsupported runtime upload response.', 422, 'external_payload_unsupported');
        }
        $reference = RuntimePayloads::validateReference($response['reference'] ?? null);
        if ($reference['size_bytes'] !== strlen($blob) || !hash_equals($expected['sha256'], $reference['sha256'])) {
            throw new ExternalPayloadException('Runtime upload reference differs from the submitted bytes.', 422, 'external_payload_integrity_mismatch');
        }
        return $reference;
    }

    /** @param array<string, string> $headers
     * @return UploadPolicy
     */
    private function policy(array $headers, bool $worker, ?RequestBudget $budget, bool $again): array
    {
        $key = (int) $worker;
        // No report of a worker waits for a newer one. The worker reads it again when it has nothing to report (Client::readClusterInfoAgain()).
        if (isset($this->policies[$key]) && !$again && ($worker || $this->policies[$key]['expires'] > hrtime(true) / 1e9)) {
            return $this->policies[$key]['policy'];
        }
        // Discovery accepts either runtime role. Never require a client key in a worker.
        unset($headers['X-Durable-Workflow-Protocol-Version']);
        $headers['X-Durable-Workflow-Control-Plane-Version'] = Version::CONTROL_PLANE_PROTOCOL;
        if ($budget === null) {
            $info = $this->transport->send('GET', $this->baseUri.'/api/cluster/info', $headers);
        } else {
            if (!$this->transport instanceof BoundedTransport || !$this->transport->supportsBoundedRequests()) {
                throw new ExternalPayloadException('The cooperative transport must bound payload discovery.', 415, 'external_payload_unsupported');
            }
            $info = $this->transport->sendBounded('GET', $this->baseUri.'/api/cluster/info', $headers, null, $budget->remainingSeconds());
            $budget->remainingSeconds();
        }
        $policy = self::policyOf($info ?? []);
        $this->policies[$key] = ['expires' => hrtime(true) / 1e9 + self::POLICY_SECONDS, 'policy' => $policy];

        return $policy;
    }

    /**
     * @param array<array-key, mixed> $info
     * @return UploadPolicy
     */
    private static function policyOf(array $info): array
    {
        $storage = $info['namespace']['external_payload_storage'] ?? [];
        $manifest = $storage['transport'] ?? null;
        $requestLimit = $info['limits']['max_payload_bytes'] ?? 2097152;
        if (!is_int($requestLimit) || $requestLimit < 1) {
            throw new ExternalPayloadException('Invalid ordinary request limit in runtime discovery.', 422, 'external_payload_unsupported');
        }
        if ($manifest === null) {
            $policy = ['threshold_bytes' => $requestLimit, 'max_bytes' => $requestLimit, 'value_bytes' => $requestLimit,
                'request_bytes' => $requestLimit, 'timeout_seconds' => 30, 'status' => 'unsupported'];
        } else {
            $threshold = $storage['threshold_bytes'] ?? null;
            $max = $manifest['limits']['max_payload_bytes'] ?? null;
            $timeout = $manifest['limits']['request_timeout_seconds'] ?? null;
            if (!is_array($manifest) || ($manifest['schema'] ?? null) !== 'durable-workflow.v2.runtime-external-payload-transport.v1'
                || ($manifest['version'] ?? null) !== 1 || ($manifest['reference_schema'] ?? null) !== RuntimePayloads::SCHEMA
                || ($manifest['mode'] ?? null) !== 'authenticated_namespace_runtime'
                || ($manifest['upload']['method'] ?? null) !== 'POST' || ($manifest['upload']['path'] ?? null) !== '/api/external-payloads/v1'
                || ($manifest['fetch']['method'] ?? null) !== 'GET' || ($manifest['fetch']['path_template'] ?? null) !== '/api/external-payloads/v1/{referenceId}'
                || !is_int($threshold) || $threshold < 1 || !is_int($max) || $max < $threshold
                || !is_int($timeout) || $timeout < 1) {
                throw new ExternalPayloadException('Unsupported namespace runtime payload transport discovery.', 422, 'external_payload_unsupported');
            }
            $policy = ['threshold_bytes' => $threshold, 'max_bytes' => $max, 'value_bytes' => $requestLimit, 'request_bytes' => $requestLimit,
                'timeout_seconds' => $timeout, 'status' => is_string($storage['status'] ?? null) ? $storage['status'] : 'unavailable',
                'completion_context' => ($manifest['upload']['completion_context']['schema'] ?? null) === self::COMPLETION_SCHEMA
                    && ($manifest['upload']['completion_context']['header'] ?? null) === self::COMPLETION_HEADER,
                'scope_completion_context' => ($manifest['upload']['completion_context']['scope_schema'] ?? null) === self::PREPARED_COMPLETION_SCHEMA];
        }
        if (is_array($info['limits'] ?? null) && array_key_exists('max_workflow_task_completion_bytes', $info['limits'])) {
            // Validate only on the completion route; this field grants no authority
            // to widen an ordinary endpoint or an older producer's request limit.
            $policy['completion_request_bytes'] = $info['limits']['max_workflow_task_completion_bytes'];
        }

        return $policy;
    }

    /** @param array<string, mixed> $body
     * @return list<list<int|string>>
     */
    private function paths(array $body, string $path, bool $worker, bool $protectPayloads): array
    {
        $paths = [];
        if ($worker) {
            $continuation = preg_match('~\A/worker/activity-tasks/[^/]+/continuation/complete\z~', $path) === 1;
            if ($continuation || preg_match('~\A/worker/workflow-tasks/[^/]+/(?:complete|cancellation-scopes/checkpoint)\z~', $path)) {
                $prefix = $continuation ? ['continuation', 'commands'] : ['commands'];
                $commands = $continuation ? ($body['continuation']['commands'] ?? []) : ($body['commands'] ?? []);
                if ($continuation) {
                    $paths[] = ['result'];
                }
                foreach ($commands as $index => $command) {
                    if (!is_array($command)) {
                        continue;
                    }
                    foreach (in_array($command['type'] ?? null, self::INLINE_COMMANDS, true) ? [] : self::COMMAND_FIELDS[$command['type'] ?? ''] ?? [] as $field) {
                        $paths[] = [...$prefix, $index, $field];
                    }
                    if (($command['type'] ?? null) === 'fail_workflow') {
                        $paths[] = [...$prefix, $index, 'exception', 'details'];
                    }
                }
            } elseif (preg_match('~\A/worker/activity-tasks/[^/]+/(complete|fail)\z~', $path, $match)) {
                $paths[] = $match[1] === 'complete' ? ['result'] : ['failure', 'details'];
            }
        } else {
            if (in_array($path, ['/workflows', '/activities'], true)
                || preg_match('~\A/workflows/[^/]+(?:/runs/[^/]+)?/signal/[^/]+\z~', $path)
                || preg_match('~\A/workflows/[^/]+/message-streams/[^/]+/messages\z~', $path)) {
                $paths[] = ['input'];
            } elseif ($protectPayloads && preg_match('~\A/workflows/[^/]+/signal-with-start/[^/]+\z~', $path)) {
                $paths = [['input'], ['signal_input']];
            } elseif (preg_match('~\A/schedules(?:/[^/]+)?\z~', $path)) {
                $paths[] = ['action', 'input'];
            } elseif (preg_match('~\A/service-endpoints/[^/]+/services/[^/]+/operations/[^/]+/execute\z~', $path)) {
                $paths[] = ['arguments'];
            }
        }

        return $paths;
    }

    /** @param array<string, mixed> $body
     * @param list<int|string> $slot
     */
    private function completionContext(array $body, string $path, array $slot, bool $scope): ?string
    {
        $path = explode('?', $path)[0];
        if ($scope && preg_match('~\A/worker/workflow-tasks/([^/]+)/cancellation-scopes/checkpoint\z~', $path, $match)) {
            $attempt = $body['workflow_task_attempt'] ?? null;
            $owner = $body['lease_owner'] ?? null;
            $task = rawurldecode($match[1]);
            $checkpoint = $body['checkpoint_id'] ?? null;
            if (!self::contextIdentifier($owner) || !self::contextIdentifier($task) || !self::contextIdentifier($checkpoint)
                || !is_int($attempt) || $attempt < 1) {
                return null;
            }
            $context = json_encode(['schema' => self::PREPARED_COMPLETION_SCHEMA, 'kind' => 'workflow',
                'task_id' => $task, 'attempt' => $attempt, 'lease_owner' => $owner,
                'operation' => 'cancellation_scope_checkpoint', 'slot' => $slot, 'checkpoint_id' => $checkpoint], JSON_THROW_ON_ERROR);

            return strlen($context) <= 4096 ? $context : null;
        }
        if (preg_match('~\A/worker/activity-tasks/([^/]+)/continuation/complete\z~', $path, $match)) {
            // V1 continuation uploads inherit only the activity result's lease.
            // Proposed workflow commands have no completion upload authority.
            if ($slot !== ['result']) {
                return null;
            }
            $path = '/worker/activity-tasks/'.$match[1].'/complete';
        }
        if (!preg_match('~\A/worker/(activity|workflow|query)-tasks/([^/]+)/(complete|fail)\z~', $path, $match)) {
            return null;
        }
        $kind = $match[1];
        $attempt = $body[$kind === 'activity' ? 'activity_attempt_id' : $kind.'_task_attempt'] ?? null;
        $owner = $body['lease_owner'] ?? null;
        if (!is_string($owner) || $owner === '' || ($kind === 'activity'
            ? !is_string($attempt) || $attempt === '' : !is_int($attempt) || $attempt < 1)) {
            return null;
        }
        $context = json_encode(['schema' => self::COMPLETION_SCHEMA, 'kind' => $kind,
            'task_id' => rawurldecode($match[2]), 'attempt' => $attempt, 'lease_owner' => $owner,
            'operation' => $match[3], 'slot' => $slot], JSON_THROW_ON_ERROR);

        return strlen($context) <= 4096 ? $context : null;
    }

    private static function contextIdentifier(mixed $value): bool
    {
        return is_string($value) && $value !== '' && strlen($value) <= 255
            && preg_match('/[\x00-\x1f\x7f]/', $value) === 0;
    }

    /** @param array<string, mixed> $body
     * @param array{path: list<int|string>, blob: string} $payload
     * @return array{schema: string, reference_id: string, codec: string, size_bytes: int, sha256: string}
     */
    private function placeholder(array &$body, array $payload): array
    {
        $reference = ['schema' => RuntimePayloads::SCHEMA, 'reference_id' => 'ep_00000000000000000000000000',
            'codec' => 'avro', 'size_bytes' => strlen($payload['blob']), 'sha256' => hash('sha256', $payload['blob'])];
        $this->replace($body, $payload['path'], $reference);

        return $reference;
    }

    /** @param array<string, mixed> $body
     * @param list<list<int|string>> $slots
     * @return list<array{path: list<int|string>, blob: string}>
     */
    private function payloads(array $body, array $slots): array
    {
        $payloads = [];
        foreach ($slots as $segments) {
            $value = $this->get($body, $segments);
            $blob = $this->payloadBlob($value);
            if (is_string($blob)) {
                $payloads[] = ['path' => $segments, 'blob' => $blob];
            }
        }
        return $payloads;
    }

    private function payloadBlob(mixed $value): ?string
    {
        if (is_array($value) && array_key_exists('external_payload', $value)) {
            if (count($value) !== 2 || ($value['codec'] ?? null) !== 'avro') {
                throw new ExternalPayloadException('Invalid runtime payload envelope.', 422, 'external_payload_unsupported');
            }
            RuntimePayloads::validateReference($value['external_payload']);
            return null;
        }
        if (is_string($value)) {
            return $value;
        }
        return is_array($value) && count($value) === 2 && ($value['codec'] ?? null) === 'avro'
            && is_string($value['blob'] ?? null) ? $value['blob'] : null;
    }

    /** Bound diagnostic text against complete metadata before planning ordinary uploads.
     * @param array<string, mixed> $body
     * @param list<array{path: list<int|string>, blob: string}> $payloads
     * @return array<string, mixed>
     */
    private function failureMetadata(array $body, array $payloads, string $path, FailureReportLimiter $reports): array
    {
        $metadata = $body;
        $large = [];
        foreach ($payloads as $payload) {
            if (strlen($payload['blob']) > 1024 && ($payload['path'][0] ?? null) !== 'failure') {
                $large[] = $payload['path'];
                $reference = ['schema' => RuntimePayloads::SCHEMA, 'reference_id' => 'ep_00000000000000000000000000',
                    'codec' => 'avro', 'size_bytes' => strlen($payload['blob']), 'sha256' => hash('sha256', $payload['blob'])];
                $this->put($metadata, $payload['path'], ['codec' => 'avro', 'external_payload' => $reference]);
            }
        }
        $metadata = $reports->request($path, $metadata);
        foreach ($large as $segments) {
            $value = $this->get($metadata, $segments);
            if (is_array($value) && isset($value['external_payload'])) {
                $this->put($metadata, $segments, $this->get($body, $segments));
            }
        }
        return $metadata;
    }

    /** @param array<string, mixed> $body
     * @param list<int|string> $segments
     */
    private function put(array &$body, array $segments, mixed $value): void
    {
        $target = &$body;
        $last = array_pop($segments);
        foreach ($segments as $key) {
            $target = &$target[$key];
        }
        $target[$last] = $value;
    }

    /** @param array<string, mixed> $body
     * @param list<int|string> $segments
     * @param array<string, mixed> $reference
     */
    private function replace(array &$body, array $segments, array $reference): void
    {
        $value = &$body;
        $last = array_pop($segments);
        foreach ($segments as $key) {
            $value = &$value[$key];
        }
        $value[$last] = ['codec' => 'avro', 'external_payload' => $reference];
    }

    /** @param list<int|string> $segments */
    private function get(mixed $value, array $segments): mixed
    {
        foreach ($segments as $key) {
            if (!is_array($value) || !array_key_exists($key, $value)) {
                return null;
            }
            $value = $value[$key];
        }

        return $value;
    }

    private function jsonSize(mixed $value): int
    {
        return JsonDocument::size($value);
    }
}
