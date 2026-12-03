<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\BoundedPayloadTransport;
use DurableWorkflow\Transport\BoundedPayloadUploadTransport;
use DurableWorkflow\Transport\BoundedProgressPayloadTransport;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Transport\ResponseStatusTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * The external_payload case of durable-workflow.payload-decode-recovery/v1 on an installed Native Server:
 * the stored object behind a committed activity result is replaced by same-size bytes, the claimed
 * workflow task faults at ActivityCompleted with external_payload_sha256_mismatch, and restoring the
 * original object completes the same run without running the activity again.
 *
 * Requires a disposable Server whose namespace local external storage root is also mounted here at
 * DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT. The repeated-fault backoff fields need Native 3.35.1.
 */
final class ExternalPayloadDecodeRecoveryTest extends TestCase
{
    public function testTamperedExternalResultFaultsAndTheRestoredObjectCompletesTheSameRun(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        $root = getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT');
        if (getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_QUALIFICATION') !== '1' || !is_string($url) || !is_string($root)
            || !is_dir($root) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires an installed Native Server with a shared local external payload root, pcntl and posix.');
        }
        $corpus = json_decode((string) file_get_contents(dirname(__DIR__).'/fixtures/payload-decode-recovery/payload-decode-recovery-v1.json'),
            true, flags: JSON_THROW_ON_ERROR);
        $case = array_values(array_filter($corpus['cases'], static fn (array $case): bool => $case['id'] === 'external_payload'))[0];
        $qualifyBackoff = getenv('DURABLE_WORKFLOW_NATIVE_RETRY_QUALIFICATION') === '1';
        $token = getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client';
        $namespace = 'payload-recovery-'.bin2hex(random_bytes(4));
        $admin = new Client($url, token: $token);
        $admin->createNamespace($namespace);
        $admin->setNamespaceExternalStorage($namespace, 'local', thresholdBytes: 64, config: ['uri' => 'file://'.$root]);
        $client = new Client($url, controlToken: $token, namespace: $namespace);
        $value = ['invoice' => str_repeat('external-result-', 16)];
        $id = 'external-recovery-'.bin2hex(random_bytes(6));
        $state = sys_get_temp_dir().'/'.$id;
        file_put_contents($state.'.bootstrap.php', sprintf(<<<'PHP'
            <?php
            return new \DurableWorkflow\Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'),
                workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker', namespace: %s);
            PHP, var_export($namespace, true)));
        $evidence = ['namespace_external_storage' => 'local', 'faults' => []];
        try {
            $workflow = $client->startWorkflow('external-recovery.run', $id, $id.'-workflows');
            $runId = $workflow->selectedRunId;
            self::assertNotNull($runId);
            $this->runUntil($this->worker($url, $namespace, $id, $state, 'schedule', $value), $state, 'complete', 1);
            $this->runUntil($this->worker($url, $namespace, $id, $state, 'activity', $value), $state, 'activity', 1);

            $raw = static fn (): array => self::rawHistory($url, $token, $namespace, $id, $runId);
            $history = $raw();
            $completed = array_values(array_filter($history, static fn (array $event): bool => $event['event_type'] === 'ActivityCompleted'))[0];
            $reference = $completed['payload']['result']['external_payload'] ?? null;
            self::assertIsArray($reference, 'The activity result must be stored as an external payload.');
            $object = self::object($root, $reference['sha256']);
            $original = (string) file_get_contents($object);
            self::assertSame($reference['sha256'], hash('sha256', $original));
            self::assertSame($reference['size_bytes'], strlen($original));
            $tampered = $original;
            $tampered[intdiv(strlen($tampered), 2)] = $tampered[intdiv(strlen($tampered), 2)] === 'A' ? 'B' : 'A';
            self::assertSame(strlen($original), strlen($tampered));
            file_put_contents($object, $tampered);

            $expected = $case['expected_fault'];
            $backoff = $corpus['repeated_faults']['native_backoff'];
            $retryTaskId = null;
            $retryAvailableAt = null;
            for ($attempt = 1; $attempt <= $corpus['repeated_faults']['minimum_fenced_attempts']; ++$attempt) {
                $trace = $this->runUntil($this->worker($url, $namespace, $id, $state, 'workflow', $value), $state, 'fail', $attempt);
                $failure = $trace['request']['failure'];
                if ($retryTaskId !== null) {
                    self::assertSame($retryTaskId, $trace['task']['task_id']);
                }
                if ($retryAvailableAt !== null) {
                    self::assertGreaterThanOrEqual($retryAvailableAt, $trace['task']['claim_received_at']);
                }
                self::assertTrue($trace['response']['recorded']);
                $retryTaskId = $trace['response']['next_task_id'];
                self::assertIsString($retryTaskId);
                self::assertNotSame($trace['task']['task_id'], $retryTaskId);
                self::assertSame($trace['task']['lease_owner'], $trace['request']['lease_owner']);
                self::assertSame($trace['task']['workflow_task_attempt'], $trace['request']['workflow_task_attempt']);
                self::assertSame(HistoryPayloadTypeMismatch::class, $failure['type']);
                self::assertSame($expected['failure']['reason'], $failure['reason']);
                self::assertSame($completed['sequence'], $failure['sequence']);
                self::assertSame($expected['failure']['codec_error'], $failure['codec_error']);
                self::assertSame('PHP workflow task execution failed: ActivityCompleted payload at history sequence '
                    .$completed['sequence'].' could not be decoded by this worker.', $failure['message']);
                $stale = self::refuseObsoleteFailure($url, $namespace, $runId, $trace['task'], $failure);
                $description = $client->describeWorkflow($id, $runId);
                self::assertSame('waiting', $description->status);
                self::assertSame($history, $raw());
                $faultEvidence = ['workflow_task_attempt' => $trace['request']['workflow_task_attempt'],
                    'stale_failure_refusal' => $stale,
                    'failure' => array_intersect_key($failure, array_flip(['type', 'reason', 'sequence', 'codec_error']))];
                if ($qualifyBackoff) {
                    $retry = $description->raw['workflow_task_retry'] ?? null;
                    self::assertIsArray($retry, 'Native did not report workflow_task_retry.');
                    self::assertSame($retryTaskId, $retry['task_id']);
                    self::assertSame($backoff['expected_fault_counts'][$attempt - 1], $retry['consecutive_fault_count']);
                    self::assertIsString($retry['available_at']);
                    $retryAvailableAt = (float) (new \DateTimeImmutable($retry['available_at']))->format('U.u');
                    $delayMs = (int) floor(($retryAvailableAt - $trace['request_started_at']) * 1000);
                    if ($attempt === 1) {
                        self::assertGreaterThanOrEqual($backoff['minimum_second_attempt_delay_ms'], $delayMs);
                    }
                    $faultEvidence['workflow_task_retry'] = $retry + ['available_after_request_start_ms' => $delayMs];
                }
                $evidence['faults'][] = $faultEvidence;
            }

            file_put_contents($object, $original);
            $this->runUntil($this->worker($url, $namespace, $id, $state, 'workflow', $value), $state, 'completed', 1, $workflow);
            $result = $workflow->result(20, 0.1);
            self::assertSame($value, $result);
            $done = $client->describeWorkflow($id, $runId);
            self::assertSame($runId, $done->runId);
            self::assertSame('completed', $done->status);
            $final = $raw();
            self::assertSame($history, array_slice($final, 0, count($history)));
            $types = array_column($final, 'event_type');
            self::assertSame(['ActivityCompleted', 'TimerScheduled', 'TimerFired', 'WorkflowCompleted'], array_slice($types, -4));
            self::assertCount(1, file($state.'.callbacks', FILE_IGNORE_NEW_LINES) ?: []);
            fwrite(STDOUT, json_encode($evidence + [
                'run_id_unchanged' => true, 'history' => $types,
                'result_sha256' => hash('sha256', (new AvroPayloadCodec())->envelope($result)['blob']),
                'activity_invocations' => 1,
            ], JSON_THROW_ON_ERROR).PHP_EOL);
        } finally {
            foreach (glob($state.'.*') ?: [] as $path) {
                unlink($path);
            }
        }
    }

    /**
     * @param array{task_id: string, lease_owner: string, workflow_task_attempt: int} $task
     * @param array{message: string, type: string, reason: string, sequence: int, codec_error: string} $failure
     * @return array{status: int, reason: string, recorded: false}
     */
    private static function refuseObsoleteFailure(string $url, string $namespace, string $runId, array $task, array $failure): array
    {
        $worker = new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker', namespace: $namespace);
        try {
            $worker->failWorkflowTask($task['task_id'], $task['lease_owner'], $task['workflow_task_attempt'],
                $failure['message'], $failure['type'], $failure['reason'], $failure['sequence'], codecError: $failure['codec_error']);
        } catch (ServerException $exception) {
            self::assertSame(409, $exception->status);
            self::assertSame('task_not_leased', $exception->reason);
            self::assertSame(false, $exception->details['recorded'] ?? null);
            self::assertSame($task['task_id'], $exception->details['task_id'] ?? null);
            self::assertSame($task['workflow_task_attempt'], $exception->details['workflow_task_attempt'] ?? null);
            self::assertSame($runId, $exception->details['run_id'] ?? null);

            return ['status' => $exception->status, 'reason' => $exception->reason, 'recorded' => false];
        }
        self::fail('Native accepted a failure from an obsolete workflow task attempt.');
    }

    /**
     * Run one worker process until the traced request appears $count times, then stop it.
     *
     * @return array<string, mixed>
     */
    private function runUntil(int $pid, string $state, string $kind, int $count, ?object $workflow = null): array
    {
        $deadline = hrtime(true) + 30_000_000_000;
        try {
            do {
                if ($kind === 'completed' && $workflow !== null) {
                    try {
                        $workflow->result(1, 0.1);

                        return [];
                    } catch (\Throwable) {
                    }
                }
                $rows = is_file($state.'.'.$kind) ? file($state.'.'.$kind, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) : [];
                if (is_array($rows) && count($rows) >= $count) {
                    return json_decode($rows[$count - 1], true, flags: JSON_THROW_ON_ERROR);
                }
                usleep(25_000);
            } while (hrtime(true) < $deadline);
        } finally {
            self::stop($pid);
        }
        self::fail("Timed out waiting for {$kind} #{$count}.");
    }

    /** @param array<string, string> $value */
    private function worker(string $url, string $namespace, string $id, string $state, string $role, array $value): int
    {
        $transport = new ExternalRecoveryTransport($state);
        $client = (new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker',
            namespace: $namespace, transport: $transport))->withActivityLeaseBootstrap($state.'.bootstrap.php');
        $worker = new Worker($client, $role === 'activity' ? $id.'-activities' : $id.'-workflows', workerId: $id.'-'.$role.'-'.bin2hex(random_bytes(3)));
        $transport->worker = $worker;
        $transport->role = $role;
        if ($role === 'activity') {
            $worker->registerActivity('external-recovery.echo', static function (ActivityContext $context) use ($value, $state): array {
                file_put_contents($state.'.callbacks', "called\n", FILE_APPEND | LOCK_EX);

                return $value;
            });
        } else {
            $worker->registerWorkflow('external-recovery.run', static function (WorkflowContext $context) use ($id): mixed {
                try {
                    $result = $context->activity('external-recovery.echo', options: ['queue' => $id.'-activities'],
                        resultKind: ActivityResultKind::Map);
                } catch (\Throwable) {
                    return 'workflow code caught the fault';
                }
                $context->sleep(1);

                return $result;
            });
        }
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            $worker->run(1);
            exit(0);
        }

        return $pid;
    }

    private static function object(string $root, string $sha256): string
    {
        $iterator = new \RecursiveIteratorIterator(new \RecursiveDirectoryIterator($root, \FilesystemIterator::SKIP_DOTS));
        foreach ($iterator as $file) {
            if ($file->isFile() && $file->getFilename() === $sha256) {
                return $file->getPathname();
            }
        }
        self::fail('The external result object is not in the shared root.');
    }

    /**
     * The committed history as stored, with external references left unresolved.
     *
     * @return list<array<string, mixed>>
     */
    private static function rawHistory(string $url, string $token, string $namespace, string $id, string $runId): array
    {
        $export = (new Psr18Transport())->send('GET', $url.'/api/workflows/'.rawurlencode($id).'/runs/'.rawurlencode($runId).'/history/export', [
            'Accept' => 'application/json', 'Authorization' => 'Bearer '.$token, 'X-Namespace' => $namespace,
            'X-Durable-Workflow-Control-Plane-Version' => '2',
        ]);
        self::assertIsArray($export);

        return array_map(static fn (array $event): array => [
            'sequence' => $event['sequence'], 'event_type' => $event['event_type'] ?? $event['type'],
            'payload' => $event['payload'] ?? [],
        ], $export['history_events'] ?? $export['events']);
    }

    private static function stop(int $pid): void
    {
        posix_kill($pid, SIGTERM);
        $deadline = hrtime(true) + 5_000_000_000;
        do {
            if (pcntl_waitpid($pid, $status, WNOHANG) !== 0) {
                return;
            }
            usleep(20_000);
        } while (hrtime(true) < $deadline);
        posix_kill($pid, SIGKILL);
        pcntl_waitpid($pid, $status);
    }
}

/** Records fenced task requests and stops the worker after the request its phase waits for. */
final class ExternalRecoveryTransport implements BoundedPayloadTransport, BoundedPayloadUploadTransport, BoundedTransport,
    BoundedProgressPayloadTransport, ResponseStatusTransport
{
    public ?Worker $worker = null;
    public string $role = '';
    private readonly Psr18Transport $native;
    /** @var array<string, array<string, mixed>> */
    private array $tasks = [];

    public function __construct(private readonly string $state)
    {
        $this->native = new Psr18Transport();
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        $startedAt = microtime(true);

        return $this->record($uri, $body, $this->native->send($method, $uri, $headers, $body), $startedAt);
    }

    public function supportsBoundedRequests(): bool
    {
        return $this->native->supportsBoundedRequests();
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        $startedAt = microtime(true);

        return $this->record($uri, $body, $this->native->sendBounded($method, $uri, $headers, $body, $timeoutSeconds), $startedAt);
    }

    public function fetchPayload(string $uri, array $headers, int $maxBytes): string
    {
        return $this->native->fetchPayload($uri, $headers, $maxBytes);
    }

    public function fetchPayloadBounded(string $uri, array $headers, int $maxBytes, int $timeoutSeconds): string
    {
        return $this->native->fetchPayloadBounded($uri, $headers, $maxBytes, $timeoutSeconds);
    }

    public function fetchPayloadWithProgress(string $uri, array $headers, int $maxBytes, \Closure $progress): string
    {
        return $this->native->fetchPayloadWithProgress($uri, $headers, $maxBytes, $progress);
    }

    public function fetchPayloadWithBoundedProgress(string $uri, array $headers, int $maxBytes, \Closure $progress, ?int $timeoutSeconds = null): string
    {
        return $this->native->fetchPayloadWithBoundedProgress($uri, $headers, $maxBytes, $progress, $timeoutSeconds);
    }

    public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->native->uploadPayload($uri, $headers, $blob, $timeoutSeconds);
    }

    public function uploadPayloadBounded(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->native->uploadPayloadBounded($uri, $headers, $blob, $timeoutSeconds);
    }

    public function lastResponseStatus(): ?int
    {
        return $this->native->lastResponseStatus();
    }

    /**
     * @param array<string, mixed>|null $body
     * @param array<string, mixed>|list<mixed>|null $response
     * @return array<string, mixed>|list<mixed>|null
     */
    private function record(string $uri, ?array $body, ?array $response, float $startedAt): ?array
    {
        $path = (string) parse_url($uri, PHP_URL_PATH);
        foreach ([$response['task'] ?? null, $response['workflow_poll']['answer']['task'] ?? null] as $task) {
            if (is_array($task) && is_string($task['task_id'] ?? null) && is_string($task['lease_owner'] ?? null)) {
                $this->tasks[$task['task_id']] = array_intersect_key($task, array_flip(['task_id', 'lease_owner', 'workflow_task_attempt']))
                    + ['claim_received_at' => microtime(true)];
            }
        }
        $kind = match (true) {
            preg_match('~/worker/workflow-tasks/([^/]+)/fail$~D', $path, $match) === 1 => 'fail',
            $this->role === 'schedule' && preg_match('~/worker/workflow-tasks/([^/]+)/complete$~D', $path, $match) === 1 => 'complete',
            $this->role === 'activity' && preg_match('~/worker/activity-tasks/([^/]+)/complete$~D', $path, $match) === 1 => 'activity',
            default => null,
        };
        if ($kind !== null) {
            file_put_contents($this->state.'.'.$kind, json_encode([
                'task' => $this->tasks[rawurldecode($match[1])] ?? [], 'request' => $body,
                'response' => $response, 'request_started_at' => $startedAt,
            ], JSON_THROW_ON_ERROR)."\n", FILE_APPEND | LOCK_EX);
            $this->worker?->requestShutdown();
        }

        return $response;
    }
}
