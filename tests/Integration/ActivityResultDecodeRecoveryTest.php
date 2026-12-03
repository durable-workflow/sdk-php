<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;
use Throwable;

final class ActivityResultDecodeRecoveryTest extends TestCase
{
    private const GOLDEN_MAP = 'wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==';

    public function testIncompatibleWorkerFailsTheTaskAndAReplacementCompletesTheSameRun(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (getenv('DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION') !== '1'
            || !is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires installed Native activity failure qualification with pcntl and posix.');
        }

        $fixture = json_decode((string) file_get_contents(dirname(__DIR__).'/fixtures/activity-result-decode-recovery-v1.json'), true, flags: JSON_THROW_ON_ERROR);
        self::assertSame('map_keys_0_1', $fixture['input']['activity_result_golden_case']);
        self::assertSame('map_keys_0_1', $fixture['expected']['recovery']['result_golden_case']);
        $incompatible = ActivityResultKind::from($fixture['input']['incompatible_result_kind']);
        $compatible = ActivityResultKind::from($fixture['input']['compatible_result_kind']);
        $golden = ['codec' => 'avro', 'blob' => self::GOLDEN_MAP];
        $map = (new AvroPayloadCodec())->decodeEnvelope($golden);
        self::assertInstanceOf(AvroMapValue::class, $map);

        $id = 'activity-result-recovery-'.bin2hex(random_bytes(8));
        $state = sys_get_temp_dir().'/'.$id;
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        try {
            file_put_contents($state.'.bootstrap.php', <<<'PHP'
                <?php
                return new \DurableWorkflow\Client(
                    (string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'),
                    workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker',
                );
                PHP);
            $first = $this->startWorker($url, $id, $state, $map, $incompatible);
            try {
                $workflow = $client->startWorkflow('result-recovery.run', $id, $id);
                $runId = $workflow->selectedRunId;
                self::assertNotNull($runId);
                $trace = $this->waitForTaskFailure($state, $client, $id, $runId);
                $request = $trace['request'];
                $task = $trace['task'];
                self::assertNotEmpty($task['task_id'] ?? null);
                self::assertStringEndsWith('/worker/workflow-tasks/'.rawurlencode($task['task_id']).'/fail', $trace['uri']);
                self::assertSame($task['lease_owner'], $request['lease_owner']);
                self::assertSame($task['workflow_task_attempt'], $request['workflow_task_attempt']);
                self::assertSame($fixture['expected']['fault']['failure']['reason'], $request['failure']['reason']);
                self::assertSame($fixture['expected']['fault']['failure']['sequence'], $request['failure']['sequence']);
                self::assertSame(ActivityResultTypeMismatch::class, $request['failure']['type']);
                self::assertSame(ActivityResultTypeMismatch::REASON, $request['failure']['reason']);
                self::assertSame('value_kind_mismatch', $request['failure']['codec_error']);
                self::assertStringContainsString('ActivityCompleted result for result-recovery.echo expected long, received map.', $request['failure']['message']);
                self::assertSame($fixture['expected']['fault']['run_status'], $client->describeWorkflow($id, $runId)->status);
            } finally {
                self::stopWorker($first);
            }

            $replacement = $this->startWorker($url, $id, $state, $map, $compatible);
            try {
                $result = $workflow->result(20, 0.1);
                self::assertSame($golden, (new AvroPayloadCodec())->envelope($result));
                $completed = $client->describeWorkflow($id, $runId);
                self::assertSame($runId, $completed->runId);
                self::assertSame($fixture['expected']['recovery']['run_status'], $completed->status);
                $export = $client->exportWorkflowHistory($id, $runId);
                $history = $export['history_events'] ?? $export['events'];
                $types = self::eventTypes($history);
                self::assertSame($fixture['expected']['recovery']['history'], $types);
                self::assertSame($golden, $history[4]['payload']['result']);
                $terminal = $history[array_key_last($history)]['payload'];
                self::assertSame($golden, $terminal['result'] ?? $terminal['output']);
                $calls = file($state.'.callbacks', FILE_IGNORE_NEW_LINES);
                self::assertIsArray($calls);
                self::assertCount($fixture['expected']['recovery']['activity_invocations'], $calls);
                fwrite(STDOUT, json_encode([
                    'run_id' => $runId,
                    'task_fence' => array_intersect_key($task, array_flip(['task_id', 'lease_owner', 'workflow_task_attempt'])),
                    'failure' => array_intersect_key($request['failure'], array_flip(['type', 'reason', 'sequence', 'codec_error'])),
                    'waiting' => $fixture['expected']['fault']['run_status'],
                    'history' => $types,
                    'result_blob_sha256' => hash('sha256', $golden['blob']),
                ], JSON_THROW_ON_ERROR).PHP_EOL);
            } finally {
                self::stopWorker($replacement);
            }
        } finally {
            foreach ([$state.'.failure', $state.'.callbacks', $state.'.bootstrap.php', $state.'.diagnostics'] as $path) {
                if (is_file($path)) {
                    unlink($path);
                }
            }
        }
    }

    private function startWorker(string $url, string $id, string $state, AvroMapValue $map, ActivityResultKind $kind): int
    {
        $transport = new RecoveryFenceTransport($state.'.failure');
        $workerClient = (new Client(
            $url,
            workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker',
            transport: $transport,
        ))->withActivityLeaseBootstrap($state.'.bootstrap.php');
        $worker = new Worker(
            $workerClient,
            $id,
            workerId: $id.'-'.$kind->value,
            diagnosticListener: static function (string $event, array $context) use ($state): void {
                $fields = array_intersect_key($context, array_flip(['reason', 'status', 'task_kind', 'handler_kind', 'handler']));
                $exception = $context['exception'] ?? null;
                if ($exception instanceof Throwable) {
                    $fields['exception_type'] = $exception::class;
                }
                file_put_contents($state.'.diagnostics', json_encode([$event, $fields], JSON_THROW_ON_ERROR)."\n", FILE_APPEND | LOCK_EX);
            },
        );
        $transport->stopAfterFailure($worker);
        $worker->registerWorkflow('result-recovery.run', static function (WorkflowContext $context) use ($kind): mixed {
            try {
                $result = $context->activity('result-recovery.echo', resultKind: $kind);
            } catch (Throwable) {
                return 'callback caught conversion failure';
            }
            $context->sleep(1);

            return $result;
        });
        $worker->registerActivity('result-recovery.echo', static function (ActivityContext $context) use ($map, $state): AvroMapValue {
            file_put_contents($state.'.callbacks', "called\n", FILE_APPEND | LOCK_EX);

            return $map;
        });
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid, 'Unable to fork the Native qualification worker.');
        if ($pid === 0) {
            $worker->run(1);
            exit(0);
        }

        return $pid;
    }

    /** @return array<string, mixed> */
    private function waitForTaskFailure(string $state, Client $client, string $id, string $runId): array
    {
        $path = $state.'.failure';
        $deadline = hrtime(true) + 20_000_000_000;
        do {
            if (is_file($path)) {
                $trace = file($path, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES);
                if (is_array($trace) && $trace !== []) {
                    return json_decode($trace[0], true, flags: JSON_THROW_ON_ERROR);
                }
            }
            usleep(25_000);
        } while (hrtime(true) < $deadline);

        $export = $client->exportWorkflowHistory($id, $runId);
        $events = $export['history_events'] ?? $export['events'];
        $diagnostics = @file($state.'.diagnostics', FILE_IGNORE_NEW_LINES);
        self::fail('Native did not acknowledge the original fenced workflow task failure. History: '
            .implode(', ', self::eventTypes($events)).'. Diagnostics: '
            .implode(', ', array_slice($diagnostics ?: [], -8)));
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return list<string>
     */
    private static function eventTypes(array $events): array
    {
        return array_map(static fn (array $event): string => (string) ($event['event_type'] ?? $event['type'] ?? ''), $events);
    }

    private static function stopWorker(int $pid): void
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

final class RecoveryFenceTransport implements BoundedTransport
{
    private readonly Psr18Transport $native;
    private ?Worker $worker = null;
    /** @var array<string, array<string, mixed>> */
    private array $tasks = [];

    public function __construct(private readonly string $path)
    {
        $this->native = new Psr18Transport();
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        return $this->record($uri, $body, $this->native->send($method, $uri, $headers, $body));
    }

    public function supportsBoundedRequests(): bool
    {
        return $this->native->supportsBoundedRequests();
    }

    public function stopAfterFailure(Worker $worker): void
    {
        $this->worker = $worker;
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        return $this->record($uri, $body, $this->native->sendBounded($method, $uri, $headers, $body, $timeoutSeconds));
    }

    /**
     * @param array<string, mixed>|null $body
     * @param array<string, mixed>|list<mixed>|null $response
     * @return array<string, mixed>|list<mixed>|null
     */
    private function record(string $uri, ?array $body, ?array $response): ?array
    {
        $path = (string) parse_url($uri, PHP_URL_PATH);
        foreach ([$response['task'] ?? null, $response['workflow_poll']['answer']['task'] ?? null] as $task) {
            if (is_array($task) && is_string($task['task_id'] ?? null)
                && is_int($task['workflow_task_attempt'] ?? null) && is_string($task['lease_owner'] ?? null)) {
                $this->tasks[$task['task_id']] = array_intersect_key(
                    $task,
                    array_flip(['task_id', 'lease_owner', 'workflow_task_attempt']),
                );
            }
        }
        if (preg_match('~/worker/workflow-tasks/([^/]+)/fail$~D', $path, $match) === 1) {
            $fence = $this->tasks[rawurldecode($match[1])] ?? [];
            file_put_contents($this->path, json_encode([
                'uri' => $uri, 'task' => $fence, 'request' => $body,
            ], JSON_THROW_ON_ERROR)."\n", FILE_APPEND | LOCK_EX);
            $this->worker?->requestShutdown();
        }

        return $response;
    }
}
