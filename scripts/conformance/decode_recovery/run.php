<?php

/*
 * Runs one case of the shared payload decode-recovery corpus
 * (durable-workflow/.github conformance/payloads/payload-decode-recovery-v1.json)
 * against an installed PHP SDK and a Native Server, and prints a JSON report.
 *
 *   php run.php <consumer>/vendor/autoload.php <case>
 *
 * Each case drives an incompatible (or tampered) workflow task through two
 * recoverable faults, checks that the run stays open with its committed history
 * unchanged, that each fault is fenced (an obsolete failure report is refused)
 * and visible in Native's workflow_task_retry, then repairs the same run with a
 * compatible worker (or by restoring the external object) and checks that no
 * settled activity, child or update work repeats. The completed run's portable
 * export is replayed offline with the compatible workflow.
 */

declare(strict_types=1);

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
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
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;

if ($argc !== 3) {
    fwrite(STDERR, "usage: php run.php <vendor/autoload.php> <case>\n");
    exit(2);
}
require $argv[1];

/** map_keys_0_1 from the shared Avro golden vectors. */
const GOLDEN_MAP = 'wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==';

final class Harness
{
    public readonly string $endpoint;
    public readonly string $token;
    public readonly string $prefix;
    public readonly string $externalRoot;
    public readonly AvroPayloadCodec $codec;
    public readonly AvroMapValue $golden;
    /** @var array<string, mixed> */
    public array $report;

    public function __construct(public readonly string $case)
    {
        $this->endpoint = (string) getenv('DW_ENDPOINT');
        $this->token = (string) getenv('DW_AUTH_TOKEN');
        $this->prefix = (string) getenv('DR_PREFIX');
        $this->externalRoot = (string) getenv('DR_EXTERNAL_ROOT');
        $this->codec = new AvroPayloadCodec();
        $golden = $this->codec->decodeEnvelope(['codec' => 'avro', 'blob' => GOLDEN_MAP]);
        assert($golden instanceof AvroMapValue);
        $this->golden = $golden;
        $this->report = ['case' => $case, 'faults' => [], 'settled_work' => [], 'notes' => [], 'checks' => []];
    }

    public function client(string $namespace = 'default'): Client
    {
        return new Client($this->endpoint, namespace: $namespace, token: $this->token);
    }

    /** @return array{Worker, RecordingTransport} */
    public function worker(string $queue, string $workerId, string $namespace = 'default'): array
    {
        $transport = new RecordingTransport();
        // Activity lease maintenance runs separately and rebuilds a plain client from this file.
        $bootstrap = sys_get_temp_dir().'/dr-lease-'.md5($namespace).'.php';
        file_put_contents($bootstrap, sprintf("<?php\nreturn new \\DurableWorkflow\\Client(%s, namespace: %s, token: %s);\n",
            var_export($this->endpoint, true), var_export($namespace, true), var_export($this->token, true)));
        $client = (new Client($this->endpoint, namespace: $namespace, transport: $transport, token: $this->token))
            ->withActivityLeaseBootstrap($bootstrap);

        return [new Worker($client, $queue, workerId: $workerId), $transport];
    }

    /** @return array<string, mixed>|list<mixed> */
    public function api(string $method, string $path, string $namespace = 'default'): array
    {
        $raw = $this->raw($method, $path, $namespace);

        return json_decode($raw, true, flags: JSON_THROW_ON_ERROR);
    }

    public function raw(string $method, string $path, string $namespace = 'default'): string
    {
        $response = (new \GuzzleHttp\Client(['http_errors' => false, 'timeout' => 30]))->request($method, $this->endpoint.$path, [
            'headers' => ['Authorization' => 'Bearer '.$this->token, 'X-Namespace' => $namespace, 'Accept' => 'application/json',
                'X-Durable-Workflow-Control-Plane-Version' => '2'],
        ]);
        $body = (string) $response->getBody();
        if ($response->getStatusCode() >= 300) {
            throw new RuntimeException("{$method} {$path}: {$response->getStatusCode()} ".substr($body, 0, 400));
        }

        return $body;
    }

    public static function runPath(string $workflowId, string $runId): string
    {
        return '/api/workflows/'.rawurlencode($workflowId).'/runs/'.rawurlencode($runId);
    }

    /** @return array<string, mixed> */
    public function describe(string $workflowId, string $runId, string $namespace = 'default'): array
    {
        return $this->api('GET', self::runPath($workflowId, $runId), $namespace);
    }

    /** @return list<array{sequence: int, event_type: string, payload: mixed}> */
    public function history(string $workflowId, string $runId, string $namespace = 'default'): array
    {
        $events = $this->api('GET', self::runPath($workflowId, $runId).'/history', $namespace)['events'] ?? [];

        return array_map(static fn (array $event): array => [
            'sequence' => (int) $event['sequence'], 'event_type' => (string) $event['event_type'], 'payload' => $event['payload'] ?? null,
        ], $events);
    }

    public static function status(array $description): string
    {
        return (string) ($description['status'] ?? $description['run']['status'] ?? '');
    }

    public static function terminal(string $status): bool
    {
        return in_array($status, ['completed', 'failed', 'cancelled', 'terminated', 'timed_out'], true);
    }

    /** @param list<array<string, mixed>> $events */
    public static function sequenceOf(array $events, string $type, int $nth = 1): int
    {
        $seen = 0;
        foreach ($events as $event) {
            if ($event['event_type'] === $type && ++$seen === $nth) {
                return $event['sequence'];
            }
        }

        return 0;
    }

    /** @param list<array<string, mixed>> $events */
    public static function count(array $events, string $type): int
    {
        return count(array_filter($events, static fn (array $event): bool => $event['event_type'] === $type));
    }

    /** @param list<array<string, mixed>> $events */
    public static function prefix(array $events, int $through): array
    {
        return array_values(array_filter($events, static fn (array $event): bool => $event['sequence'] <= $through));
    }

    public function check(string $name, bool $ok, mixed $observed = null): void
    {
        $this->report['checks'][$name] = $ok;
        if (!$ok) {
            $this->report['notes'][] = "check failed: {$name}".($observed === null ? '' : ' observed '.json_encode($observed));
        }
    }

    /**
     * Register a fresh worker, run it until the condition holds or the deadline passes,
     * then shut it down. $onFail runs synchronously after each workflow-task failure
     * report, before the worker polls again.
     *
     * @param callable(Worker): void $register
     */
    public function phase(string $queue, string $workerId, callable $register, callable $done, float $seconds = 60.0,
        ?callable $onFail = null, string $namespace = 'default'): RecordingTransport
    {
        [$worker, $transport] = $this->worker($queue, $workerId, $namespace);
        $register($worker);
        $deadline = microtime(true) + $seconds;
        $error = null;
        $transport->afterResponse = static function (bool $failed) use ($worker, $transport, $done, $onFail, $deadline, &$error): void {
            if ($error !== null) {
                return;
            }
            try {
                if ($failed && $onFail !== null) {
                    $onFail($transport);
                }
                if (microtime(true) > $deadline || $done()) {
                    $worker->requestShutdown();
                }
            } catch (Throwable $exception) {
                $error = $exception;
                $worker->requestShutdown();
            }
        };
        $worker->run(1);
        $transport->afterResponse = null;
        if ($error !== null) {
            throw $error;
        }
        if (!$done()) {
            throw new RuntimeException("worker {$workerId} timed out");
        }

        return $transport;
    }

    /**
     * Run the incompatible worker until two workflow-task faults are recorded.
     * Each fault must be refused when reported again on its obsolete fence,
     * leave the run open and the committed history unchanged, and appear in
     * workflow_task_retry with fault count 1 then 2.
     *
     * @param callable(Worker): void $register
     * @param list<array<string, mixed>> $committed
     */
    public function faultTwice(string $queue, string $workerId, callable $register, string $workflowId, string $runId,
        array $committed, int $expectedSequence, string $namespace = 'default'): void
    {
        $fails = 0;
        $previousRetry = null;
        $firstStarted = null;
        $onFail = function (RecordingTransport $transport) use (&$fails, &$previousRetry, &$firstStarted, $workflowId, $runId, $committed,
            $expectedSequence, $namespace): void {
            $attempt = ++$fails;
            if ($attempt > 2) {
                return;
            }
            $trace = $transport->fails[$attempt - 1];
            $failure = $trace['request']['failure'] ?? [];
            $task = $trace['task'];
            $stale = $this->refuseObsolete($task, $failure, $runId, $namespace);
            $description = $this->describe($workflowId, $runId, $namespace);
            $retry = $description['workflow_task_retry'] ?? null;
            $events = $this->history($workflowId, $runId, $namespace);
            $fault = [
                'task_id' => $task['task_id'] ?? null,
                'workflow_task_attempt' => $trace['request']['workflow_task_attempt'] ?? null,
                'lease_owner_matches' => ($task['lease_owner'] ?? null) === ($trace['request']['lease_owner'] ?? false),
                'recorded' => $trace['response']['recorded'] ?? null,
                'next_task_id' => $trace['response']['next_task_id'] ?? null,
                'failure' => array_intersect_key($failure, array_flip(['type', 'reason', 'sequence', 'codec_error', 'message'])),
                'obsolete_report' => $stale,
                'run_status' => self::status($description),
                'workflow_task_retry' => $retry,
                'request_started_at' => self::iso($trace['started_at']),
                'claim_received_at' => isset($task['claimed_at']) ? self::iso($task['claimed_at']) : null,
            ];
            $available = null;
            if (is_array($retry) && is_string($retry['available_at'] ?? null)) {
                $available = (float) (new DateTimeImmutable($retry['available_at']))->format('U.u');
                $fault['available_after_request_start_ms'] = (int) floor(($available - $trace['started_at']) * 1000);
            }
            $this->check("fault{$attempt}.reason", ($failure['reason'] ?? null) === 'payload_type_mismatch', $failure['reason'] ?? null);
            $this->check("fault{$attempt}.sequence", ($failure['sequence'] ?? null) === $expectedSequence, $failure['sequence'] ?? null);
            $this->check("fault{$attempt}.codec_error", is_string($failure['codec_error'] ?? null) && $failure['codec_error'] !== '');
            $this->check("fault{$attempt}.recorded", $fault['recorded'] === true);
            $this->check("fault{$attempt}.fenced_lease", $fault['lease_owner_matches']);
            $this->check("fault{$attempt}.obsolete_report_refused", $stale['status'] === 409 && $stale['reason'] === 'task_not_leased'
                && $stale['recorded'] === false, $stale);
            $this->check("fault{$attempt}.run_open", !self::terminal($fault['run_status']), $fault['run_status']);
            $this->check("fault{$attempt}.history_unchanged", $events === $committed);
            $this->check("fault{$attempt}.retry_visible", is_array($retry) && ($retry['consecutive_fault_count'] ?? null) === $attempt
                && ($retry['task_id'] ?? null) === $fault['next_task_id'], $retry);
            if ($attempt === 1) {
                $firstStarted = $trace['started_at'];
                $this->check('fault1.backoff_at_least_1s', ($fault['available_after_request_start_ms'] ?? 0) >= 1000,
                    $fault['available_after_request_start_ms'] ?? null);
            } else {
                $first = $this->report['faults'][0];
                $this->check('fault2.distinct_task', $fault['task_id'] !== $first['task_id'] && $fault['task_id'] === $first['next_task_id']);
                $this->check('fault2.not_claimed_before_retry', $previousRetry !== null && isset($task['claimed_at'])
                    && $task['claimed_at'] >= $previousRetry, [$previousRetry, $task['claimed_at'] ?? null]);
                $fault['gap_after_first_fault_ms'] = (int) round(($trace['started_at'] - $firstStarted) * 1000);
            }
            $previousRetry = $available;
            $this->report['faults'][] = $fault;
        };
        $this->phase($queue, $workerId, $register, static function () use (&$fails): bool {
            return $fails >= 2;
        }, 60, $onFail, $namespace);
    }

    /**
     * Report the just-failed attempt again on its own fence. Native must refuse it
     * without recording anything.
     *
     * @param array<string, mixed> $task
     * @param array<string, mixed> $failure
     * @return array{status: int, reason: ?string, recorded: mixed}
     */
    private function refuseObsolete(array $task, array $failure, string $runId, string $namespace): array
    {
        try {
            $this->client($namespace)->failWorkflowTask((string) $task['task_id'], (string) $task['lease_owner'],
                (int) $task['workflow_task_attempt'], (string) ($failure['message'] ?? 'obsolete'), (string) ($failure['type'] ?? 'PhpWorkflowTaskFailure'),
                $failure['reason'] ?? null, $failure['sequence'] ?? null, codecError: $failure['codec_error'] ?? null);
        } catch (ServerException $exception) {
            return ['status' => $exception->status, 'reason' => $exception->reason,
                'recorded' => $exception->details['recorded'] ?? null,
                'same_run' => ($exception->details['run_id'] ?? null) === $runId];
        }

        return ['status' => 200, 'reason' => 'accepted', 'recorded' => true];
    }

    /** @param callable(Worker): void $register */
    public function complete(string $queue, string $workerId, callable $register, string $workflowId, string $runId,
        string $namespace = 'default'): string
    {
        $status = '';
        $this->phase($queue, $workerId, $register, function () use (&$status, $workflowId, $runId, $namespace): bool {
            $status = self::status($this->describe($workflowId, $runId, $namespace));

            return self::terminal($status);
        }, 60, namespace: $namespace);
        $this->report['final_status'] = $status;
        $this->check('repair.completed', $status === 'completed', $status);

        return $status;
    }

    public function replayOffline(callable $handler, string $workflowId, string $runId, string $queue, string $namespace = 'default'): void
    {
        try {
            // The SDK client resolves and verifies external payload references in the export.
            $export = $this->client($namespace)->exportWorkflowHistory($workflowId, $runId);
            $this->report['export_schema'] = ($export['schema'] ?? '?').'@'.($export['schema_version'] ?? '?');
            $result = (new Replayer($this->codec, namespace: $namespace))->replay($handler, $export['history_events'], [], $queue,
                ['workflow_type' => $export['workflow']['workflow_type'] ?? '', 'workflow_id' => $workflowId, 'run_id' => $runId]);
            $types = array_column($result->commands, 'type');
            $ok = $result->terminalFailure === null && in_array('complete_workflow', $types, true);
            $this->report['offline_replay'] = $ok ? 'pass' : 'unexpected commands '.json_encode($types);
        } catch (Throwable $exception) {
            $this->report['offline_replay'] = 'error: '.$exception::class.': '.substr($exception->getMessage(), 0, 300);
        }
    }

    public static function iso(float $time): string
    {
        return DateTimeImmutable::createFromFormat('U.u', sprintf('%.6F', $time))->format('Y-m-d\TH:i:s.u\Z');
    }

    public function sameGolden(mixed $value): bool
    {
        return $value instanceof AvroMapValue && $this->codec->envelope($value) === ['codec' => 'avro', 'blob' => GOLDEN_MAP];
    }

    /** @return array<string, mixed> */
    public function finish(string $event, int $sequence): array
    {
        $this->report['fault_event'] = $event;
        $this->report['fault_sequence'] = $sequence;
        $this->check('offline_replay', ($this->report['offline_replay'] ?? null) === 'pass', $this->report['offline_replay'] ?? null);
        $this->report['pass'] = count($this->report['checks']) > 0 && !in_array(false, $this->report['checks'], true);

        return $this->report;
    }
}

/** Records workflow-task claims and failure reports around the SDK's own HTTP transport. */
final class RecordingTransport implements BoundedPayloadTransport, BoundedPayloadUploadTransport, BoundedTransport,
    BoundedProgressPayloadTransport, ResponseStatusTransport
{
    /** @var list<array{task: array<string, mixed>, request: array<string, mixed>|null, response: mixed, started_at: float}> */
    public array $fails = [];
    /** @var (Closure(bool): void)|null */
    public ?Closure $afterResponse = null;
    /** @var array<string, array<string, mixed>> */
    private array $tasks = [];
    private readonly Psr18Transport $native;

    public function __construct()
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

    private function record(string $uri, ?array $body, ?array $response, float $startedAt): ?array
    {
        foreach ([$response['task'] ?? null, $response['workflow_poll']['answer']['task'] ?? null] as $task) {
            if (is_array($task) && is_string($task['task_id'] ?? null) && is_string($task['lease_owner'] ?? null)) {
                $this->tasks[$task['task_id']] = array_intersect_key($task, array_flip(['task_id', 'lease_owner', 'workflow_task_attempt']))
                    + ['claimed_at' => microtime(true)];
            }
        }
        $path = (string) parse_url($uri, PHP_URL_PATH);
        if (preg_match('~/worker/workflow-tasks/([^/]+)/fail$~D', $path, $match) === 1) {
            $this->fails[] = ['task' => $this->tasks[rawurldecode($match[1])] ?? ['task_id' => rawurldecode($match[1])],
                'request' => $body, 'response' => $response, 'started_at' => $startedAt];
            $failed = true;
        }
        if ($this->afterResponse !== null) {
            ($this->afterResponse)($failed ?? false);
        }

        return $response;
    }
}

function activityCase(Harness $h, bool $external): array
{
    $name = $external ? 'external_payload' : 'activity_result';
    $queue = $h->prefix.'-'.str_replace('_', '-', $name);
    $workflowId = $queue;
    $namespace = 'default';
    if ($external) {
        // A dedicated namespace keeps the small external threshold away from the other cases.
        $namespace = $queue;
        $h->client()->createNamespace($namespace);
        $h->client()->setNamespaceExternalStorage($namespace, 'local', thresholdBytes: 16, config: ['uri' => 'file:///external']);
    }
    $executions = 0;
    $activity = static function (ActivityContext $context) use (&$executions, $h): AvroMapValue {
        ++$executions;

        return $h->golden;
    };
    $workflow = static fn (ActivityResultKind $kind): Closure => static function (WorkflowContext $context) use ($kind): mixed {
        $result = $context->activity('dr.activity.produce', resultKind: $kind);
        $context->sleep(1);

        return $result;
    };
    $register = static fn (ActivityResultKind $kind): Closure => static function (Worker $worker) use ($workflow, $kind, $activity): void {
        $worker->registerWorkflow('dr.activity', $workflow($kind));
        $worker->registerActivity('dr.activity.produce', $activity);
    };
    // The external case keeps the compatible binding: only the stored object is wrong.
    $first = $external ? ActivityResultKind::Map : ActivityResultKind::Long;
    $client = $h->client($namespace);
    $handle = $client->startWorkflow('dr.activity', $workflowId, $queue);
    $runId = (string) $handle->selectedRunId;
    $h->report += ['workflow_id' => $workflowId, 'run_id' => $runId, 'namespace' => $namespace];
    // Schedule the activity, then run it on a worker without the workflow, so no
    // worker reads the recorded result before the fault phase (or the tamper).
    $h->phase($queue, $queue.'-a0', static function (Worker $worker) use ($workflow, $first): void {
        $worker->registerWorkflow('dr.activity', $workflow($first));
    }, static fn (): bool => Harness::count($h->history($workflowId, $runId, $namespace), 'ActivityScheduled') > 0, namespace: $namespace);
    $completed = 0;
    $h->phase($queue, $queue.'-a1', static function (Worker $worker) use ($activity): void {
        $worker->registerActivity('dr.activity.produce', $activity);
    }, static function () use ($h, $workflowId, $runId, $namespace, &$completed): bool {
        $completed = Harness::sequenceOf($h->history($workflowId, $runId, $namespace), 'ActivityCompleted');

        return $completed > 0;
    }, namespace: $namespace);
    $committed = $h->history($workflowId, $runId, $namespace);
    $object = null;
    $original = null;
    if ($external) {
        $event = array_values(array_filter($committed, static fn (array $e): bool => $e['sequence'] === $completed))[0];
        $reference = $event['payload']['result']['external_payload'] ?? null;
        is_array($reference) || throw new RuntimeException('activity result was not stored externally: '.json_encode($event['payload']));
        $object = findObject($h->externalRoot, (string) $reference['sha256']);
        $original = (string) file_get_contents($object);
        $tampered = $original;
        $middle = intdiv(strlen($tampered), 2);
        $tampered[$middle] = $tampered[$middle] === 'A' ? 'B' : 'A';
        file_put_contents($object, $tampered);
        $h->report['external_object'] = ['sha256' => $reference['sha256'], 'size_bytes' => strlen($original),
            'stored_sha256_matches_reference' => hash('sha256', $original) === $reference['sha256'],
            'tampered_sha256' => hash('sha256', $tampered), 'same_length' => strlen($tampered) === strlen($original)];
    }
    $h->faultTwice($queue, $queue.'-a2', $register($first), $workflowId, $runId, $committed, $completed, $namespace);
    if ($external) {
        file_put_contents($object, $original);
        $h->report['notes'][] = 'restored the original external object';
    }
    $h->complete($queue, $queue.'-b', $register(ActivityResultKind::Map), $workflowId, $runId, $namespace);
    $final = $h->history($workflowId, $runId, $namespace);
    $h->check('repair.prefix_preserved', Harness::prefix($final, $completed) === Harness::prefix($committed, $completed));
    $result = $handle->result(10, 0.1);
    $h->check('repair.result_is_golden_map', $h->sameGolden($result));
    $h->report['settled_work'] = ['activity_executions' => $executions, 'activity_scheduled_events' => Harness::count($final, 'ActivityScheduled')];
    $h->check('repair.activity_not_repeated', $executions === 1 && Harness::count($final, 'ActivityScheduled') === 1);
    $h->replayOffline($workflow(ActivityResultKind::Map), $workflowId, $runId, $queue, $namespace);

    return $h->finish('ActivityCompleted', $completed);
}

function findObject(string $root, string $sha256): string
{
    $iterator = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($root, FilesystemIterator::SKIP_DOTS));
    foreach ($iterator as $file) {
        if ($file->isFile() && $file->getFilename() === $sha256) {
            return $file->getPathname();
        }
    }
    throw new RuntimeException("external object {$sha256} is not under {$root}");
}

function signalCase(Harness $h): array
{
    $queue = $h->prefix.'-signal-input';
    $workflowId = $queue;
    $workflow = static fn (ActivityResultKind $kind): Closure => static function (WorkflowContext $context) use ($kind): mixed {
        $context->waitCondition(static fn (): bool => $context->signals('dr.signal.value', $kind) !== [], 'dr.signal.received');
        $context->sleep(1);

        return $context->signals('dr.signal.value', $kind)[0][0];
    };
    $register = static fn (ActivityResultKind $kind): Closure => static function (Worker $worker) use ($workflow, $kind): void {
        $worker->registerWorkflow('dr.signal', $workflow($kind));
        $worker->declareSignal('dr.signal', 'dr.signal.value');
    };
    $client = $h->client();
    $handle = $client->startWorkflow('dr.signal', $workflowId, $queue);
    $runId = (string) $handle->selectedRunId;
    $h->report += ['workflow_id' => $workflowId, 'run_id' => $runId];
    $h->phase($queue, $queue.'-a1', $register(ActivityResultKind::Long),
        static fn (): bool => Harness::count($h->history($workflowId, $runId), 'ConditionWaitOpened') > 0);
    $client->signalWorkflow($workflowId, 'dr.signal.value', [$h->golden], $runId);
    $committed = $h->history($workflowId, $runId);
    $received = Harness::sequenceOf($committed, 'SignalReceived');
    $received > 0 || throw new RuntimeException('the signal was not recorded');
    $h->faultTwice($queue, $queue.'-a2', $register(ActivityResultKind::Long), $workflowId, $runId, $committed, $received);
    $h->complete($queue, $queue.'-b', $register(ActivityResultKind::Map), $workflowId, $runId);
    $final = $h->history($workflowId, $runId);
    $h->check('repair.prefix_preserved', Harness::prefix($final, $received) === Harness::prefix($committed, $received));
    $h->check('repair.result_is_golden_map', $h->sameGolden($handle->result(10, 0.1)));
    $h->report['settled_work'] = ['signal_received_events' => Harness::count($final, 'SignalReceived')];
    $h->check('repair.signal_not_repeated', Harness::count($final, 'SignalReceived') === 1);
    $h->replayOffline($workflow(ActivityResultKind::Map), $workflowId, $runId, $queue);

    return $h->finish('SignalReceived', $received);
}

function updateCase(Harness $h): array
{
    $queue = $h->prefix.'-update-input';
    $workflowId = $queue;
    $applied = 0;
    $workflow = static fn (ActivityResultKind $kind): Closure => static function (WorkflowContext $context) use ($kind): mixed {
        $context->sleep(4);

        return $context->updates('dr.update.value', ['Value' => $kind])[0][0]['Value'];
    };
    $handler = static function (QueryContext $context, mixed $argument) use (&$applied): mixed {
        ++$applied;

        return is_array($argument) ? ($argument['Value'] ?? null) : null;
    };
    $register = static fn (ActivityResultKind $kind): Closure => static function (Worker $worker) use ($workflow, $kind, $handler): void {
        $worker->registerWorkflow('dr.update', $workflow($kind));
        $worker->registerUpdate('dr.update', 'dr.update.value', $handler);
    };
    $client = $h->client();
    $handle = $client->startWorkflow('dr.update', $workflowId, $queue);
    $runId = (string) $handle->selectedRunId;
    $h->report += ['workflow_id' => $workflowId, 'run_id' => $runId];
    $h->phase($queue, $queue.'-b1', $register(ActivityResultKind::Long),
        static fn (): bool => Harness::count($h->history($workflowId, $runId), 'TimerScheduled') > 0);
    // Submit without a running worker; the compatible worker accepts and completes it on its next task.
    try {
        $receipt = $client->updateWorkflowReceipt($workflowId, 'dr.update.value', [['Value' => PHP_INT_MAX]], 'accepted', 1, runId: $runId);
        $h->report['update_submit'] = array_intersect_key($receipt, array_flip(['update_id', 'update_status']));
    } catch (Throwable $exception) {
        $h->report['notes'][] = 'update submit: '.$exception::class.': '.substr($exception->getMessage(), 0, 200);
    }
    $h->phase($queue, $queue.'-b1b', $register(ActivityResultKind::Long),
        static fn (): bool => Harness::count($h->history($workflowId, $runId), 'UpdateCompleted') > 0);
    // Let the timer fire, so the next task is a cold replay on the incompatible worker.
    usleep(5_000_000);
    $committed = $h->history($workflowId, $runId);
    $accepted = Harness::sequenceOf($committed, 'UpdateAccepted');
    $last = end($committed)['sequence'];
    $h->report['notes'][] = "history committed through {$last} before the faults";
    $h->faultTwice($queue, $queue.'-a', $register(ActivityResultKind::Map), $workflowId, $runId, $committed, $accepted);
    $h->complete($queue, $queue.'-b2', $register(ActivityResultKind::Long), $workflowId, $runId);
    $final = $h->history($workflowId, $runId);
    $h->check('repair.prefix_preserved', Harness::prefix($final, $last) === $committed);
    $result = $handle->result(10, 0.1);
    $h->report['result'] = $result;
    $h->check('repair.result_is_update_value', $result === PHP_INT_MAX, $result);
    $h->report['settled_work'] = ['update_accepted_events' => Harness::count($final, 'UpdateAccepted'),
        'update_completed_events' => Harness::count($final, 'UpdateCompleted'), 'update_handler_calls' => $applied];
    $h->check('repair.update_not_repeated', Harness::count($final, 'UpdateAccepted') === 1 && Harness::count($final, 'UpdateCompleted') === 1
        && $applied === 1, $h->report['settled_work']);
    $h->replayOffline($workflow(ActivityResultKind::Long), $workflowId, $runId, $queue);

    return $h->finish('UpdateAccepted', $accepted);
}

function childCase(Harness $h): array
{
    $queue = $h->prefix.'-child-result';
    $workflowId = $queue;
    $leafRuns = 0;
    $leaf = static function (WorkflowContext $context) use (&$leafRuns, $h): AvroMapValue {
        ++$leafRuns;

        return $h->golden;
    };
    $parent = static fn (ActivityResultKind $kind): Closure => static function (WorkflowContext $context) use ($kind): mixed {
        $result = $context->childWorkflow('dr.child.leaf', [], ['queue' => $context->workflowId.'-leaf'], resultKind: $kind);
        $context->sleep(1);

        return $result;
    };
    $register = static fn (ActivityResultKind $kind): Closure => static function (Worker $worker) use ($parent, $kind): void {
        $worker->registerWorkflow('dr.child.parent', $parent($kind));
    };
    $client = $h->client();
    $handle = $client->startWorkflow('dr.child.parent', $workflowId, $queue);
    $runId = (string) $handle->selectedRunId;
    $h->report += ['workflow_id' => $workflowId, 'run_id' => $runId];
    // The leaf runs on its own queue, so no parent worker reads the child result before the fault phase.
    $h->phase($queue, $queue.'-a1', $register(ActivityResultKind::Long),
        static fn (): bool => Harness::count($h->history($workflowId, $runId), 'ChildWorkflowScheduled') > 0);
    $completed = 0;
    $h->phase($queue.'-leaf', $queue.'-leaf', static function (Worker $worker) use ($leaf): void {
        $worker->registerWorkflow('dr.child.leaf', $leaf);
    }, static function () use ($h, $workflowId, $runId, &$completed): bool {
        $completed = Harness::sequenceOf($h->history($workflowId, $runId), 'ChildRunCompleted');

        return $completed > 0;
    });
    $committed = $h->history($workflowId, $runId);
    $h->faultTwice($queue, $queue.'-a2', $register(ActivityResultKind::Long), $workflowId, $runId, $committed, $completed);
    $h->complete($queue, $queue.'-b', $register(ActivityResultKind::Map), $workflowId, $runId);
    $final = $h->history($workflowId, $runId);
    $h->check('repair.prefix_preserved', Harness::prefix($final, $completed) === Harness::prefix($committed, $completed));
    $h->check('repair.result_is_golden_map', $h->sameGolden($handle->result(10, 0.1)));
    $h->report['settled_work'] = ['child_scheduled_events' => Harness::count($final, 'ChildWorkflowScheduled'),
        'child_started_events' => Harness::count($final, 'ChildRunStarted'), 'leaf_executions' => $leafRuns];
    $h->check('repair.child_not_repeated', Harness::count($final, 'ChildWorkflowScheduled') === 1
        && Harness::count($final, 'ChildRunStarted') === 1 && $leafRuns === 1, $h->report['settled_work']);
    $h->replayOffline($parent(ActivityResultKind::Map), $workflowId, $runId, $queue);

    return $h->finish('ChildRunCompleted', $completed);
}

$harness = new Harness($argv[2]);
try {
    $report = match ($argv[2]) {
        'activity_result' => activityCase($harness, false),
        'external_payload' => activityCase($harness, true),
        'signal_input' => signalCase($harness),
        'update_input' => updateCase($harness),
        'child_result' => childCase($harness),
        default => throw new InvalidArgumentException('unknown case '.$argv[2]),
    };
} catch (Throwable $exception) {
    $harness->report['notes'][] = 'error: '.$exception::class.': '.substr($exception->getMessage(), 0, 600);
    $harness->report['pass'] = false;
    $report = $harness->report;
}
echo json_encode($report, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR), PHP_EOL;
exit(($report['pass'] ?? false) === true ? 0 : 1);
