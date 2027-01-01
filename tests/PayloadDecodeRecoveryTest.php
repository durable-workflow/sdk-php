<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\WorkflowContext;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;

/**
 * Consumes durable-workflow.payload-decode-recovery/v1 (.github#534): a committed activity result,
 * signal input, update input, child-workflow result or external payload this worker cannot read
 * faults the workflow task at that event's history sequence. The run stays open, workflow code
 * cannot catch the fault, and a compatible worker or the restored object completes the same run.
 *
 * PHP authors no signal waits, so the adapter replays the signal case's SignalWaitOpened and
 * SignalApplied as the condition wait PHP records for the same code (ConditionWaitOpened and
 * ConditionWaitSatisfied) at the same history sequences. A PHP update handler never runs during
 * replay, so the committed update is bound where workflow code reads it, through updates(). The
 * update case faults on the timer resume after its checkpoint, as in the source fixture.
 */
final class PayloadDecodeRecoveryTest extends TestCase
{
    private const FIXTURE = __DIR__.'/fixtures/payload-decode-recovery/payload-decode-recovery-v1.json';
    private const WORKFLOW = 'decode.recovery';
    private const ACTIVITY = 'decode.echo';
    private const CHILD = 'decode.child';
    private const SIGNAL = 'approve';
    private const UPDATE = 'record';
    private const REFERENCE_ID = 'ep_01ARZ3NDEKTSV4RRFFQ69G5FAV';

    /** @var array<string, mixed> */
    private static array $fixture;

    public static function setUpBeforeClass(): void
    {
        self::$fixture = json_decode((string) file_get_contents(self::FIXTURE), true, flags: JSON_THROW_ON_ERROR);
    }

    public function testPinnedCorpusIdentity(): void
    {
        self::assertSame(10188, filesize(self::FIXTURE));
        self::assertSame('14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852', hash_file('sha256', self::FIXTURE));
        self::assertSame('durable-workflow.payload-decode-recovery/v1', self::$fixture['fixture_schema']);
        self::assertSame(
            ['activity_result', 'signal_input', 'update_input', 'child_result', 'external_payload'],
            array_column(self::$fixture['cases'], 'id'),
        );
        self::assertSame(2, self::$fixture['repeated_faults']['minimum_fenced_attempts']);
        self::assertTrue(self::$fixture['repeated_faults']['reject_stale_attempt']);
        self::assertTrue(self::$fixture['repeated_faults']['preserve_history']);
        foreach (self::$fixture['cases'] as $case) {
            self::assertSame('workflow_task', $case['expected_fault']['scope']);
            self::assertSame(HistoryPayloadTypeMismatch::REASON, $case['expected_fault']['failure']['reason']);
            self::assertTrue($case['expected_fault']['run_open']);
            self::assertTrue($case['repair']['same_run']);
            self::assertSame('completed', $case['repair']['run_status']);
            $event = self::event($case, $case['expected_fault']['failure']['sequence']);
            self::assertSame($case['expected_fault']['event_type'], $event['type']);
            self::assertArrayHasKey('payload', $event);
            $codec = $case['expected_fault']['failure']['codec_error'];
            self::assertContains($codec, [HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH, HistoryPayloadTypeMismatch::EXTERNAL_PAYLOAD_SHA256_MISMATCH]);
        }
        $external = self::caseById('external_payload');
        $reference = self::event($external, 5)['payload']['external_storage'];
        self::assertSame($reference['sha256'], hash('sha256', $external['external_object']['after_repair']));
        self::assertSame($reference['size_bytes'], strlen($external['external_object']['after_repair']));
        self::assertNotSame($reference['sha256'], hash('sha256', $external['external_object']['before_repair']));
        self::assertSame($reference['size_bytes'], strlen($external['external_object']['before_repair']));
    }

    /** @return iterable<string, array{string}> */
    public static function cases(): iterable
    {
        foreach (['activity_result', 'signal_input', 'update_input', 'child_result', 'external_payload'] as $id) {
            yield $id => [$id];
        }
    }

    #[DataProvider('cases')]
    public function testIncompatibleWorkerFaultsTheTaskAtTheRecordedEvent(string $id): void
    {
        $case = self::caseById($id);
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: false);

        $this->assertFencedFault($case, $requests, 'owner-incompatible', 2);
        self::assertSame(
            sprintf('PHP workflow task execution failed: %s.', $id === 'activity_result'
                ? 'ActivityCompleted result for '.self::ACTIVITY.' expected long, received map'
                : sprintf('%s payload at history sequence %d could not be decoded by this worker',
                    $case['expected_fault']['event_type'], $case['expected_fault']['failure']['sequence'])),
            self::faults($requests)[0]['body']['failure']['message'],
        );
    }

    #[DataProvider('cases')]
    public function testWorkflowCodeCannotCatchTheFault(string $id): void
    {
        $case = self::caseById($id);
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: false, catching: true);

        $this->assertFencedFault($case, $requests, 'owner-incompatible', 2);
    }

    #[DataProvider('cases')]
    public function testRepeatedAttemptsStayFencedAndLeaveTheRunOpen(string $id): void
    {
        $case = self::caseById($id);
        $through = self::faultTaskThrough($case);
        $minimum = self::$fixture['repeated_faults']['minimum_fenced_attempts'];
        for ($attempt = 2; $attempt < 2 + $minimum; ++$attempt) {
            $requests = $this->runTask($case, $through, compatible: false, attempt: $attempt, owner: 'owner-'.$attempt);
            $this->assertFencedFault($case, $requests, 'owner-'.$attempt, $attempt);
        }
    }

    #[DataProvider('cases')]
    public function testCompatibleRepairCompletesTheSameRun(string $id): void
    {
        $case = self::caseById($id);
        $through = self::faultTaskThrough($case);
        self::assertGreaterThanOrEqual($case['repair']['preserve_history_through'], $through);
        $completedAt = $case['history'][array_key_last($case['history'])];
        self::assertSame('WorkflowCompleted', $completedAt['type']);

        $codec = new AvroPayloadCodec();
        $resumed = $this->runTask($case, $through, compatible: true);
        self::assertSame([], self::faults($resumed));
        $commands = self::onlyCompletion($resumed, 'owner-compatible')['commands'];
        if ($through === $completedAt['sequence'] - 1) {
            $finished = $commands;
        } else {
            self::assertSame('start_timer', $commands[array_key_last($commands)]['type'], 'The repaired task continues from the recorded event.');
            $final = $this->runTask($case, $completedAt['sequence'] - 1, compatible: true);
            self::assertSame([], self::faults($final));
            $finished = self::onlyCompletion($final, 'owner-compatible')['commands'];
        }

        self::assertSame(['complete_workflow'], array_column($finished, 'type'));
        $recovered = $case['repair']['recovered_payload'];
        self::assertSame(['codec' => 'avro', 'blob' => $recovered['blob']], $codec->envelope($codec->decodeEnvelope($finished[0]['result'])));
        self::assertSame($recovered['blob'], $finished[0]['result']['blob']);
    }

    #[DataProvider('cases')]
    public function testAProtectedFaultNamesTheEventAndNoValue(string $id): void
    {
        $case = self::caseById($id);
        $protection = new PayloadProtection(['unit' => str_repeat('k', 32)], 'unit');
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: false, protection: $protection);

        $this->assertFencedFault($case, $requests, 'owner-incompatible', 2);
        $message = self::faults($requests)[0]['body']['failure']['message'];
        $id === 'activity_result' ? self::assertSame('Protected activity result could not be bound to declared kind long.', $message)
            : self::assertMatchesRegularExpression('/^PHP workflow task execution failed: \w+ payload at history sequence \d+ could not be decoded by this worker\.$/', $message);
    }

    public function testUnreadableResultBytesFaultTheTaskInsteadOfFailingTheWorkflow(): void
    {
        foreach (['activity_result' => 'ActivityCompleted', 'child_result' => 'ChildRunCompleted'] as $id => $event) {
            $case = self::caseById($id);
            $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: true,
                replace: ['codec' => 'avro', 'blob' => base64_encode('not an avro single-object frame')]);

            self::assertSame([], self::completions($requests), $id.' must not fail or complete the workflow.');
            $failure = self::faults($requests)[0]['body']['failure'];
            self::assertSame(HistoryPayloadTypeMismatch::class, $failure['type']);
            self::assertSame(HistoryPayloadTypeMismatch::REASON, $failure['reason']);
            self::assertSame($case['expected_fault']['failure']['sequence'], $failure['sequence']);
            self::assertSame(HistoryPayloadTypeMismatch::PAYLOAD_DECODE_FAILED, $failure['codec_error']);
            self::assertSame("PHP workflow task execution failed: {$event} payload at history sequence 5 could not be decoded by this worker.",
                $failure['message']);
        }
    }

    public function testServerRefusedExternalBytesFaultTheTaskAtTheRecordedEvent(): void
    {
        $case = self::caseById('external_payload');
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: true, refuseExternal: true);

        $this->assertFencedFault($case, $requests, 'owner-compatible', 2);
    }

    /** The control: a record binding the update's field is satisfied by the compatible record. */
    public function testRecordBindingsRequireEachNamedField(): void
    {
        $case = self::caseById('update_input');
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: true,
            replace: (new AvroPayloadCodec())->envelope([['Other' => PHP_INT_MAX]]));

        $this->assertFencedFault($case, $requests, 'owner-compatible', 2);
    }

    /** @return iterable<string, array{array<string, mixed>|AvroMapValue, bool}> */
    public static function nullableRecordArguments(): iterable
    {
        yield 'ordinary map with null' => [['Value' => null], true];
        yield 'ordinary map with field missing' => [['Other' => null], false];
        yield 'preserved map with null' => [AvroMapValue::fromPairs([['0', true], ['Value', null]]), true];
        yield 'preserved map with field missing' => [AvroMapValue::fromPairs([['0', true]]), false];
    }

    /** @param array<string, mixed>|AvroMapValue $record */
    #[DataProvider('nullableRecordArguments')]
    public function testRecordBindingDistinguishesNullFromMissingField(array|AvroMapValue $record, bool $present): void
    {
        $case = self::caseById('update_input');
        $codec = new AvroPayloadCodec();
        $requests = $this->runTask($case, self::faultTaskThrough($case), compatible: true,
            replace: $codec->envelope([$record]),
            workflow: static function (WorkflowContext $context): mixed {
                $context->sleep(1);

                return $context->updates(self::UPDATE, ['Value' => ActivityResultKind::NullValue])[0][0]['Value'];
            });

        if (!$present) {
            $this->assertFencedFault($case, $requests, 'owner-compatible', 2);

            return;
        }

        self::assertSame([], self::faults($requests));
        $commands = self::onlyCompletion($requests, 'owner-compatible')['commands'];
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame($codec->envelope(null), $commands[0]['result']);
    }

    /**
     * @param array<string, mixed> $case
     * @param list<array{uri: string, body: array<string, mixed>|null}> $requests
     */
    private function assertFencedFault(array $case, array $requests, string $owner, int $attempt): void
    {
        $expected = $case['expected_fault'];
        self::assertSame([], self::completions($requests), 'A faulted task sends no command, so the run stays open.');
        $faults = self::faults($requests);
        self::assertCount(1, $faults);
        self::assertStringEndsWith('/worker/workflow-tasks/task-'.$case['id'].'/fail', $faults[0]['uri']);
        $body = $faults[0]['body'];
        self::assertSame($owner, $body['lease_owner']);
        self::assertSame($attempt, $body['workflow_task_attempt']);
        $failure = $body['failure'];
        self::assertSame(
            $case['id'] === 'activity_result' ? ActivityResultTypeMismatch::class : HistoryPayloadTypeMismatch::class,
            $failure['type'],
        );
        self::assertSame($expected['failure']['reason'], $failure['reason']);
        self::assertIsInt($failure['sequence']);
        self::assertSame($expected['failure']['sequence'], $failure['sequence']);
        self::assertSame($expected['failure']['codec_error'], $failure['codec_error']);
        self::assertSame($expected['event_type'], self::event($case, $failure['sequence'])['type']);
        self::assertSame(['message', 'type', 'reason', 'sequence', 'codec_error'], array_values(array_diff(array_keys($failure), ['stack_trace'])));
        if ($case['id'] !== 'activity_result') {
            self::assertArrayNotHasKey('stack_trace', $failure);
        }
        $text = json_encode($failure, JSON_THROW_ON_ERROR);
        foreach (['zero', 'one', 'wwHioz3', self::REFERENCE_ID, 'fixture://', '9223372036854775807', self::SIGNAL.'"', self::UPDATE.'"'] as $forbidden) {
            self::assertStringNotContainsString($forbidden, $text);
        }
    }

    /**
     * The worker task that observes the case's payload: the checkpoint itself, or for the committed
     * update the timer resume that first reads it (the source fixture's incompatible replacement).
     *
     * @param array<string, mixed> $case
     */
    private static function faultTaskThrough(array $case): int
    {
        return $case['id'] === 'update_input'
            ? self::sequenceOf($case, 'TimerFired')
            : $case['fault_checkpoint_sequence'];
    }

    /**
     * @param array<string, mixed> $case
     * @param array<string, mixed>|null $replace a different envelope for the faulting event
     * @return list<array{uri: string, body: array<string, mixed>|null}>
     */
    private function runTask(
        array $case,
        int $through,
        bool $compatible,
        bool $catching = false,
        int $attempt = 2,
        ?string $owner = null,
        ?PayloadProtection $protection = null,
        ?array $replace = null,
        bool $refuseExternal = false,
        ?\Closure $workflow = null,
    ): array {
        $owner ??= $compatible ? 'owner-compatible' : 'owner-incompatible';
        $codec = new AvroPayloadCodec();
        $taskId = 'task-'.$case['id'];
        $task = [
            'task_id' => $taskId, 'workflow_task_attempt' => $attempt, 'lease_owner' => $owner,
            'workflow_id' => 'workflow-'.$case['id'], 'run_id' => 'run-'.$case['id'], 'workflow_type' => self::WORKFLOW,
            'payload_codec' => 'avro',
            'arguments' => $protection === null ? $codec->envelope([])
                : ['codec' => 'avro', 'blob' => $protection->protect([], new PayloadProtectionContext('default', 'workflow_input'))],
            'history_events' => $this->history($case, $through, $protection, $replace),
        ];
        $object = $case['external_object'] ?? null;
        $served = $object === null ? null : ($compatible ? $object['after_repair'] : $object['before_repair']);
        $requests = [];
        $polled = false;
        $http = new GuzzleClient(['handler' => static function (RequestInterface $request) use (&$requests, &$polled, $task, $served, $refuseExternal) {
            $path = $request->getUri()->getPath();
            $body = (string) $request->getBody();
            $requests[] = ['uri' => (string) $request->getUri(), 'body' => $body === '' ? null : json_decode($body, true, flags: JSON_THROW_ON_ERROR)];
            $json = static fn (array $payload, int $status = 200) => Create::promiseFor(
                new Response($status, ['Content-Type' => 'application/json'], json_encode($payload, JSON_THROW_ON_ERROR)));
            if (str_contains($path, '/external-payloads/v1/')) {
                self::assertNotNull($served);
                if ($refuseExternal) {
                    return $json(['reason' => 'external_payload_integrity_mismatch',
                        'message' => 'Fetched external payload bytes failed runtime integrity verification.'], 422);
                }

                return Create::promiseFor(new Response(200, [
                    'Content-Type' => 'application/octet-stream',
                    'X-Durable-Workflow-Payload-Codec' => $request->getHeaderLine('X-Durable-Workflow-Payload-Codec'),
                    'X-Durable-Workflow-Payload-Size' => $request->getHeaderLine('X-Durable-Workflow-Payload-Size'),
                    'X-Durable-Workflow-Payload-SHA256' => $request->getHeaderLine('X-Durable-Workflow-Payload-SHA256'),
                ], $served));
            }

            return match (true) {
                str_ends_with($path, '/workflow-tasks/poll') => $json($polled
                    ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : (($polled = true) ? ['poll_status' => 'leased', 'task' => $task] : [])),
                str_ends_with($path, '/activity-tasks/poll') => $json(['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']),
                str_ends_with($path, '/heartbeat') => $json(['task_id' => $task['task_id'], 'renewed' => true,
                    'workflow_task_attempt' => $task['workflow_task_attempt'], 'lease_owner' => $task['lease_owner']]),
                str_ends_with($path, '/complete') => $json(['completed' => true]),
                str_ends_with($path, '/fail') => $json(['failed' => true, 'recorded' => true]),
                str_ends_with($path, '/cluster/info') => $json([]),
                default => throw new \LogicException('Unexpected worker request '.$path),
            };
        }]);
        $worker = new Worker(
            new Client('https://server.example', transport: new Psr18Transport($http), payloadProtection: $protection),
            'decode-recovery',
            workerId: $owner,
        );
        $worker->registerWorkflow(self::WORKFLOW, $workflow ?? self::workflow($case, $compatible, $catching));
        self::assertTrue($worker->tick(0));

        return array_values(array_filter($requests, static fn (array $row): bool => !str_contains($row['uri'], '/external-payloads/')));
    }

    /**
     * The workflow each case's history records, with the case's compatible or incompatible binding.
     *
     * @param array<string, mixed> $case
     */
    private static function workflow(array $case, bool $compatible, bool $catching): \Closure
    {
        // The external case keeps one binding: only the stored object changes.
        $binding = $case['binding'] ?? ['compatible_kind' => 'map', 'incompatible_kind' => 'map'];
        $kind = ActivityResultKind::from($compatible ? $binding['compatible_kind'] : $binding['incompatible_kind']);
        $read = match ($case['id']) {
            'activity_result', 'external_payload' => static fn (WorkflowContext $context): mixed
                => $context->activity(self::ACTIVITY, resultKind: $kind),
            'child_result' => static fn (WorkflowContext $context): mixed
                => $context->childWorkflow(self::CHILD, resultKind: $kind),
            'signal_input' => static function (WorkflowContext $context) use ($kind): mixed {
                $context->waitCondition(static fn (): bool => $context->signals(self::SIGNAL, $kind) !== [], self::SIGNAL);

                return $context->signals(self::SIGNAL, $kind)[0][0];
            },
            'update_input' => static function (WorkflowContext $context) use ($kind): mixed {
                $context->sleep(1);

                return $context->updates(self::UPDATE, ['Value' => $kind])[0][0]['Value'];
            },
        };

        return static function (WorkflowContext $context) use ($case, $read, $catching): mixed {
            try {
                $value = $read($context);
            } catch (\Throwable $exception) {
                if (!$catching) {
                    throw $exception;
                }

                return 'workflow code caught the fault';
            }
            if ($case['id'] !== 'update_input') {
                $context->sleep(1);
            }

            return $value;
        };
    }

    /**
     * The case's history through $through, projected to the payloads a PHP worker reads.
     *
     * @param array<string, mixed> $case
     * @param array<string, mixed>|null $replace
     * @return list<array<string, mixed>>
     */
    private function history(array $case, int $through, ?PayloadProtection $protection = null, ?array $replace = null): array
    {
        $codec = new AvroPayloadCodec();
        $seal = static function (mixed $value, string $boundary) use ($codec, $protection): array {
            return $protection === null ? $codec->envelope($value)
                : ['codec' => 'avro', 'blob' => $protection->protect($value, new PayloadProtectionContext('default', $boundary))];
        };
        $events = [];
        $timerSequence = $case['id'] === 'update_input' ? 1 : 2;
        $openUpdate = null;
        foreach ($case['history'] as $event) {
            if ($event['sequence'] > $through) {
                break;
            }
            $recorded = $event['payload'] ?? null;
            $value = null;
            if (isset($recorded['blob'])) {
                $value = $codec->decodeEnvelope(['codec' => 'avro', 'blob' => $recorded['blob']]);
                $value = match ($recorded['value_pointer'] ?? null) {
                    '/arguments/0' => [$value],
                    '/arguments/0/Value' => [['Value' => $value]],
                    default => $value,
                };
            }
            $boundary = match ($event['type']) {
                'SignalReceived' => 'signal_input', 'UpdateAccepted' => 'update_input',
                'ChildRunCompleted' => 'workflow_result', default => 'activity_result',
            };
            $envelope = match (true) {
                $recorded === null => null,
                $replace !== null => $replace,
                isset($recorded['external_storage']) => ['codec' => 'avro', 'external_payload' => [
                    'schema' => 'durable-workflow.v2.runtime-external-payload-reference.v1',
                    'reference_id' => self::REFERENCE_ID, 'codec' => 'avro',
                    'size_bytes' => $recorded['external_storage']['size_bytes'],
                    'sha256' => $recorded['external_storage']['sha256'],
                ]],
                $protection !== null => $seal($value, $boundary),
                $value === null => null,
                default => isset($recorded['value_pointer']) ? $codec->envelope($value) : ['codec' => 'avro', 'blob' => $recorded['blob']],
            };
            $activity = ['sequence' => 1, 'activity_type' => self::ACTIVITY];
            $child = ['sequence' => 1, 'child_call_id' => 'child-call-1', 'workflow_link_id' => 'child-call-1',
                'child_workflow_instance_id' => 'child-instance-1', 'child_workflow_run_id' => 'child-run-1',
                'child_workflow_type' => self::CHILD];
            $condition = ['sequence' => 1, 'condition_wait_id' => 'condition-wait-1', 'condition_key' => self::SIGNAL];
            $update = static fn (string $id, string $name): array => ['update_id' => $id, 'update_name' => $name,
                'workflow_run_id' => 'run-'.$case['id'], 'workflow_command_id' => 'command-'.$id];
            [$type, $payload] = match ($event['type']) {
                'StartAccepted', 'MessageCursorAdvanced' => [$event['type'], []],
                'WorkflowStarted' => [$event['type'], ['workflow_type' => self::WORKFLOW]],
                'ActivityScheduled', 'ActivityStarted' => [$event['type'], $activity],
                'ActivityCompleted' => [$event['type'], $activity + ['result' => $envelope]],
                'ChildWorkflowScheduled', 'ChildRunStarted' => [$event['type'], $child],
                'ChildRunCompleted' => [$event['type'], $child + ['result' => $envelope]],
                'TimerScheduled', 'TimerFired' => [$event['type'], ['sequence' => $timerSequence, 'delay_seconds' => 1]],
                'SignalWaitOpened' => ['ConditionWaitOpened', $condition],
                'SignalReceived' => [$event['type'], ['signal_name' => self::SIGNAL, 'arguments' => $envelope]],
                'SignalApplied' => ['ConditionWaitSatisfied', $condition],
                // The first update is the source fixture's refused input; the second is the committed record.
                'UpdateAccepted' => ($openUpdate = $recorded === null ? 'reject' : 'record') === 'reject'
                    ? [$event['type'], $update('reject-1', 'reject-input') + ['arguments' => $seal([], 'update_input')]]
                    : [$event['type'], $update('record-1', self::UPDATE) + ['arguments' => $envelope]],
                'UpdateApplied' => [$event['type'], $update('record-1', self::UPDATE)],
                'UpdateCompleted' => $openUpdate === 'record'
                    ? [$event['type'], $update('record-1', self::UPDATE) + ['result' => $seal(null, 'update_result')]]
                    : [$event['type'], $update('reject-1', 'reject-input') + ['failure_id' => 'failure-reject-1',
                        'exception_type' => 'update_argument_decode_failed',
                        'message' => 'PHP update arguments could not be decoded for the registered handler.']],
                default => throw new \LogicException('No PHP projection for '.$event['type']),
            };
            $events[] = ['sequence' => $event['sequence'], 'event_type' => $type, 'payload' => $payload];
        }

        return $events;
    }

    /** @return array<string, mixed> */
    private static function caseById(string $id): array
    {
        foreach (self::$fixture['cases'] as $case) {
            if ($case['id'] === $id) {
                return $case;
            }
        }
        self::fail('Missing fixture case '.$id);
    }

    /**
     * @param array<string, mixed> $case
     * @return array<string, mixed>
     */
    private static function event(array $case, int $sequence): array
    {
        foreach ($case['history'] as $event) {
            if ($event['sequence'] === $sequence) {
                return $event;
            }
        }
        self::fail("Missing event {$sequence} in {$case['id']}");
    }

    /** @param array<string, mixed> $case */
    private static function sequenceOf(array $case, string $type): int
    {
        foreach ($case['history'] as $event) {
            if ($event['type'] === $type) {
                return $event['sequence'];
            }
        }
        self::fail("Missing {$type} in {$case['id']}");
    }

    /**
     * @param list<array{uri: string, body: array<string, mixed>|null}> $requests
     * @return list<array{uri: string, body: array<string, mixed>|null}>
     */
    private static function faults(array $requests): array
    {
        return array_values(array_filter($requests, static fn (array $row): bool => str_ends_with($row['uri'], '/fail')));
    }

    /**
     * @param list<array{uri: string, body: array<string, mixed>|null}> $requests
     * @return list<array{uri: string, body: array<string, mixed>|null}>
     */
    private static function completions(array $requests): array
    {
        return array_values(array_filter($requests, static fn (array $row): bool => str_ends_with($row['uri'], '/complete')));
    }

    /**
     * @param list<array{uri: string, body: array<string, mixed>|null}> $requests
     * @return array<string, mixed>
     */
    private static function onlyCompletion(array $requests, string $owner): array
    {
        $completions = self::completions($requests);
        self::assertCount(1, $completions);
        self::assertSame($owner, $completions[0]['body']['lease_owner']);

        return $completions[0]['body'];
    }
}
