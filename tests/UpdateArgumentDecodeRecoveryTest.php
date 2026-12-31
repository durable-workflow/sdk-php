<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\UpdateArgumentDecodeFailed;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Consumes durable-workflow.update-argument-decode-recovery/v1: caller input that cannot bind fails the
 * claimed update, while committed signal or update payloads this worker cannot decode fault the workflow task.
 * PHP update handlers are stateless, so workflow replay never runs them and later handler deploys do not
 * affect committed history; the fixture's missing_handler branch therefore has no PHP fault.
 */
final class UpdateArgumentDecodeRecoveryTest extends TestCase
{
    private const SECRET = 'private-update-value';

    /** @var array<string, mixed> */
    private static array $fixture;

    public static function setUpBeforeClass(): void
    {
        self::$fixture = json_decode(
            (string) file_get_contents(__DIR__.'/fixtures/update-argument-decode-recovery-v1.json'),
            true,
            flags: JSON_THROW_ON_ERROR,
        );
        self::assertSame('durable-workflow.update-argument-decode-recovery/v1', self::$fixture['fixture_schema']);
        self::assertSame('long_max', self::$fixture['input']['argument_golden_case']);
        self::assertSame('long_max', self::$fixture['expected']['recovery']['result_field_golden_case']);
        self::assertSame('map', self::$fixture['input']['incompatible_field_kind']);
        self::assertSame('long', self::$fixture['input']['compatible_field_kind']);
    }

    public function testClaimedUpdateWhoseArgumentsDoNotBindFailsTheUpdateNotTheTask(): void
    {
        $expected = self::$fixture['expected']['claimed_input'];
        $codec = new AvroPayloadCodec();
        $calls = 0;
        $requests = $this->runClaimedUpdate(
            $codec->envelope([PHP_INT_MAX]),
            static function (QueryContext $context, array $value) use (&$calls): array {
                ++$calls;

                return $value;
            },
        );

        self::assertSame(0, $calls, 'The handler must not run with input it cannot bind.');
        $command = $this->onlyCompletionCommand($requests);
        self::assertSame($expected['command'], $command['type']);
        self::assertSame($expected['exception_type'], $command['exception_type']);
        self::assertSame(UpdateArgumentDecodeFailed::MESSAGE, $command['message']);
        self::assertTrue($command['non_retryable']);
        self::assertCount($expected['workflow_task_faults'], self::faults($requests));
    }

    /** @return iterable<string, array{mixed}> */
    public static function undecodableEnvelopes(): iterable
    {
        yield 'raw JSON document' => [['codec' => 'avro', 'blob' => base64_encode('{"secret":"'.self::SECRET.'"}')]];
        yield 'wrong framing' => [['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)]];
        yield 'missing blob' => [['codec' => 'avro']];
        yield 'unsupported codec' => [['codec' => 'json', 'blob' => base64_encode(self::SECRET)]];
    }

    #[DataProvider('undecodableEnvelopes')]
    public function testClaimedUpdateWhoseEnvelopeDoesNotDecodeFailsTheUpdateWithFixedText(mixed $envelope): void
    {
        $calls = 0;
        $requests = $this->runClaimedUpdate($envelope, static function (QueryContext $context, int $value) use (&$calls): int {
            ++$calls;

            return $value;
        });

        self::assertSame(0, $calls);
        $command = $this->onlyCompletionCommand($requests);
        self::assertSame('fail_update', $command['type']);
        self::assertSame(UpdateArgumentDecodeFailed::REASON, $command['exception_type']);
        self::assertSame(UpdateArgumentDecodeFailed::MESSAGE, $command['message']);
        self::assertStringNotContainsString(self::SECRET, json_encode($requests, JSON_THROW_ON_ERROR));
        self::assertSame([], self::faults($requests));
    }

    public function testProtectedClaimedUpdateThatCannotOpenFailsTheUpdateWithFixedText(): void
    {
        $protection = self::protection();
        $blob = $protection->protect([self::SECRET], new PayloadProtectionContext('default', 'workflow_input'));
        $requests = $this->runClaimedUpdate(
            ['codec' => 'avro', 'blob' => $blob],
            static fn (QueryContext $context, string $value): string => $value,
            $protection,
        );

        $command = $this->onlyCompletionCommand($requests);
        self::assertSame('fail_update', $command['type']);
        self::assertSame(UpdateArgumentDecodeFailed::REASON, $command['exception_type']);
        self::assertSame(UpdateArgumentDecodeFailed::MESSAGE, $command['message']);
        self::assertStringNotContainsString(self::SECRET, json_encode($requests, JSON_THROW_ON_ERROR));
        self::assertSame([], self::faults($requests));
    }

    public function testProtectedClaimedUpdateWithTheWrongTypeFailsTheUpdateWithFixedText(): void
    {
        $protection = self::protection();
        $blob = $protection->protect([self::SECRET], new PayloadProtectionContext('default', 'update_input'));
        $requests = $this->runClaimedUpdate(
            ['codec' => 'avro', 'blob' => $blob],
            static fn (QueryContext $context, int $value): int => $value,
            $protection,
        );

        $command = $this->onlyCompletionCommand($requests);
        self::assertSame(UpdateArgumentDecodeFailed::REASON, $command['exception_type']);
        self::assertSame(UpdateArgumentDecodeFailed::MESSAGE, $command['message']);
        self::assertStringNotContainsString(self::SECRET, json_encode($requests, JSON_THROW_ON_ERROR));
    }

    public function testMissingProtectionKeyIsAWorkerFaultNotACallerRefusal(): void
    {
        $blob = self::protection()->protect([7], new PayloadProtectionContext('default', 'update_input'));
        $requests = $this->runClaimedUpdate(
            ['codec' => 'avro', 'blob' => $blob],
            static fn (QueryContext $context, int $value): int => $value,
            new PayloadProtection($keys = ['other' => str_repeat('o', 32)], null),
            new PayloadProtection($keys, 'other'),
        );

        self::assertSame([], self::completions($requests));
        self::assertCount(1, self::faults($requests));
    }

    public function testHandlerFailureAfterBindingKeepsItsApplicationFailure(): void
    {
        $codec = new AvroPayloadCodec();
        $requests = $this->runClaimedUpdate($codec->envelope([7]), static function (QueryContext $context, int $value): never {
            throw new \TypeError('application-body-failure');
        });

        $command = $this->onlyCompletionCommand($requests);
        self::assertSame('fail_update', $command['type']);
        self::assertSame(\TypeError::class, $command['exception_type']);
        self::assertSame('application-body-failure', $command['message']);
    }

    public function testClaimedUpdateWithCompatibleArgumentsCompletes(): void
    {
        $codec = new AvroPayloadCodec();
        $requests = $this->runClaimedUpdate($codec->envelope([PHP_INT_MAX]), static fn (QueryContext $context, int $value): int => $value);

        $command = $this->onlyCompletionCommand($requests);
        self::assertSame('complete_update', $command['type']);
        self::assertSame(PHP_INT_MAX, $codec->decodeEnvelope($command['result']));
    }

    /**
     * The committed update's arguments, as written by a worker this one cannot read.
     *
     * @return iterable<string, array{\Closure(): array{list<array<string, mixed>>, ?PayloadProtection}}>
     */
    public static function unreadableCommittedArguments(): iterable
    {
        yield 'raw JSON document' => [static fn (self $test): array => [
            $test->historyWithRecordArguments(['codec' => 'avro', 'blob' => base64_encode('{"secret":"'.self::SECRET.'"}')]),
            null,
        ]];
        yield 'malformed Avro framing' => [static fn (self $test): array => [
            $test->historyWithRecordArguments(['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)]),
            null,
        ]];
        yield 'protected history on an unprotected worker' => [static fn (self $test): array => [
            $test->history(self::protection()),
            null,
        ]];
        yield 'protected history under a key this worker lacks' => [static fn (self $test): array => [
            $test->history(self::protection()),
            new PayloadProtection(['other' => str_repeat('o', 32)], 'other'),
        ]];
    }

    /** @param \Closure(self): array{list<array<string, mixed>>, ?PayloadProtection} $case */
    #[DataProvider('unreadableCommittedArguments')]
    public function testUndecodableCommittedUpdateFaultsTheTaskAtItsAcceptance(\Closure $case): void
    {
        [$history, $protection] = $case($this);
        $requests = $this->runResumedTask($this->compatibleHandlers(), $protection, $history);

        $this->assertFencedFault($requests, self::$fixture['expected']['committed_history']);
        $failure = self::faults($requests)[0]['body']['failure'];
        if ($protection === null) {
            self::assertSame(
                'PHP workflow task execution failed: UpdateAccepted payload at history sequence 7 could not be decoded by this worker.',
                $failure['message'],
            );
        } else {
            self::assertSame('Protected PHP workflow task execution failed.', $failure['message']);
        }
        self::assertFixedFaultText($requests);
    }

    /** @return iterable<string, array{bool}> */
    public static function catchingWorkflows(): iterable
    {
        yield 'caught' => [false];
        yield 'replaced by another exception' => [true];
    }

    #[DataProvider('catchingWorkflows')]
    public function testWorkflowCodeCannotCatchTheCommittedDecodeFault(bool $rethrow): void
    {
        $record = self::$fixture['input']['committed_update'];
        $requests = $this->runResumedTask(
            $this->compatibleHandlers(),
            history: $this->historyWithRecordArguments(['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)]),
            workflow: static function (WorkflowContext $context) use ($record, $rethrow): array {
                $context->sleep(10);
                try {
                    $value = $context->updates($record)[0][0] ?? null;
                } catch (\Throwable) {
                    if ($rethrow) {
                        throw new \RuntimeException('workflow replaced the fault');
                    }
                    $value = 'caught in workflow';
                }

                return ['Value' => $value];
            },
        );

        $this->assertFencedFault($requests, self::$fixture['expected']['committed_history']);
        self::assertFixedFaultText($requests);
    }

    /**
     * Workflow code that catches the fault and then diverges from history.
     *
     * @return iterable<string, array{\Closure(WorkflowContext): mixed}>
     */
    public static function divergingAfterCatch(): iterable
    {
        yield 'a different timer' => [static fn (WorkflowContext $context): mixed => $context->sleep(99)];
        yield 'an activity where history has a timer' => [static fn (WorkflowContext $context): mixed => $context->activity('fallback')];
        yield 'returning before the recorded timer' => [static fn (WorkflowContext $context): mixed => null];
    }

    /** @param \Closure(WorkflowContext): mixed $diverge */
    #[DataProvider('divergingAfterCatch')]
    public function testDivergingAfterCatchingTheFaultStillReportsTheDecodeFault(\Closure $diverge): void
    {
        $record = self::$fixture['input']['committed_update'];
        $requests = $this->runResumedTask(
            $this->compatibleHandlers(),
            history: [...$this->historyWithRecordArguments(['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)]),
                ['sequence' => 12, 'event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 2, 'activity_type' => 'recorded']],
                ['sequence' => 13, 'event_type' => 'ActivityCompleted', 'payload' => ['sequence' => 2, 'activity_type' => 'recorded',
                    'result' => (new AvroPayloadCodec())->envelope(null)]],
                ['sequence' => 14, 'event_type' => 'TimerScheduled', 'payload' => ['sequence' => 3, 'delay_seconds' => 5]]],
            workflow: static function (WorkflowContext $context) use ($record, $diverge): array {
                $context->sleep(10);
                $context->activity('recorded');
                try {
                    return ['Value' => $context->updates($record)[0][0] ?? null];
                } catch (\Throwable) {
                    $diverge($context);

                    return ['Value' => 'diverged'];
                }
            },
        );

        $this->assertFencedFault($requests, self::$fixture['expected']['committed_history']);
        self::assertFixedFaultText($requests);
    }

    public function testANewSignalThatCannotBeDecodedIsReportedAtItsReceipt(): void
    {
        $history = $this->history();
        array_splice($history, 10, 0, [[
            'sequence' => 0, 'event_type' => 'SignalReceived',
            'payload' => ['signal_name' => 'approve', 'value' => ['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)]],
        ]]);
        foreach ($history as $index => $event) {
            $history[$index]['sequence'] = $index + 1;
        }
        $requests = $this->runResumedTask($this->compatibleHandlers(), history: $history, workflow: static function (WorkflowContext $context): array {
            $context->sleep(10);

            return ['Value' => $context->signals('approve')[0][0] ?? null];
        });

        self::assertSame([], self::completions($requests));
        $failure = self::faults($requests)[0]['body']['failure'];
        self::assertSame(['invalid_signal_arguments', 11], [$failure['reason'], $failure['sequence']]);
        self::assertSame('PHP workflow task execution failed: The signal "approve" doesn\'t fit the workflow: payload_decode_failed.', $failure['message']);
        self::assertStringNotContainsString(self::SECRET, json_encode($failure, JSON_THROW_ON_ERROR));
    }

    public function testCompatibleReplacementCompletesTheSameRunWithoutRunningHandlers(): void
    {
        $expected = self::$fixture['expected']['recovery'];
        $codec = new AvroPayloadCodec();
        $calls = 0;
        $count = static function (QueryContext $context, mixed $value) use (&$calls): mixed {
            ++$calls;

            return $value;
        };
        $requests = $this->runResumedTask(['reject-input' => $count, 'record' => $count]);

        self::assertSame([], self::faults($requests));
        $commands = self::completions($requests)[0]['body']['commands'];
        self::assertCount(1, $commands);
        self::assertSame('complete_workflow', $commands[0]['type']);
        self::assertSame(['Value' => PHP_INT_MAX], $this->decodedMap($codec->decodeEnvelope($commands[0]['result'])));
        self::assertSame(0, $calls, 'Workflow replay reads update arguments from history, not from handlers.');
        $applied = array_filter($this->history(), static fn (array $event): bool => $event['event_type'] === 'UpdateApplied');
        self::assertCount($expected['successful_applications'], $applied);
        self::assertSame(array_slice($expected['history'], 0, 11), array_column($this->history(), 'event_type'));
    }

    /**
     * Later deploys of a stateless update handler do not change how its committed history replays.
     *
     * @return iterable<string, array{array<string, \Closure>}>
     */
    public static function laterHandlerDeploys(): iterable
    {
        yield 'handler removed' => [[]];
        yield 'parameter retyped' => [['record' => static fn (QueryContext $context, string $value): string => $value]];
        yield 'handler now throws' => [['record' => static function (QueryContext $context, int $value): never {
            throw new \RuntimeException('no longer accepted');
        }]];
        yield 'result no longer encodes' => [['record' => static fn (QueryContext $context, int $value): float => INF]];
    }

    /** @param array<string, \Closure> $updates */
    #[DataProvider('laterHandlerDeploys')]
    public function testLaterHandlerDeploysDoNotAffectCommittedReplay(array $updates): void
    {
        $codec = new AvroPayloadCodec();
        $requests = $this->runResumedTask($updates);

        self::assertSame([], self::faults($requests));
        $commands = self::completions($requests)[0]['body']['commands'];
        self::assertSame('complete_workflow', $commands[0]['type']);
        self::assertSame(['Value' => PHP_INT_MAX], $this->decodedMap($codec->decodeEnvelope($commands[0]['result'])));
    }

    public function testProtectedCompatibleReplacementCompletes(): void
    {
        $protection = self::protection();
        $requests = $this->runResumedTask([], $protection, $this->history($protection));

        self::assertSame([], self::faults($requests));
        self::assertSame('complete_workflow', self::completions($requests)[0]['body']['commands'][0]['type']);
    }

    /**
     * @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests
     * @param array<string, mixed> $expected
     */
    private function assertFencedFault(array $requests, array $expected): void
    {
        self::assertSame('workflow_task', $expected['scope']);
        self::assertSame($expected['update_commands'], count(self::completions($requests)));
        $faults = self::faults($requests);
        self::assertCount(1, $faults);
        self::assertStringEndsWith('/worker/workflow-tasks/task-resume/fail', $faults[0]['uri']);
        $body = $faults[0]['body'];
        self::assertSame('owner-original', $body['lease_owner']);
        self::assertSame(4, $body['workflow_task_attempt']);
        self::assertSame(HistoryPayloadTypeMismatch::class, $body['failure']['type']);
        self::assertSame($expected['failure']['reason'], $body['failure']['reason']);
        self::assertIsInt($body['failure']['sequence']);
        self::assertSame($expected['failure']['sequence'], $body['failure']['sequence']);
        if ($expected['failure']['sequence'] === 7) {
            self::assertSame($expected['event'], $this->history()[6]['event_type']);
        }
        self::assertArrayNotHasKey('stack_trace', $body['failure']);
        self::assertTrue($expected['run_open']);
    }

    /** @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests */
    private static function assertFixedFaultText(array $requests): void
    {
        $message = self::faults($requests)[0]['body']['failure']['message'];
        foreach ([self::SECRET, 'update.recovery', 'record', 'approve', 'replay', 'unsupported', 'codec', 'framing'] as $forbidden) {
            self::assertStringNotContainsStringIgnoringCase($forbidden, $message);
        }
    }

    /**
     * @param array<string, mixed> $arguments
     * @return list<array<string, mixed>>
     */
    public function historyWithRecordArguments(array $arguments): array
    {
        $history = $this->history();
        $history[6]['payload']['arguments'] = $arguments;

        return $history;
    }

    /** @return array<string, \Closure> */
    private function compatibleHandlers(): array
    {
        return [
            'reject-input' => static fn (QueryContext $context, array $value): array => $value,
            'record' => static fn (QueryContext $context, int $value): int => $value,
        ];
    }

    /**
     * The fixture's committed history at the timer resume: a refused update, then a recorded success.
     *
     * @return list<array<string, mixed>>
     */
    public function history(?PayloadProtection $protection = null): array
    {
        $codec = new AvroPayloadCodec();
        $seal = static fn (mixed $value, string $boundary): array => $protection === null
            ? $codec->envelope($value)
            : ['codec' => 'avro', 'blob' => $protection->protect($value, new PayloadProtectionContext('default', $boundary))];
        $delay = self::$fixture['input']['timer_delay_seconds'];
        $update = static fn (string $id, string $name, array $extra = []): array => array_merge([
            'update_id' => $id, 'update_name' => $name, 'workflow_run_id' => 'run-original',
            'workflow_command_id' => 'command-'.$id,
        ], $extra);
        $events = [
            ['StartAccepted', []],
            ['WorkflowStarted', ['workflow_type' => 'update.recovery']],
            ['TimerScheduled', ['sequence' => 1, 'delay_seconds' => $delay]],
            ['UpdateAccepted', $update('reject-1', self::$fixture['input']['bad_input_update'], ['arguments' => $seal([PHP_INT_MAX], 'update_input')])],
            ['UpdateCompleted', $update('reject-1', self::$fixture['input']['bad_input_update'], [
                'failure_id' => 'failure-reject-1', 'exception_type' => 'update_argument_decode_failed',
                'message' => 'PHP update arguments could not be decoded for the registered handler.',
            ])],
            ['MessageCursorAdvanced', []],
            ['UpdateAccepted', $update('record-1', self::$fixture['input']['committed_update'], ['arguments' => $seal([PHP_INT_MAX], 'update_input')])],
            ['UpdateApplied', $update('record-1', self::$fixture['input']['committed_update'])],
            ['UpdateCompleted', $update('record-1', self::$fixture['input']['committed_update'], ['result' => $seal(PHP_INT_MAX, 'update_result')])],
            ['MessageCursorAdvanced', []],
            ['TimerFired', ['sequence' => 1, 'delay_seconds' => $delay]],
        ];

        return array_map(
            static fn (int $index, array $event): array => ['sequence' => $index + 1, 'event_type' => $event[0], 'payload' => $event[1]],
            array_keys($events),
            $events,
        );
    }

    /**
     * @param array<string, \Closure> $updates
     * @param list<array<string, mixed>>|null $history
     * @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}>
     */
    private function runResumedTask(
        array $updates,
        ?PayloadProtection $protection = null,
        ?array $history = null,
        ?\Closure $workflow = null,
    ): array {
        $codec = new AvroPayloadCodec();
        $task = [
            'task_id' => 'task-resume', 'workflow_task_attempt' => 4, 'lease_owner' => 'owner-original',
            'workflow_id' => 'workflow-original', 'run_id' => 'run-original', 'workflow_type' => 'update.recovery',
            'payload_codec' => 'avro',
            'arguments' => $protection === null ? $codec->envelope([])
                : ['codec' => 'avro', 'blob' => $protection->protect([], new PayloadProtectionContext('default', 'workflow_input'))],
            'history_events' => $history ?? $this->history($protection),
        ];
        $field = self::$fixture['input']['argument_field'];
        $record = self::$fixture['input']['committed_update'];
        $delay = self::$fixture['input']['timer_delay_seconds'];

        return $this->runTask($task, $workflow ?? static function (WorkflowContext $context) use ($field, $record, $delay): array {
            $context->sleep($delay);

            return [$field => $context->updates($record)[0][0] ?? null];
        }, $updates, $protection);
    }

    /** @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> */
    private function runClaimedUpdate(mixed $arguments, \Closure $handler, ?PayloadProtection $protection = null,
        ?PayloadProtection $writer = null): array
    {
        $name = self::$fixture['input']['bad_input_update'];
        $task = [
            'task_id' => 'task-update', 'workflow_task_attempt' => 1, 'lease_owner' => 'owner-original',
            'workflow_id' => 'workflow-original', 'run_id' => 'run-original', 'workflow_type' => 'update.recovery',
            'payload_codec' => 'avro',
            'arguments' => $protection === null ? (new AvroPayloadCodec())->envelope([])
                : ['codec' => 'avro', 'blob' => ($writer ?? $protection)->protect([], new PayloadProtectionContext('default', 'workflow_input'))],
            'history_events' => [
                ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
                ['sequence' => 2, 'event_type' => 'UpdateApplied', 'payload' => [
                    'update_id' => 'update-claimed', 'update_name' => $name, 'arguments' => $arguments,
                ]],
            ],
        ];

        return $this->runTask($task, static fn (WorkflowContext $context): mixed => null, [$name => $handler], $protection);
    }

    /**
     * @param array<string, mixed> $task
     * @param array<string, \Closure> $updates
     * @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}>
     */
    private function runTask(array $task, \Closure $workflow, array $updates, ?PayloadProtection $protection): array
    {
        $delivered = false;
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use ($task, &$delivered): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if ($delivered) {
                    return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
                }
                $delivered = true;

                return ['poll_status' => 'leased', 'task' => $task];
            }
            if (str_ends_with($uri, '/activity-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                return ['task_id' => $task['task_id'], 'workflow_task_attempt' => $task['workflow_task_attempt'],
                    'lease_owner' => $task['lease_owner'], 'renewed' => true];
            }
            if (str_ends_with($uri, '/complete')) {
                return ['completed' => true];
            }
            if (str_ends_with($uri, '/fail')) {
                return ['failed' => true, 'recorded' => true];
            }
            self::fail('Unexpected worker request '.$method.' '.$uri);
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport, payloadProtection: $protection),
            'workers',
            workerId: 'owner-original',
        );
        $worker->registerWorkflow('update.recovery', $workflow);
        foreach ($updates as $name => $handler) {
            $worker->registerUpdate('update.recovery', $name, $handler);
        }
        self::assertTrue($worker->tick(0));

        return $transport->requests;
    }

    private static function protection(): PayloadProtection
    {
        return new PayloadProtection(['unit' => str_repeat('k', 32)], 'unit');
    }

    /**
     * @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests
     * @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}>
     */
    private static function faults(array $requests): array
    {
        return array_values(array_filter($requests, static fn (array $row): bool => str_ends_with($row['uri'], '/fail')));
    }

    /**
     * @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests
     * @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}>
     */
    private static function completions(array $requests): array
    {
        return array_values(array_filter($requests, static fn (array $row): bool => str_ends_with($row['uri'], '/complete')));
    }

    /**
     * @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests
     * @return array<string, mixed>
     */
    private function onlyCompletionCommand(array $requests): array
    {
        $completions = self::completions($requests);
        self::assertCount(1, $completions);
        self::assertSame('owner-original', $completions[0]['body']['lease_owner']);
        [$answer, $workflow] = $completions[0]['body']['commands'];
        self::assertSame('complete_workflow', $workflow['type'], 'The workflow goes on after the answer.');

        return $answer;
    }

    /** @return array<mixed> */
    private function decodedMap(mixed $value): array
    {
        return $value instanceof \DurableWorkflow\Codec\AvroMapValue ? $value->toArray() : (array) $value;
    }
}
