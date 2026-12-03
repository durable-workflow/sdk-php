<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\UpdateArgumentDecodeFailed;
use DurableWorkflow\Exception\UpdateHandlerUnavailable;
use DurableWorkflow\Exception\UpdateHistoryTypeMismatch;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Consumes durable-workflow.update-argument-decode-recovery/v1: caller input that cannot bind fails the
 * claimed update, while committed update history this worker cannot reproduce faults the workflow task.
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
            new PayloadProtection(['other' => str_repeat('o', 32)], null),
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

    public function testIncompatibleReplacementFaultsTheTaskAtTheCommittedUpdate(): void
    {
        $expected = self::$fixture['expected']['committed_history'];
        $requests = $this->runResumedTask([
            'reject-input' => static fn (QueryContext $context, array $value): array => $value,
            'record' => static fn (QueryContext $context, array $value): array => $value,
        ]);

        $this->assertFencedFault($requests, $expected, UpdateHistoryTypeMismatch::class);
        self::assertStringContainsString(
            'UpdateAccepted for committed update update.recovery.record at history sequence 7 could not be decoded for this worker.',
            self::faults($requests)[0]['body']['failure']['message'],
        );
    }

    public function testCommittedArgumentsThatDoNotDecodeFaultTheTaskAtTheCommittedUpdate(): void
    {
        $history = $this->history();
        $history[6]['payload']['arguments'] = ['codec' => 'avro', 'blob' => base64_encode('{"secret":"'.self::SECRET.'"}')];
        $requests = $this->runResumedTask($this->compatibleHandlers(), history: $history);

        $this->assertFencedFault($requests, self::$fixture['expected']['committed_history'], UpdateHistoryTypeMismatch::class);
        self::assertStringNotContainsString(self::SECRET, json_encode(self::faults($requests), JSON_THROW_ON_ERROR));
    }

    public function testCommittedResultThatDoesNotDecodeFaultsTheTaskAtItsCompletion(): void
    {
        $history = $this->history();
        $history[8]['payload']['result'] = ['codec' => 'avro', 'blob' => base64_encode(self::SECRET.self::SECRET)];
        $requests = $this->runResumedTask($this->compatibleHandlers(), history: $history);

        $expected = self::$fixture['expected']['committed_history'];
        $expected['failure']['sequence'] = 9;
        $this->assertFencedFault($requests, $expected, UpdateHistoryTypeMismatch::class);
        self::assertStringContainsString('UpdateCompleted for committed update', self::faults($requests)[0]['body']['failure']['message']);
        self::assertStringNotContainsString(self::SECRET, json_encode(self::faults($requests), JSON_THROW_ON_ERROR));
    }

    public function testReplacementWithoutTheHandlerFaultsTheTaskAtTheCommittedUpdate(): void
    {
        $expected = self::$fixture['expected']['missing_handler'];
        $requests = $this->runResumedTask([
            'reject-input' => static fn (QueryContext $context, array $value): array => $value,
        ]);

        $this->assertFencedFault($requests, $expected, UpdateHandlerUnavailable::class);
        self::assertStringContainsString(
            'No update handler is registered for committed update update.recovery.record at history sequence 7.',
            self::faults($requests)[0]['body']['failure']['message'],
        );
    }

    public function testCompatibleReplacementCompletesTheSameRun(): void
    {
        $expected = self::$fixture['expected']['recovery'];
        $codec = new AvroPayloadCodec();
        $calls = ['reject-input' => 0, 'record' => 0];
        $requests = $this->runResumedTask([
            'reject-input' => static function (QueryContext $context, array $value) use (&$calls): array {
                ++$calls['reject-input'];

                return $value;
            },
            'record' => static function (QueryContext $context, int $value) use (&$calls): int {
                ++$calls['record'];
                self::assertSame('UpdateAccepted', $context->history[array_key_last($context->history)]['event_type']);

                return $value;
            },
        ]);

        self::assertSame([], self::faults($requests));
        $commands = self::completions($requests)[0]['body']['commands'];
        self::assertCount(1, $commands);
        self::assertSame('complete_workflow', $commands[0]['type']);
        self::assertSame(['Value' => PHP_INT_MAX], $this->decodedMap($codec->decodeEnvelope($commands[0]['result'])));
        // A recorded failure is not reapplied; the recorded success is recomputed without a new command.
        self::assertSame(['reject-input' => 0, 'record' => 1], $calls);
        $applied = array_filter($this->history(), static fn (array $event): bool => $event['event_type'] === 'UpdateApplied');
        self::assertCount($expected['successful_applications'], $applied);
        self::assertSame(array_slice($expected['history'], 0, 11), array_column($this->history(), 'event_type'));
    }

    public function testRecordedFailedUpdateDoesNotRequireItsHandler(): void
    {
        $requests = $this->runResumedTask(['record' => static fn (QueryContext $context, int $value): int => $value]);

        self::assertSame([], self::faults($requests));
        self::assertSame('complete_workflow', self::completions($requests)[0]['body']['commands'][0]['type']);
    }

    /** @return iterable<string, array{\Closure}> */
    public static function changedRecordedSuccesses(): iterable
    {
        yield 'handler now throws' => [static function (QueryContext $context, int $value): never {
            throw new \RuntimeException(self::SECRET);
        }];
        yield 'handler now throws an error' => [static function (QueryContext $context, int $value): never {
            throw new \Error(self::SECRET);
        }];
        yield 'result no longer encodes' => [static fn (QueryContext $context, int $value): float => INF];
    }

    #[DataProvider('changedRecordedSuccesses')]
    public function testRecordedSuccessThatNoLongerReproducesIsReplayBlocking(\Closure $record): void
    {
        $requests = $this->runResumedTask(['record' => $record]);

        self::assertSame([], self::completions($requests));
        $faults = self::faults($requests);
        self::assertCount(1, $faults);
        self::assertSame('task-resume', $faults[0]['body']['task_id'] ?? 'task-resume');
        self::assertSame('owner-original', $faults[0]['body']['lease_owner']);
        self::assertSame(4, $faults[0]['body']['workflow_task_attempt']);
        self::assertSame(NonDeterministicWorkflow::class, $faults[0]['body']['failure']['type']);
        self::assertSame('recorded_command_detail_mismatch', $faults[0]['body']['failure']['reason']);
        self::assertSame(9, $faults[0]['body']['failure']['sequence']);
        self::assertStringNotContainsString(self::SECRET, json_encode($faults, JSON_THROW_ON_ERROR));
    }

    public function testProtectedCommittedHistoryFaultUsesFixedText(): void
    {
        $protection = self::protection();
        $requests = $this->runResumedTask(
            ['record' => static fn (QueryContext $context, array $value): array => $value],
            $protection,
            $this->history($protection),
        );

        $this->assertFencedFault($requests, self::$fixture['expected']['committed_history'], UpdateHistoryTypeMismatch::class);
        $failure = self::faults($requests)[0]['body']['failure'];
        self::assertSame('Protected PHP workflow task execution failed.', $failure['message']);
        self::assertArrayNotHasKey('stack_trace', $failure);
    }

    public function testProtectedCompatibleReplacementCompletes(): void
    {
        $protection = self::protection();
        $requests = $this->runResumedTask(
            ['record' => static fn (QueryContext $context, int $value): int => $value],
            $protection,
            $this->history($protection),
        );

        self::assertSame([], self::faults($requests));
        self::assertSame('complete_workflow', self::completions($requests)[0]['body']['commands'][0]['type']);
    }

    /**
     * @param list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> $requests
     * @param array<string, mixed> $expected
     */
    private function assertFencedFault(array $requests, array $expected, string $type): void
    {
        self::assertSame('workflow_task', $expected['scope']);
        self::assertSame($expected['update_commands'], count(self::completions($requests)));
        $faults = self::faults($requests);
        self::assertCount(1, $faults);
        self::assertStringEndsWith('/worker/workflow-tasks/task-resume/fail', $faults[0]['uri']);
        $body = $faults[0]['body'];
        self::assertSame('owner-original', $body['lease_owner']);
        self::assertSame(4, $body['workflow_task_attempt']);
        self::assertSame($type, $body['failure']['type']);
        self::assertSame($expected['failure']['reason'], $body['failure']['reason']);
        self::assertIsInt($body['failure']['sequence']);
        self::assertSame($expected['failure']['sequence'], $body['failure']['sequence']);
        if ($expected['failure']['sequence'] === 7) {
            self::assertSame($expected['event'], $this->history()[6]['event_type']);
        }
        self::assertArrayNotHasKey('stack_trace', $body['failure']);
        self::assertTrue($expected['run_open']);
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
    private function history(?PayloadProtection $protection = null): array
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
                'failure_id' => 'failure-reject-1', 'exception_type' => UpdateArgumentDecodeFailed::REASON,
                'message' => UpdateArgumentDecodeFailed::MESSAGE,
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
    private function runResumedTask(array $updates, ?PayloadProtection $protection = null, ?array $history = null): array
    {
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

        return $this->runTask($task, static function (WorkflowContext $context) use ($field, $record, $delay): array {
            $context->sleep($delay);

            return [$field => $context->updates($record)[0][0] ?? null];
        }, $updates, $protection);
    }

    /** @return list<array{method: string, uri: string, headers: array<string, string>, body: array<string, mixed>|null}> */
    private function runClaimedUpdate(mixed $arguments, \Closure $handler, ?PayloadProtection $protection = null): array
    {
        $name = self::$fixture['input']['bad_input_update'];
        $task = [
            'task_id' => 'task-update', 'workflow_task_attempt' => 1, 'lease_owner' => 'owner-original',
            'workflow_id' => 'workflow-original', 'run_id' => 'run-original', 'workflow_type' => 'update.recovery',
            'payload_codec' => 'avro', 'workflow_update_id' => 'update-claimed', 'update_name' => $name,
            'history_events' => [
                ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
                ['sequence' => 2, 'event_type' => 'UpdateAccepted', 'payload' => [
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
        self::assertCount(1, $completions[0]['body']['commands']);

        return $completions[0]['body']['commands'][0];
    }

    /** @return array<mixed> */
    private function decodedMap(mixed $value): array
    {
        return $value instanceof \DurableWorkflow\Codec\AvroMapValue ? $value->toArray() : (array) $value;
    }
}
