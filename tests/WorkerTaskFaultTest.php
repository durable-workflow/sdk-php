<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\HistoryPayloadMissing;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\TaskFaults;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * One task never stops a running Worker (.github#881). Every case gives the
 * Worker a faulty task first and a healthy workflow after it.
 */
final class WorkerTaskFaultTest extends TestCase
{
    /** @var list<array{path: string, body: ?array<string, mixed>}> */
    private array $requests = [];
    /** @var list<array{string, array<string, mixed>}> */
    private array $events = [];
    /** @var array<string, list<array<string, mixed>>> tasks to lease, by kind */
    private array $tasks = ['workflow' => [], 'activity' => [], 'query' => []];
    /** @var array<string, \Throwable|\Closure(): array<string, mixed>> answers by path suffix */
    private array $answers = [];
    private float $now = 0.0;

    /** @return iterable<string, array{\Throwable, string}> */
    public static function handlerErrors(): iterable
    {
        yield 'its client got a 404' => [self::refusal(404, 'instance_not_found'), 'instance_not_found'];
        yield 'its client got a 401' => [self::refusal(401, 'unauthorized'), 'unauthorized'];
        yield 'its client got a 403' => [self::refusal(403, 'forbidden'), 'forbidden'];
        yield 'its client got a 409' => [self::refusal(409, 'stale_worker_registration'), 'stale_worker_registration'];
        yield 'its client got a 503' => [self::refusal(503, 'storage_unavailable'), 'storage_unavailable'];
        yield 'a type error' => [new \TypeError('type error'), 'type error'];
    }

    #[DataProvider('handlerErrors')]
    public function testAnActivityHandlersErrorFailsOnlyThatAttempt(\Throwable $error, string $text): void
    {
        $this->tasks['activity'] = [self::activity()];
        $this->runBesideAHealthyWorkflow($error);

        $failures = $this->sent('/activity-tasks/faulty/fail');
        self::assertCount(1, $failures);
        self::assertStringContainsString($text, json_encode($failures[0], JSON_THROW_ON_ERROR));
        self::assertNamesTheRun($this->event('worker.handler_failed'));
    }

    #[DataProvider('handlerErrors')]
    public function testAQueryHandlersErrorFailsOnlyThatQuery(\Throwable $error, string $text): void
    {
        $this->tasks['query'] = [self::query()];
        $this->runBesideAHealthyWorkflow($error);

        self::assertStringContainsString($text, $this->sent('/query-tasks/faulty/fail')[0]['failure']['message']);
        self::assertNamesTheRun($this->event('worker.handler_failed'));
    }

    /** The Server withdraws the signal, so nothing failed (durable-workflow/server#2331). */
    public function testASignalThatDoesNotFitIsReportedWithItsPlaceAndWithoutItsValue(): void
    {
        $signal = ['signal_id' => 'signal-1', 'signal_name' => 'approve'];
        $this->tasks['workflow'] = [['history_events' => [
            ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
            ['sequence' => 2, 'event_type' => 'SignalReceived', 'payload' => $signal + ['value' => (new AvroPayloadCodec())->envelope(['private'])]],
            ['sequence' => 3, 'event_type' => 'SignalApplied', 'payload' => $signal],
        ]] + self::workflow('faulty')];
        $this->runBesideAHealthyWorkflow();

        $failure = $this->sent('/workflow-tasks/faulty/fail')[0]['failure'];
        self::assertSame(['invalid_signal_arguments', 2], [$failure['reason'], $failure['sequence']]);
        $event = $this->event('worker.signal_rejected');
        self::assertSame(['approve', 'signal-1', 'argument_type_mismatch', 'wf-faulty'],
            [$event['signal_name'], $event['signal_id'], $event['reason'], $event['workflow_id']]);
        self::assertStringNotContainsString('private', json_encode([$failure, $event], JSON_THROW_ON_ERROR));
        self::assertNotContains('worker.handler_failed', array_column($this->events, 0));
    }

    /** The activity is recorded after the signal, so the Server can't withdraw the signal any more. */
    public function testALocalActivityBeforeTheReadIsRecordedAndTheSignalStays(): void
    {
        $signal = ['signal_id' => 'signal-1', 'signal_name' => 'note'];
        $this->tasks['workflow'] = [['history_events' => [
            ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
            ['sequence' => 2, 'event_type' => 'SignalReceived', 'payload' => $signal + ['value' => (new AvroPayloadCodec())->envelope(['private'])]],
            ['sequence' => 3, 'event_type' => 'SignalApplied', 'payload' => $signal],
        ]] + self::workflow('reading')];
        $this->runBesideAHealthyWorkflow();

        self::assertSame('record_local_activity', $this->sent('/workflow-tasks/reading/cancellation-scopes/checkpoint')[0]['commands'][0]['type']);
        self::assertSame('payload_type_mismatch', $this->sent('/workflow-tasks/reading/fail')[0]['failure']['reason']);
        self::assertNotContains('worker.signal_rejected', array_column($this->events, 0));
    }

    /** @return iterable<string, array{0: array<string, string>, 1?: class-string}> */
    public static function unreadableResults(): iterable
    {
        yield 'other bytes' => [['codec' => 'avro', 'blob' => base64_encode('not Avro')]];
        yield 'a key that this worker lacks' => [['codec' => 'avro', 'blob' => (new PayloadProtection(['other' => str_repeat('k', 32)], 'other'))
            ->protect('private', new PayloadProtectionContext('default', 'activity_result'))]];
        yield 'more values than the limit' => [(new AvroPayloadCodec(maxValues: 2_000_000))->envelope(array_fill(0, AvroPayloadCodec::DEFAULT_MAX_VALUES, null))];
        yield 'gone from the storage' => [['codec' => 'avro', 'external_payload_unreadable' => 'external_payload_not_found'], HistoryPayloadMissing::class];
    }

    /**
     * The result is read when the workflow waits for it. By then, a local activity may have run in the same task.
     *
     * @param array<string, string> $result
     * @param class-string $error
     */
    #[DataProvider('unreadableResults')]
    public function testALocalActivityBeforeAnUnreadableResultRunsOnce(array $result, string $error = HistoryPayloadTypeMismatch::class): void
    {
        $group = ['parallel_group_id' => 'select-calls:1:2', 'parallel_group_kind' => 'mixed', 'parallel_group_mode' => 'select',
            'parallel_group_base_sequence' => 1, 'parallel_group_size' => 2];
        [$lookup, $timer] = array_map(static function (int $index, string $key, string $kind) use ($group): array {
            $member = $group + ['parallel_group_index' => $index, 'selection_member_key' => $key, 'selection_member_index' => $index,
                'selection_member_base_sequence' => 1 + $index, 'selection_member_size' => 1, 'selection_member_kind' => $kind];

            return ['sequence' => 1 + $index, 'parallel_group_path' => [$member]] + $member;
        }, [0, 1], ['lookup', 'timer'], ['activity', 'timer']);
        $lookup += ['activity_type' => 'lookup', 'activity_execution_id' => 'activity-1'];
        $timer += ['timer_id' => 'timer-2', 'delay_seconds' => 1];
        $history = [
            ['WorkflowStarted', []], ['ActivityScheduled', $lookup], ['TimerScheduled', $timer], ['TimerFired', $timer],
            ['SelectionResolved', ['selection_group_id' => 'select-calls:1:2', 'selection_group_base_sequence' => 1, 'selection_group_size' => 2,
                'member_key' => 'timer', 'member_index' => 1, 'member_base_sequence' => 2, 'member_size' => 1, 'operation_kind' => 'timer',
                'operation_identity' => 'timer-2', 'outcome' => 'completed', 'resolution_event_id' => 'event-4', 'resolution_event_type' => 'TimerFired']],
            ['ActivityCompleted', $lookup + ['result' => $result]],
        ];
        $local = ['sequence' => 3, 'activity_type' => 'charge', 'activity_execution_id' => 'activity-3', 'execution_mode' => 'local'];
        $avro = new AvroPayloadCodec();
        $recorded = [['ActivityScheduled', $local + ['arguments' => $avro->envelope([])]], ['ActivityCompleted', $local + ['result' => $avro->envelope('charged')]]];
        $runs = 0;
        foreach ([$history, [...$history, ...$recorded]] as $try => $events) {
            $this->requests = [];
            $this->tasks['workflow'] = [['history_events' => array_map(static fn (int $index, array $event): array => ['id' => 'event-'.($index + 1),
                'sequence' => $index + 1, 'event_type' => $event[0], 'payload' => $event[1]], array_keys($events), $events)] + self::workflow('waiting')];
            $this->runBesideAHealthyWorkflow(activity: static function () use (&$runs): void {
                ++$runs;
            });

            self::assertSame(1, $runs, 'Its result is recorded before the task fails, so the next try only reads it.');
            self::assertSame($try === 0 ? [['record_local_activity']] : [], array_map(static fn (array $checkpoint): array =>
                array_column($checkpoint['commands'], 'type'), $this->sent('/workflow-tasks/waiting/cancellation-scopes/checkpoint')));
            $failures = $this->sent('/workflow-tasks/waiting/fail');
            self::assertCount(1, $failures);
            self::assertSame([$error, 6], [$failures[0]['failure']['type'], $failures[0]['failure']['sequence']]);
            self::assertSame([], $this->sent('/workflow-tasks/waiting/complete'), "The workflow's catch doesn't get the error.");
        }
    }

    public function testAQueryFailureStaysUnderTheServersLimit(): void
    {
        foreach ([str_repeat('x', 100_000), str_repeat("\x01", 100_000), str_repeat("\u{20ac}", 50_000)] as $message) {
            $this->requests = $this->events = [];
            $this->tasks['query'] = [self::query()];
            $this->runBesideAHealthyWorkflow(new \RuntimeException($message));

            $failure = $this->sent('/query-tasks/faulty/fail')[0]['failure'];
            self::assertLessThan(32 * 1024, strlen(json_encode($failure, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE)));
            self::assertStringContainsString('truncated', $failure['message']);
        }
    }

    /** @return iterable<string, array{int, string}> */
    public static function refusals(): iterable
    {
        yield 'invalid command' => [422, 'validation_failed'];
        yield 'command not available' => [422, 'cancellation_cleanup_command_not_available'];
        yield 'changed child call' => [409, 'child_call_mismatch'];
        yield 'not found' => [404, 'task_not_found'];
        yield 'too large' => [413, 'too_large'];
        yield 'an answer without a reason' => [400, ''];
    }

    #[DataProvider('refusals')]
    public function testARefusedWorkflowCompletionFailsTheTaskSoThatTheServerRetriesIt(int $status, string $reason): void
    {
        $this->tasks['workflow'] = [self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = self::refusal($status, $reason);
        $this->runBesideAHealthyWorkflow();

        $failures = $this->sent('/workflow-tasks/faulty/fail');
        self::assertCount(1, $failures);
        self::assertSame(TaskFaults::REFUSED, $failures[0]['failure']['reason'], 'Without it the Server may block the run.');
        self::assertStringContainsString("HTTP {$status}", $failures[0]['failure']['message']);
        self::assertSame($status, $this->event('worker.handler_failed')['status']);
        self::assertNamesTheRun($this->event('worker.handler_failed'));
    }

    public function testAnOrdinaryErrorHasAReasonOfItsOwn(): void
    {
        $this->tasks['workflow'] = [['workflow_type' => 'InvalidArgument'] + self::workflow('faulty')];
        $this->runBesideAHealthyWorkflow();

        $failure = $this->sent('/workflow-tasks/faulty/fail')[0]['failure'];
        self::assertStringContainsString('InvalidArgument', $failure['message']);
        self::assertSame('workflow_task_failure', $failure['reason'], 'Without it the Server takes this name for a replay error.');
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function unreadableStartInputs(): iterable
    {
        yield 'another codec' => [['payload_codec' => 'json']];
        yield 'bytes that are no Avro' => [['arguments' => ['codec' => 'avro', 'blob' => base64_encode('no Avro')]]];
    }

    /** @param array<string, mixed> $input */
    #[DataProvider('unreadableStartInputs')]
    public function testAStartInputThatCantBeReadHasTheReasonOfARecordedValue(array $input): void
    {
        $this->tasks['workflow'] = [$input + ['workflow_type' => 'healthy'] + self::workflow('faulty')];
        $this->runBesideAHealthyWorkflow();

        self::assertSame('payload_type_mismatch', $this->sent('/workflow-tasks/faulty/fail')[0]['failure']['reason']);
    }

    /** @return iterable<string, array{int, array<string, mixed>, string}> */
    public static function tooMuchTogether(): iterable
    {
        yield 'bytes' => [413, ['reason' => 'payload_too_large', 'limit' => 64, 'limit_kind' => 'workflow_task_completion_bytes', 'message' => 'Too large.'],
            'All steps of the workflow task together have %d bytes, and the limit is 64.'];
        $message = 'Structural limit exceeded: history_transaction_size: this workflow task completion would write 5001 history events in one transaction (limit 5000).';
        foreach (['history_transaction_limit_exceeded', 'completion_budget_exceeded'] as $reason) {
            yield $reason => [409, ['reason' => $reason, 'recorded' => false, 'limit_kind' => 'history_transaction_size', 'message' => $message], $message];
        }
    }

    /** @param array<string, mixed> $refusal */
    #[DataProvider('tooMuchTogether')]
    public function testStepsThatAreTooMuchTogetherFailTheTaskAndNotTheRun(int $status, array $refusal, string $message): void
    {
        $this->tasks['workflow'] = [self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = TransportException::fromResponse($status, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
        $this->runBesideAHealthyWorkflow();

        $sent = $this->sent('/workflow-tasks/faulty/complete');
        self::assertCount(1, $sent, 'It is sent once, and nothing ends the run.');
        $failures = $this->sent('/workflow-tasks/faulty/fail');
        self::assertCount(1, $failures);
        self::assertSame(TaskFaults::REFUSED, $failures[0]['failure']['reason']);
        self::assertStringContainsString(sprintf($message, JsonDocument::size($sent[0])), $failures[0]['failure']['message']);
    }

    /** @param array<string, mixed>|null $answer */
    #[TestWith([['reason' => 'payload_too_large', 'limit' => 64, 'message' => 'One value is too large.'], 'One value is too large.'])]
    #[TestWith([null, 'HTTP 413'])]
    public function testARefusalForAnotherSizeKeepsItsMessage(?array $answer, string $message): void
    {
        $this->tasks['workflow'] = [self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = TransportException::fromResponse(413, $answer, $answer === null ? '<h1>413 Request Entity Too Large</h1>' : json_encode($answer, JSON_THROW_ON_ERROR));
        $this->runBesideAHealthyWorkflow();

        $failure = $this->sent('/workflow-tasks/faulty/fail')[0]['failure']['message'];
        self::assertStringContainsString($message, $failure);
        self::assertStringNotContainsString('All steps of the workflow task together', $failure);
    }

    #[DataProvider('refusals')]
    public function testARefusedActivityResultFailsTheAttempt(int $status, string $reason): void
    {
        $this->tasks['activity'] = [self::activity()];
        $this->answers['/activity-tasks/faulty/complete'] = self::refusal($status, $reason);
        $this->runBesideAHealthyWorkflow();

        self::assertCount(1, $this->sent('/activity-tasks/faulty/fail'));
    }

    #[TestWith(['conflicting_completion', 'two workers use the same worker ID'])]
    #[TestWith(['stale_attempt', 'already closed on the Server'])]
    public function testAnAttemptTheServerAlreadySettledIsLoggedAndNotReported(string $reason, string $hint): void
    {
        $this->tasks['activity'] = [self::activity()];
        $this->answers['/activity-tasks/faulty/complete'] = self::refusal(409, $reason);
        $this->runBesideAHealthyWorkflow();

        self::assertSame([], $this->sent('/activity-tasks/faulty/fail'));
        $event = $this->event('worker.handler_failed');
        self::assertNamesTheRun($event);
        self::assertSame($reason, $event['reason']);
        self::assertStringContainsString($hint, $event['message']);
    }

    /** The same refusals mean something else when the handler's own client got them. */
    #[TestWith(['conflicting_completion'])]
    #[TestWith(['stale_attempt'])]
    public function testAHandlersOwnConflictStillFailsTheAttempt(string $reason): void
    {
        $this->tasks['activity'] = [self::activity()];
        $this->runBesideAHealthyWorkflow(self::refusal(409, $reason));

        self::assertCount(1, $this->sent('/activity-tasks/faulty/fail'));
    }

    #[DataProvider('refusals')]
    public function testARefusedAdmissionSkipsTheAttempt(int $status, string $reason): void
    {
        $calls = 0;
        $this->tasks['activity'] = [self::activity() + ['admission_required' => true, 'lease_expires_at' => self::time(30), 'deadlines' => []]];
        $this->answers['/activity-tasks/faulty/admit'] = self::refusal($status, $reason);
        $this->runBesideAHealthyWorkflow(activity: static function () use (&$calls): void { ++$calls; });

        self::assertNotSame([], $this->sent('/activity-tasks/faulty/admit'));
        self::assertSame(0, $calls);
        self::assertSame([], $this->sent('/activity-tasks/faulty/fail'));
        if ($status !== 409) {
            self::assertNamesTheRun($this->event('worker.task_abandoned'));
        }
    }

    /** @return iterable<string, array{string, bool}> */
    public static function releasedRefusals(): iterable
    {
        foreach (['condition_wait_ended'] as $reason) {
            yield "{$reason}, complete_update" => [$reason, false];
            yield "{$reason}, fail_update" => [$reason, true];
        }
    }

    #[DataProvider('releasedRefusals')]
    public function testATaskTheServerTookBackIsDroppedWithoutAFailure(string $reason, bool $handlerFails): void
    {
        $this->tasks['workflow'] = [['history_events' => [['event_type' => 'UpdateApplied', 'payload' => ['update_id' => 'u1',
            'update_name' => $handlerFails ? 'broken' : 'release']]]] + self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = self::refusal(409, $reason, ['task_id' => 'faulty',
            'workflow_task_attempt' => 1, 'recorded' => false, 'run_id' => 'run-faulty', 'task_status' => 'ready', 'resolved_sequence' => 9]);
        $this->runBesideAHealthyWorkflow();

        self::assertSame($handlerFails ? 'fail_update' : 'complete_update',
            $this->sent('/workflow-tasks/faulty/complete')[0]['commands'][0]['type']);
        self::assertSame([], $this->sent('/workflow-tasks/faulty/fail'));
        self::assertSame($reason, $this->event('worker.claim_aborted')['reason']);
    }

    public function testATaskThatCanNeitherFinishNorFailIsLeftToItsLeaseWithAGrowingDelay(): void
    {
        $this->tasks['workflow'] = array_fill(0, 40, self::workflow('faulty'));
        $this->answers['/workflow-tasks/faulty/complete'] = self::refusal(422, 'validation_failed');
        $this->answers['/workflow-tasks/faulty/fail'] = self::refusal(422, 'invalid_failure');
        $this->runBesideAHealthyWorkflow();

        $abandoned = array_values(array_filter($this->events, static fn (array $event): bool => $event[0] === 'worker.task_abandoned'));
        self::assertCount(40, $abandoned);
        self::assertSame(range(1, 40), array_column(array_column($abandoned, 1), 'attempt'));
        self::assertNamesTheRun($abandoned[0][1]);
        // Full jitter: 0.25 s doubling to 4 s. 35 capped delays average 2 s each.
        self::assertGreaterThan(30.0, $this->now);
        self::assertLessThan(160.0, $this->now);
    }

    /** @return iterable<string, array{string, array<string, mixed>}> */
    public static function handedOnTasks(): iterable
    {
        yield 'another worker has it' => ['lease_owner_mismatch', ['lease_owner' => 'worker-2']];
        yield 'this worker has it again' => ['workflow_task_attempt_mismatch', ['current_attempt' => 2]];
    }

    /** The answer to the first copy of the completion was lost, and the Server handed the task out again. */
    #[DataProvider('handedOnTasks')]
    public function testATaskThatTheServerHandedOnIsNoError(string $reason, array $details): void
    {
        $this->tasks['workflow'] = [self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = self::refusal(409, $reason, $details + ['task_id' => 'faulty', 'workflow_task_attempt' => 1]);
        $this->runBesideAHealthyWorkflow();

        self::assertCount(1, $this->sent('/workflow-tasks/faulty/complete'));
        self::assertSame([], $this->sent('/workflow-tasks/faulty/fail'));
        self::assertSame($reason, $this->event('worker.claim_aborted')['reason']);
        self::assertSame([], array_intersect(['worker.handler_failed', 'worker.task_abandoned'], array_column($this->events, 0)));
    }

    /** A refusal that names another task or another attempt says nothing about this one. */
    public function testALeaseRefusalOfAnotherTaskStaysAnError(): void
    {
        foreach ([['task_id' => 'other', 'workflow_task_attempt' => 1], ['task_id' => 'faulty', 'workflow_task_attempt' => 7]] as $details) {
            $this->events = [];
            $this->tasks = ['workflow' => [self::workflow('faulty')], 'activity' => [], 'query' => []];
            $this->answers['/workflow-tasks/faulty/complete'] = self::refusal(409, 'lease_owner_mismatch', $details);
            $this->runBesideAHealthyWorkflow();
            $this->requests = [];
            self::assertContains('worker.handler_failed', array_column($this->events, 0));
        }
    }

    /** @return iterable<string, array{int, string}> */
    public static function workerRefusals(): iterable
    {
        yield 'registration' => [409, 'worker_registration_lost_authority'];
        yield 'protocol' => [400, 'unsupported_protocol_version'];
    }

    #[DataProvider('workerRefusals')]
    public function testARefusalOfTheWorkerItselfStillEndsRun(int $status, string $reason): void
    {
        foreach (['/workflow-tasks/faulty/complete' => 'workflow', '/activity-tasks/faulty/complete' => 'activity'] as $path => $kind) {
            $this->requests = $this->events = [];
            $this->tasks = ['workflow' => [], 'activity' => [], 'query' => []];
            $this->tasks[$kind] = [$kind === 'workflow' ? self::workflow('faulty') : self::activity()];
            $this->answers = [$path => self::refusal($status, $reason)];
            try {
                $this->serve();
                self::fail('The Worker must stop.');
            } catch (ServerException $error) {
                self::assertSame([$status, $reason], [$error->status, $error->reason]);
            }
            self::assertSame([], $this->sent("/{$kind}-tasks/faulty/fail"));
        }
    }

    /** .github#911: the task is left to its lease, and the worker goes on. */
    #[DataProvider('refusedTokens')]
    public function testARefusedTokenForOneTaskDoesNotEndRun(int $status, string $reason, string $path, bool $throws): void
    {
        $this->tasks[str_starts_with($path, '/workflow') ? 'workflow' : 'activity'] = [str_starts_with($path, '/workflow') ? self::workflow('faulty') : self::activity()];
        $this->answers = [$path => self::refusal($status, $reason)];
        $this->runBesideAHealthyWorkflow($throws ? new \RuntimeException('handler') : null);

        $event = $this->event('worker.token_refused');
        self::assertSame([$status, 1], [$event['status'], $event['attempt']]);
        self::assertStringContainsString('completion', $event['request']);
        self::assertStringContainsString("(HTTP {$status})", $event['message']);
    }

    /** @return iterable<string, array{int, string, string, bool}> */
    public static function refusedTokens(): iterable
    {
        foreach ([[401, 'unauthorized'], [403, 'forbidden']] as [$status, $reason]) {
            yield "workflow completion {$status}" => [$status, $reason, '/workflow-tasks/faulty/complete', false];
            yield "activity completion {$status}" => [$status, $reason, '/activity-tasks/faulty/complete', false];
            yield "activity failure {$status}" => [$status, $reason, '/activity-tasks/faulty/fail', true];
        }
    }

    public function testTickStillReturnsEveryErrorToItsCaller(): void
    {
        $this->tasks['workflow'] = [self::workflow('faulty')];
        $this->answers['/workflow-tasks/faulty/complete'] = self::refusal(409, 'child_call_mismatch');
        $worker = $this->worker();
        try {
            $worker->tick(0);
            self::fail('tick() has no loop to protect.');
        } catch (ServerException $error) {
            self::assertSame('child_call_mismatch', $error->reason);
        }
        self::assertSame([], $this->sent('/workflow-tasks/faulty/fail'));
    }

    private static function assertNamesTheRun(array $context): void
    {
        self::assertSame(['faulty', 'wf-faulty', 'run-faulty'], [$context['task_id'], $context['workflow_id'], $context['run_id']]);
        self::assertInstanceOf(\Throwable::class, $context['exception']);
    }

    private function runBesideAHealthyWorkflow(?\Throwable $error = null, ?\Closure $activity = null): void
    {
        $this->tasks['workflow'][] = self::workflow('healthy');
        $this->serve($error, $activity);

        self::assertCount(1, $this->sent('/workflow-tasks/healthy/complete'), 'The healthy workflow must complete.');
        $names = array_column($this->events, 0);
        self::assertNotContains('worker.fatal_failure', $names);
        self::assertContains('worker.stopped', $names);
    }

    private function serve(?\Throwable $error = null, ?\Closure $activity = null): void
    {
        $this->worker($error, $activity)->run(0);
    }

    private function worker(?\Throwable $error = null, ?\Closure $activity = null): Worker
    {
        $worker = null;
        $transport = new FakeTransport(handler: function (string $method, string $uri, array $headers, ?array $body) use (&$worker): array {
            $path = substr($uri, strlen('https://server.example/api/worker'));
            $this->requests[] = ['path' => $path, 'body' => $body];
            foreach ($this->answers as $suffix => $answer) {
                if (str_ends_with($path, $suffix)) {
                    throw $answer;
                }
            }
            $capabilities = [\DurableWorkflow\Worker\ActivityDelivery::CAPABILITY => ['supported' => true, 'version' => 1, 'receipt_retention_seconds' => 600],
                'worker_deregistration_fencing' => ['schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
                    'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600]];
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.85.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
            }
            if ($path === '/register') {
                return ['registered' => true, 'worker_id' => 'worker-1', 'namespace' => 'default', 'task_queue' => 'orders',
                    'registration_token' => str_repeat('0123456789abcdef', 2), 'server_capabilities' => $capabilities];
            }
            if (preg_match('~\A/(workflow|activity|query)-tasks/poll\z~', $path, $kind) === 1) {
                $task = array_shift($this->tasks[$kind[1]]);
                if ($task === null && $kind[1] === 'query' && $this->tasks['workflow'] === [] && $this->tasks['activity'] === []) {
                    $worker?->requestShutdown();
                }

                return ['task' => $task, 'poll_status' => $task === null ? 'empty' : 'leased', 'server_time' => self::time()];
            }
            if (preg_match('~\A/workflow-tasks/([^/]+)/heartbeat\z~', $path, $task) === 1) {
                return ['task_id' => $task[1], 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }

            return ['ok' => true, 'worker_id' => 'worker-1', 'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0,
                'registration_token' => str_repeat('0123456789abcdef', 2)];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders', workerId: 'worker-1',
            clock: fn (): float => $this->now,
            sleeper: function (int $microseconds): void { $this->now += $microseconds / 1_000_000; },
            diagnosticListener: function (string $event, array $context): void { $this->events[] = [$event, $context]; });
        $worker->registerWorkflow('healthy', static fn (WorkflowContext $context): string => 'served');
        $worker->registerWorkflow('faulty', static fn (WorkflowContext $context): mixed => $context->activity('charge'));
        $worker->registerActivity('charge', static function (ActivityContext $context) use ($error, $activity): string {
            $activity?->__invoke();

            return $error === null ? 'charged' : throw $error;
        });
        $worker->registerQuery('faulty', 'state', static fn (QueryContext $context): string => $error === null ? 'x' : throw $error);
        $worker->registerWorkflow('reading', static function (WorkflowContext $context): mixed {
            $context->localActivity('charge');

            return $context->signals('note', ActivityResultKind::Long);
        });
        $worker->declareSignal('reading', 'note');
        $worker->registerWorkflow('waiting', static function (WorkflowContext $context): mixed {
            $started = $context->select(['lookup' => $context->deferActivity('lookup'), 'timer' => $context->deferTimer(1)]);
            $context->localActivity('charge');
            try {
                return $started->handles['lookup']->await();
            } catch (\Throwable $caught) {
                return $caught->getMessage();
            }
        });
        $worker->declareSignal('faulty', 'approve', static fn (bool $approved): mixed => null);
        $worker->registerUpdate('faulty', 'release', static fn (QueryContext $context): string => 'released');
        $worker->registerUpdate('faulty', 'broken', static fn (QueryContext $context): string => throw new \RuntimeException('broken'));

        return $worker;
    }

    /** @return list<array<string, mixed>> */
    private function sent(string $suffix): array
    {
        return array_values(array_map(static fn (array $request): array => $request['body'] ?? [],
            array_filter($this->requests, static fn (array $request): bool => str_ends_with($request['path'], $suffix))));
    }

    /** @return array<string, mixed> */
    private function event(string $name): array
    {
        foreach ($this->events as [$event, $context]) {
            if ($event === $name) {
                return $context;
            }
        }
        self::fail("No {$name} in ".json_encode(array_column($this->events, 0)));
    }

    /** @param array<string, mixed> $details */
    private static function refusal(int $status, string $reason, array $details = []): ServerException|TransportException
    {
        $body = $details + ['message' => "{$reason} text"] + ($reason === '' ? [] : ['reason' => $reason]);

        return TransportException::fromResponse($status, $body, json_encode($body, JSON_THROW_ON_ERROR));
    }

    private static function time(int $offset = 0): string
    {
        return gmdate('Y-m-d\TH:i:s', time() + $offset).'.000000Z';
    }

    /** @return array<string, mixed> */
    private static function workflow(string $name): array
    {
        return ['task_id' => $name, 'workflow_task_attempt' => 1, 'workflow_id' => "wf-{$name}", 'run_id' => "run-{$name}",
            'workflow_type' => $name, 'lease_owner' => 'worker-1', 'payload_codec' => 'avro', 'history_events' => []];
    }

    /** @return array<string, mixed> */
    private static function activity(): array
    {
        return ['task_id' => 'faulty', 'activity_attempt_id' => '01JTESTATTEMPT000000000001', 'workflow_id' => 'wf-faulty',
            'run_id' => 'run-faulty', 'activity_type' => 'charge', 'attempt_number' => 1, 'lease_owner' => 'worker-1',
            'payload_codec' => 'avro', 'arguments' => (new AvroPayloadCodec())->envelope([])];
    }

    /** @return array<string, mixed> */
    private static function query(): array
    {
        return ['query_task_id' => 'faulty', 'query_task_attempt' => 1, 'workflow_id' => 'wf-faulty', 'run_id' => 'run-faulty',
            'workflow_type' => 'faulty', 'query_name' => 'state', 'lease_owner' => 'worker-1', 'payload_codec' => 'avro',
            'query_arguments' => (new AvroPayloadCodec())->envelope([]), 'history_events' => []];
    }
}
