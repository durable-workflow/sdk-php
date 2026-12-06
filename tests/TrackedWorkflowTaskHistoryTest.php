<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowTaskTurnProjection;
use PHPUnit\Framework\TestCase;
use UnexpectedValueException;

final class TrackedWorkflowTaskHistoryTest extends TestCase
{
    public function testHistoryExportRequiresTheSelectedSchemaRevision(): void
    {
        $schema = 'durable-workflow.v2.history-export';
        $transport = new FakeTransport([
            ['schema' => $schema, 'schema_version' => 3, 'workflow_task_turns' => []],
            ['schema' => $schema, 'schema_version' => 2],
            ['schema' => $schema, 'schema_version' => 2],
        ]);
        $client = new Client('https://runtime.test', transport: $transport);
        $export = $client->exportWorkflowHistory('workflow', 'run', schemaVersion: 3);
        self::assertSame(3, $export['schema_version']);
        self::assertSame([], $export['workflow_task_turns']);
        self::assertStringEndsWith('/history/export?schema_version=3', $transport->requests[0]['uri']);

        try {
            $client->exportWorkflowHistory('workflow', 'run', schemaVersion: 3);
            self::fail('The client accepted a different schema revision.');
        } catch (UnexpectedValueException) {
            self::assertCount(2, $transport->requests);
        }
        self::assertSame(2, $client->exportWorkflowHistory('workflow', 'run')['schema_version']);
        self::assertStringEndsWith('/history/export', $transport->requests[2]['uri']);
    }

    public function testHistoryExportRejectsADifferentSchemaWithTheSelectedRevision(): void
    {
        $legacy = ['schema' => 'durable-workflow.v2.history-export', 'schema_version' => 1];
        $other = ['schema' => 'durable-workflow.portable.history-export', 'schema_version' => 1];
        $transport = new FakeTransport([$legacy, $other]);
        $client = new Client('https://runtime.test', transport: $transport);

        self::assertSame($legacy, $client->exportWorkflowHistory('workflow', 'run', schemaVersion: 1));
        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('The workflow history export did not use the requested schema.');
        $client->exportWorkflowHistory('workflow', 'run', schemaVersion: 1);
    }

    public function testTrackedPagesBindTheAttemptAndMergeAllThreeStreams(): void
    {
        [$claim, $prefix, $first, $last] = self::fixture();
        $transport = new FakeTransport([$first, $last, $last]);
        $client = new Client('https://runtime.test', transport: $transport);
        $history = $client->trackedWorkflowTaskHistory($claim, $prefix);

        self::assertSame('task/id', $history->taskId);
        self::assertSame(2, $history->attempt);
        self::assertSame(6, $history->lastHistorySequence);
        self::assertSame([1, 2, 3, 4, 5, 6], array_column($history->events, 'sequence'));
        self::assertSame([1, 2, 3], array_column($history->turns, 'turn_sequence'));
        self::assertSame($claim['workflow_task_turn'], $history->currentTurn);
        self::assertSame([['history_sequence' => 4, 'turn_sequence' => 2]], $history->applications);
        self::assertSame(['history_sequence' => 6, 'turn_sequence' => 3], $history->pendingInput);
        self::assertSame(['rollout' => 'active', 'other' => 'inactive'], $history->patchStates);

        foreach (['first', 'second'] as $index => $cursor) {
            $request = $transport->requests[$index];
            self::assertSame('https://runtime.test/api/worker/workflow-tasks/task%2Fid/history', $request['uri']);
            self::assertSame('1.24', $request['headers']['X-Durable-Workflow-Protocol-Version']);
            self::assertSame([
                'lease_owner' => 'worker', 'workflow_task_attempt' => 2, 'next_history_page_token' => $cursor,
            ], $request['body']);
        }
        $client->workflowTaskHistory('task/id', 'worker', 2, 'ordinary');
        self::assertSame('1.20', $transport->requests[2]['headers']['X-Durable-Workflow-Protocol-Version']);
    }

    public function testRefreshKeepsTheOpenTurnAndClearsItsRecordedPendingInput(): void
    {
        [$claim, $prefix, $first, $last] = self::fixture();
        $refresh = array_replace($last, [
            'last_history_sequence' => 7,
            'history_events' => [...$prefix, ...$claim['history_events'], ...$first['history_events'],
                ...$last['history_events'], self::event(7, 'WorkflowTaskCheckpointRecorded')],
            'workflow_task_turns' => [...$claim['workflow_task_turns'], ...$first['workflow_task_turns'], ...$last['workflow_task_turns']],
            'workflow_task_turn_inputs' => [...$first['workflow_task_turn_inputs'], ['history_sequence' => 6, 'turn_sequence' => 3]],
        ]);
        $transport = new FakeTransport([$refresh]);
        $client = new Client('https://runtime.test', transport: $transport);

        $history = $client->trackedWorkflowTaskHistory($claim, refreshPageToken: 'refresh');
        self::assertSame('refresh', $transport->requests[0]['body']['next_history_page_token']);
        self::assertSame(7, $history->lastHistorySequence);
        self::assertSame($claim['workflow_task_turn'], $history->currentTurn);
        self::assertNull($history->pendingInput);
        self::assertSame(['rollout' => 'active', 'other' => 'inactive'], $history->patchStates);
    }

    public function testSingleRowPagesCanReadTheWholeClaim(): void
    {
        $lastSequence = 132;
        $identity = ['task_id' => 'task', 'workflow_task_attempt' => 1, 'last_history_sequence' => $lastSequence];
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => null];
        $claim = $identity + [
            'lease_owner' => 'worker',
            'workflow_task_turn' => $turn,
            'history_events' => [self::event(1, 'StartAccepted')],
            'workflow_task_turns' => [$turn],
            'workflow_task_turn_inputs' => [],
            'next_history_page_token' => 'page-2',
        ];
        $pages = [];
        for ($sequence = 2; $sequence <= $lastSequence; $sequence++) {
            $pages[] = $identity + [
                'history_events' => [self::event($sequence, 'SignalReceived')],
                'workflow_task_turns' => [],
                'workflow_task_turn_inputs' => [],
                'next_history_page_token' => $sequence < $lastSequence ? 'page-'.($sequence + 1) : null,
            ];
        }

        $transport = new FakeTransport($pages);
        $history = (new Client('https://runtime.test', transport: $transport))->trackedWorkflowTaskHistory($claim);

        self::assertSame(range(1, $lastSequence), array_column($history->events, 'sequence'));
        self::assertCount($lastSequence - 1, $transport->requests);
    }

    public function testMismatchedPagesInvalidApplicationsAndRepeatedCursorsAreRefused(): void
    {
        [$claim, $prefix, $first, $last] = self::fixture();
        $cases = [
            [array_replace($first, ['task_id' => 'other']), 'changed the claim snapshot', 1],
            [array_replace($first, ['workflow_task_attempt' => 3]), 'changed the claim snapshot', 1],
            [array_replace($first, ['last_history_sequence' => 7]), 'changed the claim snapshot', 1],
            [array_replace($first, ['next_history_page_token' => 'first']), 'repeated a cursor', 1],
            [array_replace($first, ['workflow_task_turn_inputs' => [['history_sequence' => 3, 'turn_sequence' => 2]]]),
                'non-application event', 2],
        ];
        foreach ($cases as [$page, $reason, $requests]) {
            $transport = new FakeTransport([$page, $last]);
            $client = new Client('https://runtime.test', transport: $transport);
            try {
                $client->trackedWorkflowTaskHistory($claim, $prefix);
                self::fail('The client accepted an invalid tracked history.');
            } catch (UnexpectedValueException $error) {
                self::assertStringContainsString($reason, $error->getMessage());
                self::assertCount($requests, $transport->requests);
            }
        }
    }

    public function testReadOnlyContextKeepsAnUnappliedOutcomeOutOfTheOpenTurn(): void
    {
        [$claim, $prefix, $first, $last] = self::fixture();
        $events = [...$prefix, ...$claim['history_events'], ...$first['history_events'], ...$last['history_events']];
        $snapshot = array_replace($claim, [
            'workflow_task_turns' => [...$claim['workflow_task_turns'], ...$first['workflow_task_turns'], ...$last['workflow_task_turns']],
            'workflow_task_turn_inputs' => $first['workflow_task_turn_inputs'],
        ]);
        $context = new QueryContext('workflow', 'run', $events, $snapshot);

        self::assertNotNull($context->workflowTaskTurns);
        self::assertSame([$events[3]], $context->workflowTaskTurns->inputsAppliedInTurn(2));
        self::assertSame([], $context->workflowTaskTurns->inputsAppliedInTurn(3));
        self::assertNull((new QueryContext('workflow', 'run', $events, []))->workflowTaskTurns);

        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('does not reach its snapshot boundary');
        new QueryContext('workflow', 'run', array_slice($events, 0, -1), $snapshot);
    }

    public function testPortableEventsCanBeReadWithoutInventingAnApplyingTurn(): void
    {
        $events = [
            ['sequence' => 1, 'type' => 'WorkflowStarted'],
            ['sequence' => 2, 'type' => 'TimerFired'],
            ['sequence' => 3, 'type' => 'WorkflowCompleted'],
        ];
        $turns = [
            ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 1],
            ['turn_sequence' => 2, 'history_start_sequence' => 2, 'history_end_sequence' => 2],
            ['turn_sequence' => 3, 'history_start_sequence' => 2, 'history_end_sequence' => 3],
        ];
        $projection = WorkflowTaskTurnProjection::read($events, $turns, [['history_sequence' => 2, 'turn_sequence' => 3]]);

        self::assertSame([], $projection->inputsAppliedInTurn(2));
        self::assertSame([$events[1]], $projection->inputsAppliedInTurn(3));

        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('beyond its applying turn');
        WorkflowTaskTurnProjection::read($events, $turns, [['history_sequence' => 2, 'turn_sequence' => 1]]);
    }

    public function testOneSignalHasOneCanonicalApplyingEvent(): void
    {
        $events = [
            ['sequence' => 1, 'type' => 'WorkflowStarted'],
            ['sequence' => 2, 'type' => 'SignalReceived', 'payload' => ['signal_id' => 'signal']],
            ['sequence' => 3, 'type' => 'SignalApplied', 'payload' => ['signal_id' => 'signal']],
            ['sequence' => 4, 'type' => 'ConditionWaitSatisfied', 'payload' => ['workflow_signal_id' => 'signal']],
        ];
        $turns = [['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 4]];
        $input = ['history_sequence' => 3, 'turn_sequence' => 1];
        self::assertSame([$events[2]], WorkflowTaskTurnProjection::read($events, $turns, [$input])->inputsAppliedInTurn(1));

        foreach ([[[], 'has no applying turn'], [[$input, ['history_sequence' => 4, 'turn_sequence' => 1]], 'already represented']]
            as [$inputs, $reason]) {
            try {
                WorkflowTaskTurnProjection::read($events, $turns, $inputs);
                self::fail('The projection accepted a missing or duplicate signal application.');
            } catch (UnexpectedValueException $error) {
                self::assertStringContainsString($reason, $error->getMessage());
            }
        }
    }

    /** @return array{array<string, mixed>, list<array<string, mixed>>, array<string, mixed>, array<string, mixed>} */
    private static function fixture(): array
    {
        $identity = ['task_id' => 'task/id', 'workflow_task_attempt' => 2, 'last_history_sequence' => 6];
        $current = ['turn_sequence' => 3, 'history_start_sequence' => 5, 'history_end_sequence' => null];
        $claim = $identity + [
            'lease_owner' => 'worker', 'history_after_sequence' => 1,
            'workflow_task_turn' => $current,
            'workflow_task_pending_input' => ['history_sequence' => 6, 'turn_sequence' => 3],
            'staged_workflow_patch_state' => ['turn_sequence' => 3, 'states' => ['rollout' => 'active', 'other' => 'inactive']],
            'history_events' => [self::event(2, 'WorkflowStarted')],
            'workflow_task_turns' => [['turn_sequence' => 1, 'history_start_sequence' => 2, 'history_end_sequence' => 3]],
            'workflow_task_turn_inputs' => [],
            'next_history_page_token' => 'first',
        ];
        $first = $identity + [
            'history_events' => [self::event(3, 'TimerScheduled'), self::event(4, 'TimerFired')],
            'workflow_task_turns' => [['turn_sequence' => 2, 'history_start_sequence' => 3, 'history_end_sequence' => 5]],
            'workflow_task_turn_inputs' => [['history_sequence' => 4, 'turn_sequence' => 2]],
            'next_history_page_token' => 'second',
        ];
        $last = $identity + [
            'history_events' => [self::event(5, 'ActivityScheduled'), self::event(6, 'ActivityCompleted')],
            'workflow_task_turns' => [$current], 'workflow_task_turn_inputs' => [], 'next_history_page_token' => null,
        ];

        return [$claim, [self::event(1, 'StartAccepted')], $first, $last];
    }

    /** @return array<string, mixed> */
    private static function event(int $sequence, string $type): array
    {
        return ['sequence' => $sequence, 'event_type' => $type, 'payload' => []];
    }
}
