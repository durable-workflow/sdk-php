<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use LogicException;
use PHPUnit\Framework\TestCase;

/**
 * sdk-php#704: an update handler may request the cancellation of a scope the
 * run opened, in the completion that carries its complete_update. Queries
 * stay read-only, and replay leaves the update's request out of the body.
 */
final class UpdateScopeCancellationTest extends TestCase
{
    private const RUN = 'run-704';

    public function testQueryHandlersStayReadOnly(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('Query handlers are read-only');

        $this->context(self::scopedHistory())->requestScopeCancellation('scope-a');
    }

    public function testAnUpdateNeedsAServerThatAdvertisesScopes(): void
    {
        $context = $this->context(self::scopedHistory());
        $context->allowScopeRequests(false);

        $this->expectException(WorkflowClaimAborted::class);
        $this->expectExceptionMessage('cancellation_scope_execution_not_supported');
        $context->requestScopeCancellation('scope-a');
    }

    public function testAnUpdateCancelsOnlyAScopeThisRunOpened(): void
    {
        $context = $this->context(self::scopedHistory());
        $context->allowScopeRequests(true);
        try {
            $context->requestScopeCancellation('scope-elsewhere');
            self::fail('A scope this run did not open cannot be cancelled.');
        } catch (LogicException $refused) {
            self::assertStringContainsString('scope-elsewhere is not one', $refused->getMessage());
        }
        self::assertSame([], $context->scopeRequests());

        $context->requestScopeCancellation('scope-a', 'stop', 30);
        $requests = $context->scopeRequests();
        self::assertCount(1, $requests);
        self::assertSame(
            ['type' => 'request_scope_cancellation', 'scope_id' => 'scope-a', 'reason' => 'stop', 'cleanup_timeout_seconds' => 30],
            $requests[0]->toWire(new AvroPayloadCodec(), 'queue'),
        );
    }

    public function testTheWaitedOnScopeIsTheLatestOpenOperations(): void
    {
        self::assertSame('scope-a', $this->context(self::scopedHistory())->cancellationScopeId());

        $closed = [...self::scopedHistory(), self::event(5, 'ActivityCompleted', ['sequence' => 2, 'cancellation_scope_id' => 'scope-a'])];
        self::assertNull($this->context($closed)->cancellationScopeId(), 'Nothing is open once the activity closes.');

        $root = [...$closed, self::event(6, 'TimerScheduled', ['sequence' => 3, 'delay_seconds' => 60])];
        self::assertNull($this->context($root)->cancellationScopeId(), 'A root wait runs outside every scope.');
    }

    public function testReplayLeavesOutOnlyTheRequestsAnUpdateMade(): void
    {
        $history = [
            ...self::scopedHistory(),
            self::event(5, 'ScopeCancellationRequested', ['sequence' => 3, 'scope_id' => 'scope-a'], 'task-body'),
            self::event(6, 'ScopeCancellationRequested', ['sequence' => 4, 'scope_id' => 'scope-a'], 'task-update'),
            self::event(7, 'UpdateApplied', ['sequence' => 5, 'update_id' => 'update-1'], 'task-update'),
            self::event(8, 'UpdateCompleted', ['sequence' => 5, 'update_id' => 'update-1'], 'task-update'),
        ];

        self::assertSame([4 => true], Replayer::updateScopeRequestSequences($history));
        $untracked = array_map(static fn (array $event): array => [...$event, 'workflow_task_id' => null], $history);
        self::assertSame([], Replayer::updateScopeRequestSequences($untracked),
            'Without the workflow task the request reads as the body\'s.');
    }

    /** @param list<array<string, mixed>> $history */
    private function context(array $history): QueryContext
    {
        return new QueryContext('workflow-704', self::RUN, $history, ['workflow_id' => 'workflow-704', 'run_id' => self::RUN]);
    }

    /** @return list<array<string, mixed>> */
    private static function scopedHistory(): array
    {
        return [
            self::event(1, 'WorkflowStarted', []),
            self::event(2, 'CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1',
                'workflow_run_id' => self::RUN, 'sequence' => 1, 'scope_id' => 'scope-a',
                'parent_scope_id' => 'root', 'shield_parent' => false]),
            self::event(3, 'ActivityScheduled', ['sequence' => 2, 'cancellation_scope_id' => 'scope-a']),
            self::event(4, 'ActivityStarted', ['sequence' => 2, 'cancellation_scope_id' => 'scope-a']),
        ];
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload, ?string $task = null): array
    {
        return ['id' => 'event-'.$sequence, 'sequence' => $sequence, 'event_type' => $type, 'namespace' => 'default',
            'payload' => $payload, 'workflow_task_id' => $task];
    }
}
