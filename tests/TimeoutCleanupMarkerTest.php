<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested;
use DurableWorkflow\Tests\Support\ScopeExitDelivery;
use DurableWorkflow\Worker\CancellationContext;
use DurableWorkflow\Worker\CancellationHistory;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ScopedCancellationContext;
use DurableWorkflow\Worker\TimeoutCleanup;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Which errors of a workflow say that its cleanup finished: the interruption of its own run, and no other
 * (server#1201, server#2195, durable-workflow/.github#985).
 */
final class TimeoutCleanupMarkerTest extends TestCase
{
    /** @param ?string $cause what interrupted the run */
    #[DataProvider('causes')]
    public function testTheInterruptionOfTheRunIsMarked(?string $cause, string $marker): void
    {
        $run = self::request($cause);
        $atTheRun = self::delivered($run);
        $inAScope = self::delivered(self::passedOn($run));
        $deeper = self::delivered(self::passedOn($run, 'scope-1', 'scope-2'));

        foreach ([$atTheRun, $inAScope, $deeper] as $interruption) {
            self::assertSame(['interruption' => $marker], self::marker($interruption, $run));
        }
    }

    /** @return iterable<string, array{?string, string}> */
    public static function causes(): iterable
    {
        yield 'a cancellation' => [null, 'cancellation'];
        yield 'a cancellation that names its cause' => ['cancellation', 'cancellation'];
        yield 'the time limit' => ['timeout', 'timeout_cleanup'];
    }

    #[DataProvider('causes')]
    public function testAnyOtherErrorIsNotMarked(?string $cause): void
    {
        $run = self::request($cause);
        $context = CancellationContext::fromArray($run);
        foreach ([
            'a scope that the workflow cancelled itself' => self::delivered(self::ownScope()),
            'its own error' => new WorkflowCancelled('Refund failed.'),
            'its own error with a copied context' => WorkflowCancelled::forContext('request-1', $context),
            'its own error with the context of a scope' => WorkflowCancelled::forContext('request-scope-1', self::passedOn($run)),
            'another request' => TimeoutCleanup::delivered(WorkflowCancelled::forContext('request-9', $context)),
            'an error that wraps the interruption' => new \RuntimeException('wrapped', previous: self::delivered($run)),
        ] as $case => $failure) {
            self::assertNull(self::marker($failure, $run), $case);
        }
    }

    /** The parent was cancelled or reached its time limit, and cancelled this child. */
    #[DataProvider('causes')]
    public function testAChildIsCancelledWhateverInterruptedItsParent(?string $cause): void
    {
        $child = self::request($cause);
        unset($child['cause']);
        $child['request_id'] = 'request-2';
        $child['parent_request_id'] = 'request-1';
        $child['lineage'][] = ['request_id' => 'request-2', 'workflow_instance_id' => 'child-1', 'workflow_run_id' => 'child-run-1'];

        foreach ([self::delivered($child), self::delivered(self::passedOn($child))] as $interruption) {
            self::assertSame(WorkflowCancelled::class, $interruption::class);
            self::assertSame(['interruption' => 'cancellation'], self::marker($interruption, $child, 'child-run-1'));
        }
    }

    public function testAnInterruptionOfAnotherRunIsNotMarked(): void
    {
        self::assertNull(TimeoutCleanup::marker(self::delivered(self::request(null)), 'run-1', CancellationHistory::fromEvents([])), 'nobody cancelled the run');
        $run = self::request('timeout');
        self::assertNull(TimeoutCleanup::marker(self::delivered($run), 'another-run', self::history($run)));
        self::assertNull(TimeoutCleanup::marker(self::delivered($run), null, self::history($run)));
    }

    public function testTheTimeLimitHasItsOwnClassAlsoInAScope(): void
    {
        $limit = self::request('timeout');
        foreach ([$limit, self::passedOn($limit)] as $context) {
            $interruption = self::delivered($context);
            self::assertInstanceOf(WorkflowTimeoutCleanupRequested::class, $interruption);
            self::assertTrue($interruption->context?->isTimeout());
        }
        self::assertSame(WorkflowCancelled::class, self::delivered(self::passedOn(self::request(null)))::class);
        self::assertSame(WorkflowCancelled::class, self::delivered(self::ownScope())::class);
    }

    /**
     * The run was recorded with PHP SDK 3.70.0 on Server 3.77.1. That release raised a plain WorkflowCancelled in the scope, so this cleanup
     * never ran.
     */
    public function testACatchOfTheTimeLimitAroundAScopeRuns(): void
    {
        $recorded = json_decode((string) file_get_contents(__DIR__.'/fixtures/timeout-cleanup/scope-sdk-3.70.0.json'), true, flags: JSON_THROW_ON_ERROR);
        $history = array_map(static fn (array $event): array => ['event_type' => $event['type'], 'namespace' => 'default', ...$event], $recorded['history']);
        self::assertSame('WorkflowTimedOut', array_pop($history)['event_type']);

        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): void {
            try {
                $context->cancellationScope(static fn (): mixed => $context->sleep(60));
            } catch (WorkflowTimeoutCleanupRequested $limit) {
                $context->activity('release');
                throw $limit;
            }
        }, ScopeExitDelivery::in($history), [], 'queue', ['workflow_id' => $recorded['workflow_id'], 'run_id' => $recorded['run_id']]);

        self::assertSame(['schedule_activity'], array_column($result->commands, 'type'));
    }

    /** @param array<string, mixed> $run */
    private static function marker(\Throwable $failure, array $run, string $runId = 'run-1'): ?array
    {
        return TimeoutCleanup::marker($failure, $runId, self::history($run, $runId));
    }

    /** @param array<string, mixed>|ScopedCancellationContext $context */
    private static function delivered(array|ScopedCancellationContext $context): WorkflowCancelled
    {
        $context = is_array($context) ? CancellationContext::fromArray($context) : $context;

        return TimeoutCleanup::delivered(WorkflowCancelled::forContext($context->requestId, $context));
    }

    /** @param array<string, mixed> $run */
    private static function history(array $run, string $runId = 'run-1'): CancellationHistory
    {
        return CancellationHistory::fromEvents([['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => '2026-11-13T00:01:00.000000Z',
            'payload' => ['workflow_command_id' => $run['request_id'], 'workflow_run_id' => $runId,
                'cleanup_deadline_at' => '2026-11-13T00:01:10.000000Z', 'cancellation' => $run]]], $runId);
    }

    /**
     * What a scope gets when the request of the run reaches it, as the Server writes it.
     *
     * @param array<string, mixed> $run
     */
    private static function passedOn(array $run, string ...$scopes): ScopedCancellationContext
    {
        $context = ScopedCancellationContext::fromRunContext(CancellationContext::fromArray($run))->toArray();
        $last = $context['lineage'][count($context['lineage']) - 1];
        foreach ($scopes ?: ['scope-1'] as $scope) {
            $context['lineage'][] = [...$last, 'request_id' => "request-{$scope}", 'scope_id' => $scope];
        }

        return ScopedCancellationContext::fromArray($context);
    }

    private static function ownScope(): ScopedCancellationContext
    {
        $entry = ['request_id' => 'request-3', 'workflow_instance_id' => 'workflow-1', 'workflow_run_id' => 'run-1'];

        return ScopedCancellationContext::fromArray(['schema' => ScopedCancellationContext::SCHEMA,
            'root_context' => [...self::request(null), 'request_id' => 'request-3', 'root_request_id' => 'request-3',
                'requester' => ['type' => 'workflow', 'id' => 'workflow-1'], 'source' => 'workflow', 'lineage' => [$entry]],
            'lineage' => [[...$entry, 'scope_id' => 'scope-3', 'cleanup_deadline_at' => '2026-11-13T00:01:10.000000Z']]]);
    }

    /** @return array<string, mixed> the request of a run */
    private static function request(?string $cause): array
    {
        return ['schema' => 'durable-workflow.cancellation-context/v1', 'request_id' => 'request-1',
            'root_request_id' => 'request-1', 'root_workflow_instance_id' => 'workflow-1', 'root_workflow_run_id' => 'run-1',
            'parent_request_id' => null, 'reason' => 'work deadline passed',
            'requester' => ['type' => 'system', 'id' => 'timeout_cleanup'], 'source' => 'system',
            'requested_at' => '2026-11-13T00:01:00.000000Z', 'cleanup_deadline_at' => '2026-11-13T00:01:10.000000Z',
            'lineage' => [['request_id' => 'request-1', 'workflow_instance_id' => 'workflow-1', 'workflow_run_id' => 'run-1']],
            ...($cause === null ? [] : ['cause' => $cause])];
    }
}
