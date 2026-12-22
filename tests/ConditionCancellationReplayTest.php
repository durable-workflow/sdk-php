<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\HeldConditionWorkflows;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A condition wait in a run with a cancellation scope that a signal closed and the SDK opened again
 * (sdk-php#776), and a cancellation at the call after a wait that already held (sdk-php#771).
 */
final class ConditionCancellationReplayTest extends TestCase
{
    /** The result names the call that raised the cancellation, then the activity that ran afterwards. */
    private const RESULTS = [
        'key' => ['done', 'after'],
        'no-key' => ['done', 'after'],
        'timeout' => ['done', 'after'],
        'two-waits' => ['done', 'after'],
        'before-scope' => [true, 'work'],
        'after-scope' => ['work', true],
        'cancel-next-wait' => ['second cancelled', 'after'],
        'cancel-next-timer' => ['second cancelled', 'after'],
        'cancel-update' => ['wait cancelled', 'after'],
        'cancel-run' => ['wait cancelled', 'cleanup'],
        'cancel-run-own-keys' => ['next cancelled', 'cleanup'],
        'cancel-run-same-key' => ['next cancelled', 'cleanup'],
        'cancel-run-no-key' => ['next cancelled', 'cleanup'],
        'cancel-run-timer' => ['next cancelled', 'cleanup'],
        'cancel-scope-own-keys' => ['next cancelled', 'after'],
        'cancel-scope-same-key' => ['next cancelled', 'after'],
        'cancel-scope-no-key' => ['next cancelled', 'after'],
        'cancel-scope-timer' => ['next cancelled', 'after'],
    ];

    /** @return iterable<string, array{string, string, ?int, list<array<string, mixed>>}> */
    public static function recordedRuns(): iterable
    {
        foreach (glob(__DIR__.'/fixtures/condition-cancellation/*.json') ?: [] as $path) {
            $fixture = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
            foreach ($fixture['runs'] as $type => $run) {
                yield basename($path, '.json').' '.$type => [$type, $run['run_id'], $run['events_before_upgrade'], $run['history']];
            }
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('recordedRuns')]
    public function testRecordedRunsReplayToTheirResult(string $type, string $runId, ?int $upgradedAt, array $history): void
    {
        self::assertContains(array_pop($history)['event_type'], ['WorkflowCompleted', 'WorkflowCancelled']);
        $result = $this->replay(self::workflows()[$type], $history, $type, $runId);

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame(self::RESULTS[$type], (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
        if ($upgradedAt !== null) {
            // The history 3.63.1 could not replay any further.
            $result = $this->replay(self::workflows()[$type], array_slice($history, 0, $upgradedAt), $type, $runId);
            self::assertNotContains('complete_workflow', array_column($result->commands, 'type'));
        }
    }

    public function testEveryWorkflowIsRecorded(): void
    {
        $recorded = [];
        foreach (self::recordedRuns() as $name => $_) {
            [$file, $type] = explode(' ', $name);
            $recorded[$file][] = $type;
        }
        self::assertSame(array_keys(self::RESULTS), array_keys(self::workflows()));
        self::assertSame(array_keys(self::RESULTS), $recorded['sdk-3.63.2']);
        self::assertSame(['key', 'no-key', 'timeout', 'cancel-next-wait', 'cancel-next-timer', 'cancel-update',
            'cancel-scope-own-keys', 'cancel-scope-same-key', 'cancel-scope-no-key'], $recorded['sdk-3.63.1-upgraded']);
    }

    /** @return iterable<string, array{?string, ?string, int}> */
    public static function secondOpenings(): iterable
    {
        yield 'the same call opened again' => ['php:condition-wait:0', 'php:condition-wait:0', 1];
        yield 'two calls' => ['php:condition-wait:0', 'php:condition-wait:1', 2];
        // Older workers recorded no occurrence. Their second opening stays the second call's.
        yield 'two calls without an occurrence' => [null, null, 2];
    }

    #[DataProvider('secondOpenings')]
    public function testASecondOpeningBelongsToItsRecordedCall(?string $first, ?string $second, int $expected): void
    {
        $calls = 0;
        $workflow = static function (WorkflowContext $context) use (&$calls): void {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$calls): void {
                foreach ([1, 2] as $call) {
                    $calls = $call;
                    $context->waitCondition(static fn (): bool => false, 'ready');
                }
            });
        };
        $history = [
            self::event(1, 'CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-1',
                'sequence' => 1, 'scope_id' => 'scope-a', 'parent_scope_id' => 'root', 'shield_parent' => false]),
            self::wait(2, 'ConditionWaitOpened', 2, 'wait-a', $first),
            self::wait(3, 'ConditionWaitSatisfied', 2, 'wait-a', $first),
            self::wait(4, 'ConditionWaitOpened', 3, 'wait-b', $second),
        ];
        $result = $this->replay($workflow, $history, 'wait', 'run-1');

        self::assertSame($expected, $calls);
        self::assertNotContains('complete_workflow', array_column($result->commands, 'type'));
    }

    /** @return array<string, Closure(WorkflowContext): mixed> */
    private static function workflows(): array
    {
        return [...HeldConditionWorkflows::reopened(), ...HeldConditionWorkflows::cancelled()];
    }

    /** @return array<string, mixed> */
    private static function wait(int $id, string $type, int $sequence, string $waitId, ?string $occurrence): array
    {
        return self::event($id, $type, array_filter([
            'sequence' => $sequence, 'condition_wait_id' => $waitId, 'condition_key' => 'ready', 'condition_wait_occurrence_id' => $occurrence,
            'cancellation_scope_id' => $type === 'ConditionWaitOpened' ? 'scope-a' : null,
        ], static fn (mixed $value): bool => $value !== null));
    }

    /** @param array<string, mixed> $payload
     *  @return array<string, mixed>
     */
    private static function event(int $id, string $type, array $payload): array
    {
        return ['id' => "event-{$id}", 'sequence' => $id, 'namespace' => 'production', 'event_type' => $type,
            'recorded_at' => sprintf('2026-12-22T00:00:%02dZ', $id), 'payload' => $payload];
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(Closure $workflow, array $history, string $type, string $runId): ReplayResult
    {
        $replayer = new Replayer(new AvroPayloadCodec());
        $replayer->useConditionOccurrenceDeadline(true);

        return $replayer->replay($workflow, $history, [], 'waits', [
            'workflow_id' => $type, 'workflow_type' => $type, 'run_id' => $runId,
            'condition_wait_resolution_clock_authoring' => true,
        ], allowCancellationScopeAuthoring: true, replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true,
            cancellationScopes: CancellationScopeCapability::version1WithWaits());
    }
}
