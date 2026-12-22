<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\CancelledScopeStepScenario;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A step after a scope's cancellation reached the workflow: https://github.com/durable-workflow/.github/issues/916 */
final class CancelledScopeStepTest extends TestCase
{
    /** @return iterable<string, array{callable(WorkflowContext): mixed, list<string>}> a step and what it sends when it's shielded */
    public static function steps(): iterable
    {
        yield 'activity' => [static fn (WorkflowContext $c): mixed => $c->activity('mark', ['more']), ['schedule_activity']];
        yield 'timer' => [static fn (WorkflowContext $c): mixed => $c->sleep(60), ['start_timer']];
        yield 'child workflow' => [static fn (WorkflowContext $c): mixed => $c->childWorkflow('child', []), ['start_child_workflow']];
        yield 'condition wait' => [static fn (WorkflowContext $c): mixed => $c->waitCondition(static fn (): bool => false, 'never', 60), ['open_condition_wait']];
        yield 'group' => [static fn (WorkflowContext $c): mixed => $c->all([$c->deferActivity('mark', ['a']), $c->deferActivity('mark', ['b'])]),
            ['schedule_activity', 'schedule_activity']];
        yield 'selection' => [static fn (WorkflowContext $c): mixed => $c->select(['work' => $c->deferActivity('mark', ['a']), 'time' => $c->deferTimer(60)]),
            ['schedule_activity', 'start_timer']];
        yield 'scope' => [static fn (WorkflowContext $c): mixed => $c->cancellationScope(static fn (): mixed => null), []];
    }

    /** @param callable(WorkflowContext): mixed $step */
    #[DataProvider('steps')]
    public function testWithoutAShieldItEndsWithTheCancellation(callable $step): void
    {
        $seen = null;
        $result = $this->afterTheCancellation(static function (WorkflowContext $context, WorkflowCancelled $first) use ($step, &$seen): void {
            try {
                $step($context);
            } catch (WorkflowCancelled $again) {
                $seen = [$first->context?->requestId, $again->context?->requestId];
            }
        });

        self::assertNotNull($seen);
        self::assertSame($seen[0], $seen[1]);
        self::assertSame(['after'], array_column($result->commands, 'activity_type'), 'Only the step after the scope is sent.');
    }

    /**
     * @param callable(WorkflowContext): mixed $step
     * @param list<string> $sent
     */
    #[DataProvider('steps')]
    public function testInAShieldItBelongsToTheRun(callable $step, array $sent): void
    {
        $result = $this->afterTheCancellation(static fn (WorkflowContext $context): mixed => $context->cancellationShield(static fn (): mixed => $step($context)));

        self::assertSame($sent, array_column($result->commands, 'type'));
        self::assertSame([], array_column($result->commands, 'cancellation_scope_id'));
        self::assertSame([], array_column($result->commands, 'cancellation_cleanup'));
        self::assertSame($sent === [] ? 'root' : null, $result->cancellationScopeOpening?->parentScopeId);
    }

    public function testASagaCompensates(): void
    {
        $fixture = self::fixture();
        $commands = CancelledScopeStepScenario::replay(CancelledScopeStepScenario::saga(...), $fixture['history'], [], $fixture['workflow']['task'])->commands;

        self::assertSame(['schedule_activity'], array_column($commands, 'type'));
        self::assertArrayNotHasKey('cancellation_scope_id', $commands[0]);
    }

    public function testALoopThatIgnoresTheCancellationEndsTheTask(): void
    {
        $count = 0;
        $this->expectException(WorkflowClaimAborted::class);
        $this->expectExceptionMessage('cancelled_scope_step_limit');
        try {
            $this->afterTheCancellation(static function (WorkflowContext $context) use (&$count): void {
                while (++$count < 5000) {
                    try {
                        $context->activity('mark', ['again']);
                    } catch (WorkflowCancelled) {
                    }
                }
            });
        } finally {
            self::assertSame(1001, $count);
        }
    }

    /** @param callable(WorkflowContext, WorkflowCancelled): mixed $then */
    private function afterTheCancellation(callable $then): ReplayResult
    {
        $fixture = self::fixture();

        return CancelledScopeStepScenario::replay(static function (WorkflowContext $context) use ($then): void {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $then): void {
                $context->activity('mark', ['book']);
                $scope->cancel('own');
                try {
                    $context->sleep(300);
                } catch (WorkflowCancelled $cancelled) {
                    $then($context, $cancelled);
                }
            });
            $context->activity('after');
        }, $fixture['history'], [], $fixture['workflow']['task']);
    }

    /** @return array{history: list<array<string, mixed>>, workflow: array{task: array<string, mixed>}} */
    private static function fixture(): array
    {
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/replay-regressions/php-cancelled-scope-saga.json'), true, flags: JSON_THROW_ON_ERROR);
    }
}
