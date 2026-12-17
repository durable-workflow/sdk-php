<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * Condition waits that join a cancellation scope on Native 3.63.0 and later
 * (sdk-php#729, durable-workflow/server#1808). PHP workflows wait on signals
 * through condition waits over `signals()`, so a scoped "signal wait" is a
 * condition wait whose predicate reads a signal.
 */
final class NativeCancellationScopeWaitScenario
{
    public const WORKFLOW = 'golden.native-scope-wait';

    public const STOP_UPDATE = 'stop';

    public const SIGNAL = 'go';

    public const CHILD = 'golden.native-scope-wait-child';

    /**
     * Each cancellation the workflow caught after its scope, with the remaining budget it read.
     *
     * @var list<array{cancellation: WorkflowCancelled, remaining: ?float}>
     */
    public static array $observed = [];

    /**
     * Replay a Native 3.63 history of this workflow as a Worker on that Server does.
     *
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(array $history, array $input, array $task): array
    {
        if (!is_string($task['workflow_id'] ?? null) || !is_string($task['run_id'] ?? null)) {
            throw new RuntimeException('A Native scope fixture names its recorded workflow_id and run_id in workflow.task.');
        }

        return NativeCancellationScopeScenario::replayWith(self::workflow(...), CancellationScopeCapability::version1WithWaits(),
            $history, $input, $task);
    }

    /**
     * The modes:
     * - `signal`: an untimed scoped wait for `go`, cancelled by the `stop` update;
     *   a later `go` reaches the next wait, outside the scope.
     * - `condition`: the same wait with a timeout, which the fence cancels.
     * - `resolved`: `go` satisfies the scoped wait first; the scope then cancels
     *   itself and the cancellation reaches its timer.
     * - `kept`: the scoped wait needs two `go` signals; one arrives while the
     *   `stop` update's task is open, before the fence.
     * - `handle`: a child wins a scoped selection against the wait; the scope
     *   cancels itself and the wait's handle is the delivery boundary.
     * - `timer`: as `handle`, but the delivery lands at a scoped timer first,
     *   and the fenced wait's handle raises the same cancellation afterwards.
     *
     * @return list<string>
     */
    public static function workflow(WorkflowContext $context, string $mode): array
    {
        $events = [];
        $count = static fn (): int => count($context->signals(self::SIGNAL));
        try {
            $events[] = $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$events, $mode, $count): string {
                $events[] = 'scope opened';
                $needed = $mode === 'kept' ? 2 : 1;
                $timeout = $mode === 'signal' ? null : 3600;
                if ($mode === 'handle' || $mode === 'timer') {
                    $selection = $context->select([
                        'child' => $context->deferChildWorkflow(self::CHILD),
                        'wait' => $context->deferCondition(static fn (): bool => $count() >= $needed, 'scoped-go', $timeout),
                    ]);
                    $events[] = 'winner '.$selection->key;
                    $scope->cancel('the child won');
                    if ($mode === 'timer') {
                        try {
                            $context->sleep(3600);
                        } catch (WorkflowCancelled $cancelled) {
                            $events[] = 'timer: '.$cancelled->getMessage();
                        }
                    }
                    $selection->handles['wait']->await();

                    return 'not cancelled';
                }
                $satisfied = $context->waitCondition(static fn (): bool => $count() >= $needed, 'scoped-go', $timeout);
                $events[] = 'scoped wait '.($satisfied ? 'satisfied' : 'timed out').' with '.$count();
                if ($mode === 'resolved') {
                    $scope->cancel('the wait resolved first');
                    $context->sleep(3600);
                }

                return 'not cancelled';
            });
        } catch (WorkflowCancelled $cancelled) {
            $events[] = 'cancelled: '.$cancelled->getMessage();
            self::$observed[] = ['cancellation' => $cancelled, 'remaining' => $cancelled->context?->remaining()];
        }
        $after = $mode === 'kept' ? 2 : 1;
        $context->waitCondition(static fn (): bool => $count() >= $after, 'after-go');
        $events[] = 'after the scope with '.$count();

        return $events;
    }

    /** The update: cancel the scope of the wait the run is blocked on, and name it. */
    public static function stop(QueryContext $context): string
    {
        $scopeId = $context->cancellationScopeId();
        if ($scopeId === null) {
            throw new RuntimeException('The run is not waiting inside a scope.');
        }
        $context->requestScopeCancellation($scopeId, 'the stop update arrived', 30);

        return $scopeId;
    }
}
