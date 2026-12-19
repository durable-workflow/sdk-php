<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * Activities with the Abandon policy in a cancellation scope, on Native 3.67.0 and
 * later (sdk-php#741, durable-workflow/server#1808). The scope's delivery leaves an
 * abandoned activity running. Awaiting it returns its outcome when history records
 * that outcome before CancellationScopeDelivered, and raises the scope's cancellation
 * otherwise.
 */
final class NativeScopedAbandonScenario
{
    public const WORKFLOW = 'golden.native-scope-abandon';

    public const ACTIVITY = 'scope.abandoned';

    public const AFTER = 'scope.after';

    public const STOP_UPDATE = 'stop';

    public const SIGNAL = 'finish';

    /**
     * Replay a Native 3.67.0 history of this workflow as a Worker on that Server does.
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

        return NativeCancellationScopeScenario::replayWith(self::workflow(...), CancellationScopeCapability::version1WithAbandon(),
            $history, $input, $task);
    }

    /**
     * The scope awaits a slow activity until the `stop` update cancels the scope. The modes:
     * - `before`: an Abandon activity that completes between the delivery's preparation
     *   and the delivery itself. The await returns its result, and the scope returns it.
     * - `before-next`: as `before`, but the scope then starts a timer. The timer's call
     *   raises the scope's cancellation, and nothing is scheduled.
     * - `after`: an Abandon activity that completes after the delivery, while the run
     *   waits for `finish`. The await raises the scope's cancellation; the late result
     *   changes nothing.
     * - `open`: as `after`, but the run returns while the activity still runs.
     * - `before-try-cancel`: a TryCancel activity that completes after the update's
     *   request and before the delivery is prepared. The await raises the cancellation.
     *
     * @return list<string>
     */
    public static function workflow(WorkflowContext $context, string $mode): array
    {
        $events = [];
        try {
            $events[] = $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$events, $mode): string {
                $events[] = 'scope opened';
                $result = $context->activity(self::ACTIVITY, [$mode], [
                    'cancellation_policy' => $mode === 'before-try-cancel' ? 'try_cancel' : 'abandon',
                    'schedule_to_close_timeout' => 120,
                    'retry_policy' => ['max_attempts' => 1],
                ]);
                if ($mode === 'before-next') {
                    $events[] = 'returned '.$result;
                    $context->sleep(1);
                }

                return 'returned '.$result;
            });
        } catch (WorkflowCancelled $cancelled) {
            $events[] = 'cancelled: '.$cancelled->getMessage();
        }
        if ($mode === 'open') {
            return $events;
        }
        if ($mode === 'after') {
            $context->waitCondition(static fn (): bool => $context->signals(self::SIGNAL) !== [], 'finish');
            $events[] = 'finished';
        }
        $events[] = $context->activity(self::AFTER);

        return $events;
    }
}
