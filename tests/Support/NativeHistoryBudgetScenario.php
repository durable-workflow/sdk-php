<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * The workflows of sdk-php#754's connected checks and the replay fixtures cut from them.
 *
 * - {@see self::BUDGET}: a loop that reads the history budget at each iteration and continues as new
 *   when Native recommends it. The successor returns every reading, its own included.
 * - {@see self::CLEANUP}: a run that waits an hour. Timeout cleanup interrupts the wait, and the run
 *   releases what it holds in a shielded activity.
 * - {@see self::PARENT}: starts {@see self::CLEANUP} as a child with its own timeout cleanup allowance,
 *   written as durations, and returns how the child ended.
 */
final class NativeHistoryBudgetScenario
{
    public const BUDGET = 'golden.native-history-budget';

    public const CLEANUP = 'golden.native-timeout-cleanup';

    public const PARENT = 'golden.native-child-timeout-cleanup';

    public const RELEASE = 'timeout-cleanup.release';

    /**
     * Replay a Native 3.70.1 history of one of these workflows as a Worker on that Server does.
     *
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(string $workflowType, array $history, array $input, array $task): array
    {
        if (!is_string($task['workflow_id'] ?? null) || !is_string($task['run_id'] ?? null)) {
            throw new RuntimeException('A Native history budget fixture names its recorded workflow_id and run_id in workflow.task.');
        }
        $workflow = match ($workflowType) {
            self::BUDGET => self::budget(...),
            self::CLEANUP => self::cleanup(...),
            self::PARENT => self::parent(...),
            default => throw new RuntimeException("Unknown history budget scenario workflow [{$workflowType}]."),
        };
        $codec = new AvroPayloadCodec();
        $result = (new Replayer($codec))->replay($workflow, $history, $input, 'regression-corpus', $task);
        $commands = [];
        foreach ($result->commands as $command) {
            foreach (['result', 'arguments'] as $field) {
                if (is_array($command[$field] ?? null) && isset($command[$field]['codec'], $command[$field]['blob'])) {
                    $command[$field] = $codec->decodeEnvelope($command[$field]);
                } elseif ($command['type'] === 'record_side_effect' && $field === 'result' && is_string($command[$field])) {
                    $command[$field] = $codec->decode($command[$field]);
                }
            }
            $commands[] = $command;
        }

        return $commands;
    }

    /**
     * @param list<array{event_count: int, pressure: ?string, recommended: bool, dimensions: list<string>}> $carried
     * @return list<array{event_count: int, pressure: ?string, recommended: bool, dimensions: list<string>}>
     */
    public static function budget(WorkflowContext $context, array $carried = []): array
    {
        $readings = $carried;
        while (true) {
            $budget = $context->historyBudget();
            $readings[] = ['event_count' => $budget->eventCount, 'pressure' => $budget->pressure,
                'recommended' => $budget->continueAsNewRecommended, 'dimensions' => $budget->pressureDimensions];
            if ($carried !== []) {
                return $readings;
            }
            if ($budget->continueAsNewRecommended) {
                $context->continueAsNew([$readings]);
            }
            $context->sleep(1);
        }
    }

    public static function cleanup(WorkflowContext $context): string
    {
        try {
            $context->sleep(3600);

            return 'woke';
        } catch (WorkflowTimeoutCleanupRequested $timeout) {
            $released = $context->cancellationShield(static fn (): mixed => $context->activity(self::RELEASE,
                [$timeout->context?->isTimeout() === true], ['start_to_close_timeout' => 10]));

            return 'cleaned up: '.(is_string($released) ? $released : '');
        }
    }

    public static function parent(WorkflowContext $context, string $queue): string
    {
        try {
            return 'child returned '.(string) $context->childWorkflow(self::CLEANUP, [], ['queue' => $queue,
                'execution_timeout_seconds' => '30 seconds', 'timeout_cleanup_seconds' => '20 seconds']);
        } catch (ChildWorkflowFailed $failed) {
            return 'child ended: '.$failed->getMessage();
        }
    }
}
