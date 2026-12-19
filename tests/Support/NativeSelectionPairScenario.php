<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\DeferredWorkflowOperation;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * The selection pairs Native 3.67.0 added (sdk-php#741, durable-workflow/server#1808):
 * a child or an all() group of children with a timer, and a timer with a condition.
 * PHP sends any selection shape and leaves the pair check to the Server, so these
 * run through the ordinary select().
 */
final class NativeSelectionPairScenario
{
    public const WORKFLOW = 'golden.native-selection-pair';

    public const CHILD = 'golden.native-selection-pair-child';

    public const SIGNAL = 'go';

    /** The modes a Server with receipt-ordered condition authoring runs. */
    public const ORDERED_MODES = ['ordered-timer-beats-condition', 'ordered-condition-beats-timer'];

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
            throw new RuntimeException('A Native selection pair fixture names its recorded workflow_id and run_id in workflow.task.');
        }
        $codec = new AvroPayloadCodec();
        $result = (new Replayer($codec))->replay(self::workflow(...), $history, $input, 'regression-corpus', $task);
        $commands = [];
        foreach ($result->commands as $command) {
            if (is_array($command['result'] ?? null) && isset($command['result']['codec'], $command['result']['blob'])) {
                $command['result'] = $codec->decodeEnvelope($command['result']);
            }
            unset($command['arguments']);
            $commands[] = $command;
        }

        return $commands;
    }

    /**
     * The modes:
     * - `child-beats-timer`: a child that returns at once wins against an hour's timer,
     *   which is cancelled as the loser.
     * - `timer-beats-child`: a one-second timer wins against a child that sleeps three
     *   seconds; the losing child keeps running and its handle returns its result.
     * - `group-beats-timer`: an all() group of two children wins against an hour's timer,
     *   which is cancelled at the selection's third position.
     * - `timer-beats-condition`: a one-second timer wins against a wait for `go`.
     * - `condition-beats-timer`: `go` satisfies the wait before an hour's timer, which is
     *   cancelled.
     * - `ordered-timer-beats-condition`: as `timer-beats-condition`, with a receipt-ordered
     *   condition (an hour's timeout): the timer's fire is a SelectionCandidateReady, and the wait, unsatisfied,
     *   names it as the competing resolution.
     * - `ordered-condition-beats-timer`: a receipt-ordered wait for `go` against a five-second
     *   timer, with `go` received before the fire and no worker running until after it. The
     *   fire is only a candidate, and the wait is satisfied by the earlier signal.
     *
     * @return list<string>
     */
    public static function workflow(WorkflowContext $context, string $mode): array
    {
        // PHP authors a receipt-ordered condition only for a timed wait, under Native's occurrence deadline.
        $wait = static fn (): DeferredWorkflowOperation => $context->deferCondition(
            static fn (): bool => $context->signals(self::SIGNAL) !== [], 'go', in_array($mode, self::ORDERED_MODES, true) ? 3600 : null);
        $selection = $context->select(match ($mode) {
            'child-beats-timer' => ['child' => $context->deferChildWorkflow(self::CHILD, [0]), 'timer' => $context->deferTimer(3600)],
            'timer-beats-child' => ['timer' => $context->deferTimer(1), 'child' => $context->deferChildWorkflow(self::CHILD, [3])],
            'group-beats-timer' => [
                'group' => static fn (): array => $context->all([
                    static fn (): mixed => $context->childWorkflow(self::CHILD, [0]),
                    static fn (): mixed => $context->childWorkflow(self::CHILD, [1]),
                ]),
                'timer' => $context->deferTimer(3600),
            ],
            'timer-beats-condition', 'ordered-timer-beats-condition' => ['timer' => $context->deferTimer(1), 'wait' => $wait()],
            'condition-beats-timer' => ['timer' => $context->deferTimer(3600), 'wait' => $wait()],
            'ordered-condition-beats-timer' => ['wait' => $wait(), 'timer' => $context->deferTimer(5)],
            default => throw new RuntimeException("Unknown selection pair mode {$mode}."),
        });
        $events = ['winner '.$selection->key.' '.json_encode($selection->value, JSON_THROW_ON_ERROR)];
        foreach ($selection->remaining() as $key => $handle) {
            if ($handle->kind === 'timer') {
                $handle->cancel();
                $events[] = "cancelled {$key}";
            } elseif ($handle->kind === 'child') {
                $events[] = "{$key} ".json_encode($handle->await(), JSON_THROW_ON_ERROR);
            } else {
                $events[] = "left {$key}";
            }
        }

        return $events;
    }

    public static function child(WorkflowContext $context, int $seconds): string
    {
        if ($seconds > 0) {
            $context->sleep($seconds);
        }

        return "child after {$seconds}s";
    }
}
