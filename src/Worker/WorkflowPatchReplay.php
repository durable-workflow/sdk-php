<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\NonDeterministicWorkflow;
use UnexpectedValueException;

/** @internal The current logical turn during one replay of a tracked history. */
final class WorkflowPatchReplay
{
    /** Steps that go on in the turn that records them. */
    private const WITHOUT_WAIT = ['SideEffectRecorded', 'VersionMarkerRecorded', 'MemoUpserted', 'SearchAttributesUpserted',
        'CancellationScopeOpened'];

    private int $turn = 1;

    /** @var (\Closure(): ?int)|null */
    private ?\Closure $nextStep = null;

    /**
     * @param array<int, int> $applyingTurns
     * @param array<int, int> $stepTurns The turn that recorded each step.
     */
    private function __construct(
        private readonly WorkflowTaskTurnProjection $projection,
        private readonly array $applyingTurns,
        private readonly array $stepTurns,
    ) {
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    public static function read(array $history, array $task): ?self
    {
        if (!array_key_exists('workflow_task_turn', $task) && !array_key_exists('workflow_task_turns', $task)
            && !array_key_exists('workflow_task_turn_inputs', $task)) {
            return null;
        }
        $projection = WorkflowTaskTurnProjection::read($history, $task['workflow_task_turns'] ?? null,
            $task['workflow_task_turn_inputs'] ?? null);
        $tail = $projection->turns[array_key_last($projection->turns)];
        $current = isset($task['workflow_task_turn']) ? WorkflowTaskTurnProjection::turn($task['workflow_task_turn']) : null;
        $pending = isset($task['workflow_task_pending_input']) ? WorkflowTaskTurnProjection::input($task['workflow_task_pending_input']) : null;
        if ($current === null) {
            $last = $history[(int) $tail['history_end_sequence'] - 1] ?? [];
            // A message can still be refused after the run has ended.
            $ended = in_array($last['event_type'] ?? $last['type'] ?? null, ['WorkflowCompleted', 'WorkflowFailed', 'WorkflowCancelled', 'WorkflowContinuedAsNew'], true);
            if (($tail['history_end_sequence'] !== count($history) && !$ended) || $pending !== null) {
                throw new UnexpectedValueException('Tracked workflow replay requires the final closed turn or the exact open claim.');
            }
        } elseif ($current !== $tail || $current['history_end_sequence'] !== null
            || ($task['last_history_sequence'] ?? null) !== count($history)) {
            throw new UnexpectedValueException('Tracked workflow replay does not match the open claim snapshot.');
        }
        $applyingTurns = array_column($projection->inputs, 'turn_sequence', 'history_sequence');
        if ($pending !== null) {
            $sequence = $pending['history_sequence'];
            $event = $history[$sequence - 1] ?? [];
            if ($pending['turn_sequence'] !== $tail['turn_sequence'] || isset($applyingTurns[$sequence])
                || !in_array($event['event_type'] ?? $event['type'] ?? null,
                    ['TimerFired', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'SignalReceived'], true)) {
                throw new UnexpectedValueException('Tracked workflow replay has an invalid pending input.');
            }
            $applyingTurns[$sequence] = $pending['turn_sequence'];
        }

        $signalTurns = [];
        foreach ($history as $offset => $event) {
            $signal = self::signalId($event);
            if ($signal !== null && isset($applyingTurns[$offset + 1])) {
                $signalTurns[$signal] = $applyingTurns[$offset + 1];
            }
        }
        // A wait can resolve with a signal receipt while the projection refers
        // to the corresponding application event.
        if ($signalTurns !== []) {
            foreach ($history as $offset => $event) {
                $signal = self::signalId($event);
                if ($signal !== null && isset($signalTurns[$signal])) {
                    $applyingTurns[$offset + 1] = $signalTurns[$signal];
                }
            }
        }

        return new self($projection, $applyingTurns, self::stepTurns($projection));
    }

    /** @return array<int, int> */
    private static function stepTurns(WorkflowTaskTurnProjection $projection): array
    {
        $stepTurns = [];
        $turn = 0;
        foreach ($projection->events as $offset => $event) {
            while (($projection->turns[$turn]['history_end_sequence'] ?? PHP_INT_MAX) <= $offset) {
                ++$turn;
            }
            $sequence = $event['payload']['sequence'] ?? null;
            if (is_int($sequence) && isset($projection->turns[$turn])) {
                $stepTurns[$sequence] ??= $projection->turns[$turn]['turn_sequence'];
            }
        }

        return $stepTurns;
    }

    public function committed(): bool
    {
        return $this->projection->turns[$this->turn - 1]['history_end_sequence'] !== null;
    }

    public function containsMarker(int $historyOffset): bool
    {
        $turn = $this->projection->turns[$this->turn - 1];
        $sequence = $historyOffset + 1;

        return $sequence > $turn['history_start_sequence']
            && $sequence <= ($turn['history_end_sequence'] ?? count($this->projection->events));
    }

    /** @param \Closure(): ?int $nextStep The sequence of the first recorded step that the workflow hasn't reached yet. */
    public function follow(\Closure $nextStep): void
    {
        $this->nextStep = $nextStep;
    }

    /** The code after the step that this event ended. */
    public function resumeAt(int $historyOffset): void
    {
        $event = $this->projection->events[$historyOffset] ?? null;
        if ($event === null) {
            return;
        }
        $turn = $this->applyingTurns[$historyOffset + 1] ?? null;
        if ($turn !== null) {
            $this->turn = max($this->turn, $turn);
        } elseif (!in_array($event['event_type'] ?? $event['type'] ?? null, self::WITHOUT_WAIT, true)) {
            $this->resumeAfterWait($historyOffset);
        }
    }

    /**
     * The code after a wait for whose end the Server names no turn, such as a group, a child or a condition. It ran in
     * the turn that recorded the workflow's next step. Without such a step, it ran in the first turn that began after
     * the end of the wait, or it runs now.
     */
    public function resumeAfterWait(?int $historyOffset = null): void
    {
        $step = $this->nextStep?->__invoke();
        $turn = $step !== null ? ($this->stepTurns[$step] ?? null) : ($historyOffset !== null ? $this->turnAfter($historyOffset) : null);
        $this->turn = max($this->turn, $turn ?? count($this->projection->turns));
    }

    private function turnAfter(int $historyOffset): ?int
    {
        foreach ($this->projection->turns as $turn) {
            if ($turn['history_start_sequence'] > $historyOffset) {
                return $turn['turn_sequence'];
            }
        }

        return null;
    }

    /** @param array<string, mixed> $event */
    private static function signalId(array $event): ?string
    {
        $field = match ($event['event_type'] ?? $event['type'] ?? null) {
            'SignalReceived', 'SignalApplied', 'SignalWaitReceived' => 'signal_id',
            'ConditionWaitSatisfied' => 'workflow_signal_id',
            default => null,
        };
        $payload = $event['payload'] ?? null;
        $signal = $field !== null && is_array($payload) ? ($payload[$field] ?? null) : null;

        return is_string($signal) && $signal !== '' ? $signal : null;
    }
}
