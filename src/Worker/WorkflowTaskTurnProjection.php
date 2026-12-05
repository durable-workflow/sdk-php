<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use InvalidArgumentException;
use UnexpectedValueException;

/**
 * Logical turns and committed input applications from one complete run history.
 *
 * @phpstan-type Row array<array-key, mixed>
 * @phpstan-type Turn array{turn_sequence: int, history_start_sequence: int, history_end_sequence: ?int}
 * @phpstan-type Input array{history_sequence: int, turn_sequence: int}
 */
final class WorkflowTaskTurnProjection
{
    private const APPLICATIONS = [
        'TimerFired', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut',
        'SignalApplied', 'ConditionWaitSatisfied', 'ConditionWaitTimedOut', 'UpdateApplied', 'UpdateCompleted',
    ];

    /**
     * @param list<Row> $events
     * @param list<Turn> $turns
     * @param list<Input> $inputs
     * @param array<int, list<Row>> $inputsByTurn
     */
    private function __construct(
        public readonly array $events,
        public readonly array $turns,
        public readonly array $inputs,
        private readonly array $inputsByTurn,
    ) {
    }

    /** @param array<array-key, Row> $events */
    public static function read(array $events, mixed $turnRows, mixed $inputRows): self
    {
        if (!array_is_list($events) || $events === [] || !is_array($turnRows) || !array_is_list($turnRows)
            || $turnRows === [] || !is_array($inputRows) || !array_is_list($inputRows)) {
            throw self::invalid('the projection requires complete event, turn and input streams');
        }
        $unassigned = [];
        $appliedSignals = [];
        $signalConditions = [];
        foreach ($events as $index => $event) {
            $type = $event['event_type'] ?? $event['type'] ?? null;
            $sequence = $index + 1;
            if (($event['sequence'] ?? null) !== $sequence || !is_string($type) || $type === '') {
                throw self::invalid('history events are incomplete or out of order');
            }
            if (isset($event['event_type'], $event['type']) && $event['event_type'] !== $event['type']) {
                throw self::invalid('the history event has conflicting types');
            }
            if ($type === 'SignalApplied' || $type === 'UpdateApplied') {
                $unassigned[$sequence] = true;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            if ($type === 'SignalApplied' && is_string($payload['signal_id'] ?? null) && $payload['signal_id'] !== '') {
                $appliedSignals[$payload['signal_id']] = true;
            }
            if ($type === 'ConditionWaitSatisfied' && is_string($payload['workflow_signal_id'] ?? null)
                && $payload['workflow_signal_id'] !== '') {
                $signalConditions[$sequence] = $payload['workflow_signal_id'];
            }
        }
        foreach ($signalConditions as $sequence => $signal) {
            if (!isset($appliedSignals[$signal])) {
                $unassigned[$sequence] = true;
            }
        }
        $head = count($events);
        $turns = array_map(self::turn(...), $turnRows);
        $previousEnd = 0;
        foreach ($turns as $index => $turn) {
            $end = $turn['history_end_sequence'] ?? $head;
            if ($turn['turn_sequence'] !== $index + 1 || $turn['history_start_sequence'] < $previousEnd
                || $turn['history_start_sequence'] > $head || $end > $head
                || ($turn['history_end_sequence'] === null && $index + 1 !== count($turns))) {
                throw self::invalid('logical turn boundaries are inconsistent');
            }
            $previousEnd = $end;
        }

        $inputs = array_map(self::input(...), $inputRows);
        $inputsByTurn = [];
        $previousInput = 0;
        foreach ($inputs as $input) {
            $turn = $turns[$input['turn_sequence'] - 1] ?? null;
            $sequence = $input['history_sequence'];
            if ($turn === null || $sequence <= $previousInput || $sequence > ($turn['history_end_sequence'] ?? $head)) {
                throw self::invalid('an input is out of order or beyond its applying turn');
            }
            $event = $events[$sequence - 1];
            if (!in_array($event['event_type'] ?? $event['type'] ?? null, self::APPLICATIONS, true)) {
                throw self::invalid('an applied input references a non-application event');
            }
            if (isset($signalConditions[$sequence], $appliedSignals[$signalConditions[$sequence]])) {
                throw self::invalid('a signal condition references an application already represented by SignalApplied');
            }
            $inputsByTurn[$input['turn_sequence']][] = $event;
            unset($unassigned[$sequence]);
            $previousInput = $sequence;
        }
        if ($unassigned !== []) {
            throw self::invalid('a committed application has no applying turn');
        }

        return new self($events, $turns, $inputs, $inputsByTurn);
    }

    /** @return list<Row> */
    public function inputsAppliedInTurn(int $turnSequence): array
    {
        if (!isset($this->turns[$turnSequence - 1])) {
            throw new InvalidArgumentException('The workflow turn is outside this history snapshot.');
        }

        return $this->inputsByTurn[$turnSequence] ?? [];
    }

    /**
     * @internal Decode a live claim or projection row.
     * @return Turn
     */
    public static function turn(mixed $row): array
    {
        if (!is_array($row) || !array_key_exists('history_end_sequence', $row)) {
            throw self::invalid('a turn has no end boundary');
        }
        $number = $row['turn_sequence'] ?? null;
        $start = $row['history_start_sequence'] ?? null;
        $end = $row['history_end_sequence'];
        if (!is_int($number) || $number < 1 || !is_int($start) || $start < 0
            || ($end !== null && (!is_int($end) || $end < $start))) {
            throw self::invalid('a turn has invalid boundaries');
        }

        return ['turn_sequence' => $number, 'history_start_sequence' => $start, 'history_end_sequence' => $end];
    }

    /**
     * @internal Decode an applied or pending input reference.
     * @return Input
     */
    public static function input(mixed $row): array
    {
        $history = is_array($row) ? ($row['history_sequence'] ?? null) : null;
        $turn = is_array($row) ? ($row['turn_sequence'] ?? null) : null;
        if (!is_int($history) || $history < 1 || !is_int($turn) || $turn < 1) {
            throw self::invalid('an input has an invalid history sequence or applying turn');
        }

        return ['history_sequence' => $history, 'turn_sequence' => $turn];
    }

    private static function invalid(string $reason): UnexpectedValueException
    {
        return new UnexpectedValueException('Tracked workflow history: '.$reason.'.');
    }
}
