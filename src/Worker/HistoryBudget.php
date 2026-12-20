<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\NonDeterministicWorkflow;

/**
 * The Server's history budget for a run, as {@see WorkflowContext::historyBudget()} recorded it.
 *
 * The figures describe the run's history when the workflow task that first made the reading began.
 * `pressure` is `ok`, `approaching` (at or past a warning threshold) or `continue_as_new_recommended`
 * (at or past a hard threshold), and `pressureDimensions` names the dimensions that caused it:
 * `event_count`, `size_bytes` or `fan_out`. A Server that sends no budget leaves `sizeBytes`, `fanOut`
 * and `pressure` null, `continueAsNewRecommended` false, and counts the history the worker received.
 */
final class HistoryBudget
{
    /** @internal The recorded value's type, so replay never reads another side effect as a budget. */
    public const RECORD_TYPE = 'durable-workflow.history-budget';

    private const PRESSURES = ['ok', 'approaching', 'continue_as_new_recommended'];
    private const DIMENSIONS = ['event_count', 'size_bytes', 'fan_out'];

    /** @param list<string> $pressureDimensions */
    public function __construct(
        public readonly int $eventCount,
        public readonly ?int $sizeBytes = null,
        public readonly ?int $fanOut = null,
        public readonly bool $continueAsNewRecommended = false,
        public readonly ?string $pressure = null,
        public readonly array $pressureDimensions = [],
    ) {
    }

    /**
     * @internal The workflow task's figures (Native `total_history_events`, `history_size_bytes`,
     * `history_fan_out`, `continue_as_new_recommended`, `history_budget_pressure` and
     * `history_budget_pressure_dimensions`). Malformed or missing figures fall back to what the
     * worker received.
     *
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    public static function fromTask(array $task, array $history): self
    {
        $count = self::count($task['total_history_events'] ?? $task['last_history_sequence'] ?? null);
        if ($count === null) {
            $count = count($history);
            foreach ($history as $event) {
                if (is_int($event['sequence'] ?? null) && $event['sequence'] > $count) {
                    $count = $event['sequence'];
                }
            }
        }
        $pressure = $task['history_budget_pressure'] ?? null;
        $dimensions = $task['history_budget_pressure_dimensions'] ?? [];

        return new self(
            $count,
            self::count($task['history_size_bytes'] ?? null),
            self::count($task['history_fan_out'] ?? null),
            ($task['continue_as_new_recommended'] ?? null) === true,
            is_string($pressure) && in_array($pressure, self::PRESSURES, true) ? $pressure : null,
            is_array($dimensions) ? array_values(array_filter($dimensions,
                static fn (mixed $dimension): bool => is_string($dimension) && in_array($dimension, self::DIMENSIONS, true))) : [],
        );
    }

    /**
     * @internal The value recorded in history.
     *
     * @return array{type: string, event_count: int, size_bytes: ?int, fan_out: ?int, continue_as_new_recommended: bool,
     *     pressure: ?string, pressure_dimensions: list<string>}
     */
    public function toRecord(): array
    {
        return [
            'type' => self::RECORD_TYPE,
            'event_count' => $this->eventCount,
            'size_bytes' => $this->sizeBytes,
            'fan_out' => $this->fanOut,
            'continue_as_new_recommended' => $this->continueAsNewRecommended,
            'pressure' => $this->pressure,
            'pressure_dimensions' => $this->pressureDimensions,
        ];
    }

    /** @internal Read a recorded value back, refusing anything a budget reading never records. */
    public static function fromRecord(mixed $record, ?int $sequence = null): self
    {
        if (!is_array($record) || ($record['type'] ?? null) !== self::RECORD_TYPE
            || !is_int($record['event_count'] ?? null) || $record['event_count'] < 0
            || !self::nullableCount($record, 'size_bytes') || !self::nullableCount($record, 'fan_out')
            || !is_bool($record['continue_as_new_recommended'] ?? null)
            || !(($record['pressure'] ?? null) === null || in_array($record['pressure'], self::PRESSURES, true))
            || !is_array($record['pressure_dimensions'] ?? null) || !array_is_list($record['pressure_dimensions'])
            || array_diff($record['pressure_dimensions'], self::DIMENSIONS) !== []) {
            throw new NonDeterministicWorkflow('The recorded side effect is not a history budget reading.', $sequence,
                reason: 'history_budget_record_mismatch');
        }

        /** @var list<string> $dimensions */
        $dimensions = $record['pressure_dimensions'];

        return new self($record['event_count'], $record['size_bytes'] ?? null, $record['fan_out'] ?? null,
            $record['continue_as_new_recommended'], $record['pressure'] ?? null, $dimensions);
    }

    private static function count(mixed $value): ?int
    {
        return is_int($value) && $value >= 0 ? $value : null;
    }

    /** @param array<array-key, mixed> $record */
    private static function nullableCount(array $record, string $key): bool
    {
        $value = $record[$key] ?? null;

        return $value === null || (is_int($value) && $value >= 0);
    }
}
