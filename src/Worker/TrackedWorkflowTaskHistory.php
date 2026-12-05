<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use UnexpectedValueException;

/**
 * One workflow claim's events, logical turns and input applications. A retained
 * claim keeps its original open turn and frozen patch state through a refresh.
 *
 * @phpstan-type Row array<array-key, mixed>
 * @phpstan-type Turn array{turn_sequence: int, history_start_sequence: int, history_end_sequence: ?int}
 * @phpstan-type Input array{history_sequence: int, turn_sequence: int}
 */
final class TrackedWorkflowTaskHistory
{
    private const STREAMS = ['history_events', 'workflow_task_turns', 'workflow_task_turn_inputs'];
    private const OUTCOMES = ['TimerFired', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut'];
    private const APPLICATIONS = [
        ...self::OUTCOMES, 'SignalApplied', 'ConditionWaitSatisfied', 'ConditionWaitTimedOut', 'UpdateApplied', 'UpdateCompleted',
    ];

    /**
     * @param list<Row> $events
     * @param Turn $currentTurn
     * @param list<Turn> $turns
     * @param list<Input> $applications
     * @param Input|null $pendingInput
     * @param array<int|string, string>|null $patchStates
     */
    private function __construct(
        public readonly string $taskId,
        public readonly int $attempt,
        public readonly int $lastHistorySequence,
        public readonly array $events,
        public readonly array $currentTurn,
        public readonly array $turns,
        public readonly array $applications,
        public readonly ?array $pendingInput,
        public readonly ?array $patchStates,
    ) {
    }

    /**
     * @internal Use the client to supply continuation pages for the exact claim.
     * @param Row $claim
     * @param callable(string): Row $fetchPage
     * @param array<array-key, Row> $cachedPrefix
     */
    public static function read(
        array $claim,
        callable $fetchPage,
        array $cachedPrefix = [],
        ?string $refreshPageToken = null,
    ): self {
        [$taskId, $attempt, $originalHead] = self::identity($claim);
        $current = self::turn($claim['workflow_task_turn'] ?? null);
        if ($current['history_end_sequence'] !== null || $current['history_start_sequence'] > $originalHead) {
            throw self::invalid('the claim has no matching open turn');
        }
        $pending = isset($claim['workflow_task_pending_input']) ? self::input($claim['workflow_task_pending_input']) : null;
        if ($pending !== null && ($pending['turn_sequence'] !== $current['turn_sequence']
            || $pending['history_sequence'] > $originalHead)) {
            throw self::invalid('the pending input does not belong to the original claim');
        }
        $states = self::patchStates($claim['staged_workflow_patch_state'] ?? null, $current['turn_sequence']);
        $head = $originalHead;
        $streams = ['history_events' => [], 'workflow_task_turns' => [], 'workflow_task_turn_inputs' => []];
        if ($refreshPageToken === null) {
            $after = $claim['history_after_sequence'] ?? 0;
            if ($after !== count($cachedPrefix) || $after > $originalHead || !array_is_list($cachedPrefix)) {
                throw self::invalid('the claim requires its full cached event prefix');
            }
            $streams['history_events'] = $cachedPrefix;
            $token = self::appendPage($claim, $streams, $head, $current['turn_sequence']);
        } else {
            if ($refreshPageToken === '' || $cachedPrefix !== []) {
                throw self::invalid('a refresh requires a cursor and an empty cached event prefix');
            }
            $token = $refreshPageToken;
        }

        $seen = [];
        while ($token !== null) {
            if (isset($seen[$token])) {
                throw self::invalid('pagination repeated a cursor');
            }
            $page = $fetchPage($token);
            [$pageTask, $pageAttempt, $pageHead] = self::identity($page);
            $firstRefresh = $seen === [] && $refreshPageToken !== null;
            if ($pageTask !== $taskId || $pageAttempt !== $attempt
                || ($firstRefresh ? $pageHead < $originalHead : $pageHead !== $head)) {
                throw self::invalid('a continuation page changed the claim snapshot');
            }
            $head = $pageHead;
            $seen[$token] = true;
            $token = self::appendPage($page, $streams, $head, $current['turn_sequence']);
        }

        $events = $streams['history_events'];
        $turns = array_map(self::turn(...), $streams['workflow_task_turns']);
        $applications = array_map(self::input(...), $streams['workflow_task_turn_inputs']);
        self::validateProjection($events, $turns, $applications, $current, $head);
        if ($pending !== null) {
            $pending = self::pendingInput($pending, $events, $applications, $refreshPageToken !== null);
        }

        return new self($taskId, $attempt, $head, $events, $current, $turns, $applications, $pending, $states);
    }

    /** @param Row $page
     * @return array{string, int, int}
     */
    private static function identity(array $page): array
    {
        $id = $page['task_id'] ?? null;
        $attempt = $page['workflow_task_attempt'] ?? null;
        $head = $page['last_history_sequence'] ?? null;
        if (!is_string($id) || $id === '' || !is_int($attempt) || $attempt < 1 || !is_int($head) || $head < 1) {
            throw self::invalid('a page has invalid claim identity');
        }

        return [$id, $attempt, $head];
    }

    /**
     * @param Row $page
     * @param array{history_events: list<Row>, workflow_task_turns: list<Row>, workflow_task_turn_inputs: list<Row>} $streams
     */
    private static function appendPage(array $page, array &$streams, int $head, int $currentTurn): ?string
    {
        $token = $page['next_history_page_token'] ?? null;
        $advanced = false;
        foreach (self::STREAMS as $field) {
            $rows = $page[$field] ?? null;
            if (!is_array($rows) || !array_is_list($rows)) {
                throw self::invalid('a page is missing a required stream');
            }
            $limit = $field === 'workflow_task_turns' ? $currentTurn : $head;
            if (count($streams[$field]) + count($rows) > $limit) {
                throw self::invalid('a page exceeded the claim snapshot bounds');
            }
            foreach ($rows as $row) {
                if (!is_array($row) || array_is_list($row)) {
                    throw self::invalid('a stream contains a non-object row');
                }
                $streams[$field][] = $row;
                $advanced = true;
            }
        }
        if ($token !== null && (!is_string($token) || $token === '' || !$advanced)) {
            throw self::invalid('a continuation did not advance its cursor and streams');
        }

        return $token;
    }

    /** @return Turn */
    private static function turn(mixed $row): array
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

    /** @return Input */
    private static function input(mixed $row): array
    {
        $history = is_array($row) ? ($row['history_sequence'] ?? null) : null;
        $turn = is_array($row) ? ($row['turn_sequence'] ?? null) : null;
        if (!is_int($history) || $history < 1 || !is_int($turn) || $turn < 1) {
            throw self::invalid('an input has an invalid history sequence or applying turn');
        }

        return ['history_sequence' => $history, 'turn_sequence' => $turn];
    }

    /** @return array<int|string, string>|null */
    private static function patchStates(mixed $row, int $turn): ?array
    {
        if ($row === null) {
            return null;
        }
        if (!is_array($row) || ($row['turn_sequence'] ?? null) !== $turn || !is_array($row['states'] ?? null)) {
            throw self::invalid('patch readiness does not belong to the open turn');
        }
        foreach ($row['states'] as $id => $state) {
            // PHP normalizes numeric JSON object keys when reading associative arrays.
            $name = (string) $id;
            if ($name === '' || trim($name) !== $name || !in_array($state, ['unready', 'inactive', 'active'], true)) {
                throw self::invalid('invalid staged patch readiness');
            }
        }

        return $row['states'];
    }

    /**
     * @param list<Row> $events
     * @param list<Turn> $turns
     * @param list<Input> $inputs
     * @param Turn $current
     */
    private static function validateProjection(array $events, array $turns, array $inputs, array $current, int $head): void
    {
        if (count($events) !== $head || $turns === [] || $turns[array_key_last($turns)] !== $current) {
            throw self::invalid('the projection does not contain the full history and open turn');
        }
        foreach ($events as $index => $event) {
            if (($event['sequence'] ?? null) !== $index + 1
                || !is_string($event['event_type'] ?? null) || $event['event_type'] === '') {
                throw self::invalid('history events are incomplete or out of order');
            }
        }
        $previousEnd = 0;
        foreach ($turns as $index => $turn) {
            $end = $turn['history_end_sequence'] ?? $head;
            if ($turn['turn_sequence'] !== $index + 1 || $turn['history_start_sequence'] < $previousEnd
                || $end > $head || ($turn['history_end_sequence'] === null && $index + 1 !== count($turns))) {
                throw self::invalid('logical turn boundaries are inconsistent');
            }
            $previousEnd = $end;
        }
        $previousInput = 0;
        foreach ($inputs as $input) {
            $turn = $turns[$input['turn_sequence'] - 1] ?? null;
            $event = $input['history_sequence'];
            if ($turn === null || $event <= $previousInput || $event > ($turn['history_end_sequence'] ?? $head)) {
                throw self::invalid('an input is out of order or beyond its applying turn');
            }
            if (!in_array($events[$event - 1]['event_type'], self::APPLICATIONS, true)) {
                throw self::invalid('an applied input references a non-application event');
            }
            $previousInput = $event;
        }
    }

    /** @param Input $pending
     * @param list<Row> $events
     * @param list<Input> $applications
     * @return Input|null
     */
    private static function pendingInput(array $pending, array $events, array $applications, bool $refreshed): ?array
    {
        $event = $events[$pending['history_sequence'] - 1];
        $signal = self::signalId($event);
        if ($event['event_type'] === 'SignalReceived' ? $signal === null : !in_array($event['event_type'], self::OUTCOMES, true)) {
            throw self::invalid('the pending input has no original resume outcome or signal receipt');
        }
        $matched = false;
        foreach ($applications as $input) {
            if ($input['history_sequence'] !== $pending['history_sequence']
                && ($signal === null || $signal !== self::signalId($events[$input['history_sequence'] - 1]))) {
                continue;
            }
            if (!$refreshed || $matched || $input['turn_sequence'] !== $pending['turn_sequence']) {
                throw self::invalid('the pending input conflicts with a recorded application');
            }
            $matched = true;
        }

        return $matched ? null : $pending;
    }

    /** @param Row $event */
    private static function signalId(array $event): ?string
    {
        $key = match ($event['event_type']) {
            'SignalReceived', 'SignalApplied' => 'signal_id',
            'ConditionWaitSatisfied' => 'workflow_signal_id',
            default => null,
        };
        $payload = $event['payload'] ?? null;
        $id = $key !== null && is_array($payload) ? ($payload[$key] ?? null) : null;

        return is_string($id) && $id !== '' ? $id : null;
    }

    private static function invalid(string $reason): UnexpectedValueException
    {
        return new UnexpectedValueException('Tracked workflow history: '.$reason.'.');
    }
}
