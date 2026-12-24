<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;

/**
 * @internal The signals and updates that workflow code sees.
 *
 * When the Server hands out a workflow task, it records `SignalApplied` and `UpdateApplied` for everything that
 * arrived before, in the order in which it arrived. The workflow sees a message from there on. So a read shows the
 * messages that history applies before the workflow's next recorded step, and all of them once no recorded step
 * follows. It shows the same ones each time the workflow is replayed.
 *
 * Until Server 3.78.0, this class also reads what 3.76.0 recorded:
 *
 * - A signal that ended a condition's wait has no `SignalApplied`. The end of the wait names it.
 *   Without that, the `workflow_sequence` of its `SignalReceived` shows that it was applied.
 * - An update was visible from its `UpdateAccepted` on, which has an `ordering_state` there.
 * - The Server recorded a signal's application when the task ended, so behind the cancellation scopes that the workflow
 *   had opened in that task after it saw the signal. Only this release recorded the signal's `value` with it.
 * - PHP SDK 3.69 showed the workflow every message of a stream that had arrived, applied or not, and showed it again
 *   at each read of a replay. The stream's cursor tells how far the workflow has read.
 * - PHP SDK 3.69 recorded a version marker the first time a read left out an unapplied signal. The workflow doesn't
 *   author it.
 */
final class AppliedMessages
{
    /** What 3.76.0 recorded between a scope that a task opened and the application of a signal of that task. */
    private const BESIDE_A_SCOPE = ['CancellationScopeOpened', 'MessageCursorAdvanced', 'SignalApplied', 'SignalReceived', 'UpdateAccepted'];

    private const EARLIER_MARKER = 'durable-workflow.sdk-php.signals-applied-only';

    /** @var (Closure(): ?int)|null the history position of the next recorded step, null if none follows */
    private ?Closure $nextStep = null;

    private bool $live = false;

    /**
     * @param array<string, array<int, array<string, mixed>>> $signals each name's `SignalReceived` events by the
     *     history position of their application
     * @param array<string, array<int, array<string, mixed>>> $updates each name's `UpdateAccepted` events, the same way
     * @param array<int, int> $behindScopes the position of the scope, by the position of a signal recorded behind it
     * @param array<int, array<string, mixed>> $waiting the `SignalReceived` events without an application, by position
     * @param array<string, int> $cursors how far the workflow has read each message stream
     * @param array<string, int> $earlierCursors how far it had read them with PHP SDK 3.69
     * @param int $earlierEnd the position at which the part that 3.76.0 recorded ends
     * @param bool $hasEarlierRows whether a row shows that there is such a part
     */
    private function __construct(private readonly array $signals, private readonly array $updates, private readonly array $behindScopes,
        private readonly array $waiting, private readonly array $cursors, private readonly array $earlierCursors, private readonly int $earlierEnd,
        private readonly bool $hasEarlierRows)
    {
    }

    /** @param list<array<string, mixed>> $history */
    public static function fromHistory(array $history): self
    {
        $received = $signals = $accepted = $updates = $seen = $behindScopes = $arrivals = $cursors = [];
        $scope = null;
        $earlierCursors = $earlierEnd = null;
        $hasEarlierRows = false;
        foreach ($history as $position => $event) {
            $type = $event['event_type'] ?? $event['type'] ?? null;
            $scope = in_array($type, self::BESIDE_A_SCOPE, true) ? $scope ?? ($type === 'CancellationScopeOpened' ? $position : null) : null;
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $signalId = (string) ($payload['signal_id'] ?? $payload['workflow_signal_id'] ?? '');
            if (in_array($type, ['ConditionWaitOpened', 'ConditionWaitSatisfied'], true) && EarlierConditionWaits::occurrence($payload) === null) {
                // Only 3.76.0 named an occurrence. This release waits before each read of a stream.
                $earlierCursors ??= $cursors;
                $earlierEnd ??= $position;
            }
            $hasEarlierRows = $hasEarlierRows || EarlierConditionWaits::occurrence($payload) !== null || isset($payload['ordering_state'])
                || ($type === 'SignalApplied' && array_key_exists('value', $payload));
            switch ($type) {
                case 'SignalReceived':
                    if ($signalId === '') {
                        $signals[$position] = $event;
                    } else {
                        $received[$signalId] = $event;
                        $arrivals[$signalId] = $position;
                    }
                    break;
                case 'SignalApplied':
                case 'ConditionWaitSatisfied':
                    if (isset($received[$signalId])) {
                        $signals[$position] = $received[$signalId];
                        if ($scope !== null && isset($payload['value']) && $arrivals[$signalId] < $scope) {
                            $behindScopes[$position] = $scope;
                        }
                        unset($received[$signalId]);
                    }
                    break;
                case 'UpdateAccepted':
                    $updateId = (string) ($payload['update_id'] ?? '');
                    $accepted[$updateId] = $event;
                    if (isset($payload['ordering_state'])) {
                        $updates[$position] = $event;
                        $seen[$updateId] = true;
                    }
                    break;
                case 'UpdateApplied':
                    $updateId = (string) ($payload['update_id'] ?? '');
                    if (!isset($seen[$updateId])) {
                        $updates[$position] = $accepted[$updateId] ?? $event;
                        $seen[$updateId] = true;
                    }
                    break;
                case 'MessageCursorAdvanced':
                    $cursors[$payload['stream_key'] ?? ''] = $payload['new_position'] ?? 0;
            }
        }

        foreach ($history as $position => $event) {
            // 3.76.0: the end of an ordered condition wait doesn't name its signal.
            if (($event['payload']['workflow_sequence'] ?? null) !== null && isset($received[$event['payload']['signal_id'] ?? ''])) {
                $signals[$position] = $event;
                unset($received[$event['payload']['signal_id']]);
            }
        }

        $waiting = [];
        foreach ($received as $signalId => $event) {
            $waiting[$arrivals[$signalId]] = $event;
        }

        return new self(self::byName($signals, 'signal_name'), self::byName($updates, 'update_name'), $behindScopes, $waiting,
            $cursors, $earlierCursors ?? $cursors, $earlierEnd ?? count($history), $hasEarlierRows);
    }

    /** @param Closure(): ?int $nextStep the history position of the next recorded step, null if none follows */
    public function bind(Closure $nextStep): void
    {
        $this->nextStep = $nextStep;
    }

    /**
     * Evaluate the condition of a wait that is still open. It sees every applied message.
     *
     * @template T
     * @param Closure(): T $evaluation
     * @return T
     */
    public function live(Closure $evaluation): mixed
    {
        $this->live = true;
        try {
            return $evaluation();
        } finally {
            $this->live = false;
        }
    }

    /** @return array<int, array<string, mixed>> the `SignalReceived` events of all applied signals with this name, by the history position of their application */
    public function signals(string $name): array
    {
        return $this->signals[$name] ?? [];
    }

    /**
     * Every signal with this name that arrived.
     *
     * @return list<array{event: array<string, mixed>, received: int, applied: ?int}> its `SignalReceived`, and the
     *     history positions of this event and of its application
     */
    public function arrived(string $name): array
    {
        $arrived = [];
        foreach ($this->signals[$name] ?? [] as $position => $event) {
            $arrived[] = ['event' => $event, 'received' => $position, 'applied' => $position];
        }
        foreach ($this->waiting as $position => $event) {
            if (($event['payload']['signal_name'] ?? null) === $name) {
                $arrived[] = ['event' => $event, 'received' => $position, 'applied' => null];
            }
        }

        return $arrived;
    }

    /** The history position from which on the workflow can read a message of a stream, null if it can't yet. */
    public function readableFrom(string $stream, int $message, int $received, ?int $applied): ?int
    {
        if ($message <= ($this->earlierCursors[$stream] ?? 0)) {
            return 0;
        }
        if ($applied === null && $received < $this->earlierEnd && $message <= ($this->cursors[$stream] ?? 0)) {
            // 3.76.0 applied it, and an exported history doesn't show that.
            return $received;
        }

        return $applied;
    }

    /** Whether 3.76.0 recorded what stands at this position. Without a row that shows it, the run is a new one. */
    public function isEarlier(int $position): bool
    {
        return $this->hasEarlierRows && $position < $this->earlierEnd;
    }

    /** Whether the workflow sees now what history applies at this position. */
    public function shows(int $position): bool
    {
        return $this->visible([$position]) === 1;
    }

    /** @return array<int, array<string, mixed>> the `UpdateAccepted` events of all applied updates with this name, the same way */
    public function updates(string $name): array
    {
        return $this->updates[$name] ?? [];
    }

    /**
     * How many of these messages the workflow sees now. Those are the first ones.
     *
     * @param list<int> $positions the history positions of their applications, in order
     */
    public function visible(array $positions): int
    {
        $end = $this->live || $this->nextStep === null ? null : ($this->nextStep)();
        if ($end === null) {
            return count($positions);
        }
        [$low, $high] = [0, count($positions)];
        while ($low < $high) {
            $middle = ($low + $high) >> 1;
            $position = $positions[$middle];
            if (isset($this->behindScopes[$position]) ? $this->behindScopes[$position] <= $end : $position < $end) {
                $low = $middle + 1;
            } else {
                $high = $middle;
            }
        }

        return $low;
    }

    /**
     * The updates that this task has to answer, in the order in which they were applied.
     *
     * @param list<array<string, mixed>> $history
     * @return array<int, array<string, mixed>> the payloads of their `UpdateApplied`, by its position in history
     */
    public static function unanswered(array $history): array
    {
        $open = $positions = [];
        foreach ($history as $position => $event) {
            $type = $event['event_type'] ?? $event['type'] ?? null;
            $updateId = $event['payload']['update_id'] ?? '';
            if ($type === 'UpdateApplied') {
                $open[$position] = $event['payload'];
                $positions[$updateId] = $position;
            } elseif ($type === 'UpdateCompleted' && isset($positions[$updateId])) {
                unset($open[$positions[$updateId]]);
            }
        }

        return $open;
    }

    /**
     * The sequences of the version marker that PHP SDK 3.69 recorded.
     *
     * @param list<array<string, mixed>> $history
     * @return array<int, true>
     */
    public static function earlierMarkers(array $history): array
    {
        $sequences = [];
        foreach ($history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) === 'VersionMarkerRecorded'
                && ($event['payload']['change_id'] ?? null) === self::EARLIER_MARKER) {
                $sequences[$event['payload']['sequence']] = true;
            }
        }

        return $sequences;
    }

    /**
     * @param array<int, array<string, mixed>> $events
     * @return array<string, array<int, array<string, mixed>>>
     */
    private static function byName(array $events, string $field): array
    {
        ksort($events);
        $named = [];
        foreach ($events as $position => $event) {
            $named[(string) ($event['payload'][$field] ?? '')][$position] = $event;
        }

        return $named;
    }
}
