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
 */
final class AppliedMessages
{
    /** @var (Closure(): ?int)|null the history position of the next recorded step, null if none follows */
    private ?Closure $nextStep = null;

    private ?int $lastStep = null;

    private bool $live = false;

    /**
     * @param array<string, array<int, array<string, mixed>>> $signals each name's `SignalReceived` events by the
     *     history position of their application
     * @param array<string, array<int, array<string, mixed>>> $updates each name's `UpdateAccepted` events, the same way
     * @param array<int, array<string, mixed>> $waiting the `SignalReceived` events without an application, by position
     */
    private function __construct(private readonly array $signals, private readonly array $updates, private readonly array $waiting)
    {
    }

    /** @param list<array<string, mixed>> $history */
    public static function fromHistory(array $history): self
    {
        $waiting = $signals = $accepted = $updates = $arrivals = [];
        foreach ($history as $position => $event) {
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $signalId = (string) ($payload['signal_id'] ?? '');
            $updateId = (string) ($payload['update_id'] ?? '');
            switch ($event['event_type'] ?? $event['type'] ?? null) {
                case 'SignalReceived':
                    if ($signalId === '') {
                        $signals[$position] = $event;
                    } else {
                        $waiting[$position] = $event;
                        $arrivals[$signalId] = $position;
                    }
                    break;
                case 'SignalApplied':
                    if (isset($arrivals[$signalId])) {
                        $signals[$position] = $history[$arrivals[$signalId]];
                        unset($waiting[$arrivals[$signalId]], $arrivals[$signalId]);
                    }
                    break;
                case 'UpdateAccepted':
                    $accepted[$updateId] = $event;
                    break;
                case 'UpdateApplied':
                    $updates[$position] = $accepted[$updateId] ?? $event;
            }
        }

        return new self(self::byName($signals, 'signal_name'), self::byName($updates, 'update_name'), $waiting);
    }

    /**
     * The history without the events of withdrawn signals. The Server lists them when it rejects a signal that didn't
     * fit the workflow, and the run goes on as if that signal hadn't come (server#2331).
     *
     * @param list<array<string, mixed>> $history
     * @param int|null $end take only this many events of it
     * @return list<array<string, mixed>>
     */
    public static function withoutWithdrawn(array $history, ?int $end = null): array
    {
        $withdrawn = [];
        foreach ($history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) === 'SignalRejected') {
                $withdrawn += array_flip($event['payload']['withdrawn_history_sequences'] ?? []);
            }
        }

        $history = array_slice($history, 0, $end);

        return $withdrawn === [] ? $history
            : array_values(array_filter($history, static fn (array $event): bool => !isset($withdrawn[$event['sequence'] ?? ''])));
    }

    /**
     * @param Closure(): ?int $nextStep the history position of the next recorded step, null if none follows
     * @param int|null $lastStep the history position of the last recorded step
     */
    public function bind(Closure $nextStep, ?int $lastStep = null): void
    {
        $this->nextStep = $nextStep;
        $this->lastStep = $lastStep;
    }

    /** Whether the workflow can't have acted on this message yet, because it recorded no step after it. */
    public function isNew(int $position): bool
    {
        return $this->lastStep === null || $position > $this->lastStep;
    }

    /** @return array<int, array<string, mixed>> the `SignalReceived` events of the new signals, by the history position of their application */
    public function newSignals(): array
    {
        $new = [];
        foreach ($this->signals as $signals) {
            $new += array_filter($signals, $this->isNew(...), ARRAY_FILTER_USE_KEY);
        }
        ksort($new);

        return $new;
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
     * @return list<array{event: array<string, mixed>, applied: ?int}> its `SignalReceived`, and the history position of
     *     its application
     */
    public function arrived(string $name): array
    {
        $arrived = [];
        foreach ($this->signals[$name] ?? [] as $position => $event) {
            $arrived[] = ['event' => $event, 'applied' => $position];
        }
        foreach ($this->waiting as $position => $event) {
            if (($event['payload']['signal_name'] ?? null) === $name) {
                $arrived[] = ['event' => $event, 'applied' => null];
            }
        }

        return $arrived;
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
            if ($positions[$middle] < $end) {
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
