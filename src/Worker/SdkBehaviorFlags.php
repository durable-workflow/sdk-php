<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\UnsupportedSdkBehaviorFlag;
use UnexpectedValueException;

/**
 * @internal SDK behaviour-flag activations of one run, each bound to the
 * logical turn that recorded it (worker protocol 1.24).
 *
 * A flag is effective for every turn after its emitting turn, and for no
 * turn before or at it. The emitting turn keeps the set it inherited.
 *
 * @phpstan-type Row array<array-key, mixed>
 * @phpstan-type Turn array{turn_sequence: int, history_start_sequence: int, history_end_sequence: ?int}
 * @phpstan-type Activation array{id: string, turn_sequence: int, effective_history_sequence: int}
 */
final class SdkBehaviorFlags
{
    public const CAPABILITY = 'sdk_behavior_flags_reader';
    public const ACTIVATION_EVENT = 'SdkBehaviorFlagsActivated';
    public const EFFECTIVE_MEMBER = 'effective_sdk_behavior_flags';


    /** @var array<string, true> */
    private static array $testKnown = [];

    /**
     * @param list<Activation> $activations
     * @param list<Turn> $turns
     */
    private function __construct(
        public readonly array $activations,
        private readonly array $turns,
    ) {
    }

    /** @param array<array-key, Row> $events */
    public static function hasActivation(array $events): bool
    {
        foreach ($events as $event) {
            if (self::isActivation($event)) {
                return true;
            }
        }

        return false;
    }

    /** @param Row $event */
    public static function isActivation(array $event): bool
    {
        return ($event['event_type'] ?? $event['type'] ?? null) === self::ACTIVATION_EVENT;
    }

    /**
     * Bind every activation in a complete, ordered history to validated logical
     * turns. Returns null when the history records no activation.
     *
     * @param array<array-key, Row> $events
     * @param list<Turn> $turns
     * @throws UnexpectedValueException when the activation evidence is invalid
     */
    public static function read(array $events, array $turns): ?self
    {
        if (!self::hasActivation($events)) {
            return null;
        }
        if ($turns === []) {
            throw self::invalid('an activation requires recorded logical turns');
        }
        $activations = [];
        $seen = [];
        foreach (array_values($events) as $index => $event) {
            if (!self::isActivation($event)) {
                continue;
            }
            $sequence = $index + 1;
            $payload = $event['payload'] ?? null;
            $turn = is_array($payload) ? ($payload['turn_sequence'] ?? null) : null;
            $cut = is_array($payload) ? ($payload['effective_history_sequence'] ?? null) : null;
            $added = is_array($payload) ? ($payload['added_sdk_behavior_flags'] ?? null) : null;
            if (($event['sequence'] ?? null) !== $sequence || !is_array($payload)
                || ($payload['schema_version'] ?? null) !== 1 || !is_int($turn) || $turn < 1
                || $cut !== $sequence || !is_array($added) || !array_is_list($added) || $added === []) {
                throw self::invalid('an activation record is malformed');
            }
            $emitter = $turns[$turn - 1] ?? null;
            if ($emitter === null || $emitter['history_end_sequence'] === null
                || $cut <= $emitter['history_start_sequence'] || $cut > $emitter['history_end_sequence']) {
                throw self::invalid('an activation lies outside its closed emitting turn');
            }
            foreach ($added as $id) {
                if (!is_string($id) || $id === '' || trim($id) !== $id || isset($seen[$id])) {
                    throw self::invalid('an activation has a blank, padded or repeated flag ID');
                }
                $seen[$id] = true;
                $activations[] = ['id' => $id, 'turn_sequence' => $turn, 'effective_history_sequence' => $cut];
            }
        }
        // The two boundaries are recorded separately and must agree for every turn.
        foreach ($turns as $candidate) {
            foreach ($activations as $activation) {
                $successor = $candidate['turn_sequence'] > $activation['turn_sequence'];
                $reached = $candidate['history_start_sequence'] >= $activation['effective_history_sequence'];
                if ($successor !== $reached) {
                    throw self::invalid('an activation boundary disagrees with a logical turn start');
                }
            }
        }

        return new self($activations, $turns);
    }

    /**
     * Flag IDs effective at a logical turn, in activation order.
     *
     * @return list<string>
     */
    public function effectiveAt(int $turnSequence): array
    {
        $turn = $this->turns[$turnSequence - 1] ?? null;
        if ($turn === null) {
            throw new \InvalidArgumentException('The logical turn is outside this history snapshot.');
        }
        $effective = [];
        foreach ($this->activations as $activation) {
            if ($turn['turn_sequence'] > $activation['turn_sequence']
                && $turn['history_start_sequence'] >= $activation['effective_history_sequence']) {
                $effective[] = $activation['id'];
            }
        }

        return $effective;
    }

    public function effective(string $id, int $turnSequence): bool
    {
        return in_array($id, $this->effectiveAt($turnSequence), true);
    }

    /**
     * The earliest unknown flag effective at or before a logical turn, named with
     * the first turn it affects (its emitting turn plus one).
     */
    public function firstUnsupported(int $throughTurn): ?UnsupportedSdkBehaviorFlag
    {
        $first = null;
        foreach ($this->activations as $activation) {
            if (!self::known($activation['id']) && $activation['turn_sequence'] < $throughTurn
                && ($first === null || $activation['turn_sequence'] < $first['turn_sequence'])) {
                $first = $activation;
            }
        }

        return $first === null ? null : new UnsupportedSdkBehaviorFlag($first['id'], $first['turn_sequence'] + 1);
    }

    /**
     * Decode a claim's or page's effective set. An absent member is the empty set.
     *
     * @param Row $row
     * @return list<string>
     */
    public static function effectiveMember(array $row): array
    {
        if (!array_key_exists(self::EFFECTIVE_MEMBER, $row)) {
            return [];
        }
        $set = $row[self::EFFECTIVE_MEMBER];
        if (!is_array($set) || !array_is_list($set)) {
            throw self::invalid('the effective flag set is not a list');
        }
        $seen = [];
        foreach ($set as $id) {
            if (!is_string($id) || $id === '' || trim($id) !== $id || isset($seen[$id])) {
                throw self::invalid('the effective flag set has a blank, padded or repeated flag ID');
            }
            $seen[$id] = true;
        }

        return $set;
    }

    /**
     * @param list<string> $left
     * @param list<string> $right
     */
    public static function sameSet(array $left, array $right): bool
    {
        sort($left, SORT_STRING);
        sort($right, SORT_STRING);

        return $left === $right;
    }

    public static function known(string $id): bool
    {
        return in_array($id, self::knownIds(), true) || isset(self::$testKnown[$id]);
    }

    /**
     * Flags this SDK version replays. PHP-owned IDs use the `php.` namespace.
     * An ID keeps its meaning for as long as a supported history can hold it,
     * and this release knows none.
     *
     * @return list<string>
     */
    private static function knownIds(): array
    {
        return [];
    }

    /**
     * @internal Tests only: treat an ID as a flag this SDK replays, so tests can
     * prove that a known flag applies only to turns after its activation.
     */
    public static function registerKnownFlagForTesting(string $id): void
    {
        if ($id === '' || trim($id) !== $id) {
            throw new \InvalidArgumentException('An SDK behaviour flag ID must be non-empty without surrounding whitespace.');
        }
        self::$testKnown[$id] = true;
    }

    /** @internal Tests only. */
    public static function forgetKnownFlagsForTesting(): void
    {
        self::$testKnown = [];
    }

    private static function invalid(string $reason): UnexpectedValueException
    {
        return new UnexpectedValueException('SDK behaviour flag history: '.$reason.'.');
    }
}
