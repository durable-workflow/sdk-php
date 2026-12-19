<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * The Server's `server_capabilities.cancellation_scopes` descriptor (version 1).
 *
 * Workflow code may open, populate and cancel scopes only when the Server
 * advertises this block and the worker registered `cooperative_cancellation`
 * under worker protocol 1.20. Kinds and policies the block does not list are
 * refused before any command is sent.
 *
 * Native 3.63.0 and later list `signal_wait` and `condition_wait` in
 * `member_kinds` and add `delivery_call_kinds` (durable-workflow/server#1808).
 * A block without `delivery_call_kinds` delivers at every call kind except
 * `selection_handle`.
 *
 * Native 3.67.0 and later list `abandon` in `activity_cancellation_policies`
 * (durable-workflow/server#1808): the scope's delivery leaves such an activity
 * running and records nothing for it.
 */
final class CancellationScopeCapability
{
    public const CAPABILITY = 'cancellation_scopes';

    public const VERSION = 1;

    public const REQUEST_COMMAND = 'request_scope_cancellation';

    /** The call kinds a block without `delivery_call_kinds` delivers at. */
    public const DEFAULT_DELIVERY_CALL_KINDS = ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel'];

    /**
     * @param list<string> $memberKinds
     * @param list<string> $activityCancellationPolicies
     * @param list<string> $childCancellationPolicies
     * @param list<string> $deliveryCallKinds
     */
    private function __construct(
        public readonly array $memberKinds,
        public readonly array $activityCancellationPolicies,
        public readonly array $childCancellationPolicies,
        public readonly array $deliveryCallKinds = self::DEFAULT_DELIVERY_CALL_KINDS,
    ) {
    }

    /** The version 1 descriptor, or null when the Server does not run scopes this SDK implements. */
    public static function fromServerCapabilities(mixed $serverCapabilities): ?self
    {
        $descriptor = is_array($serverCapabilities) ? ($serverCapabilities[self::CAPABILITY] ?? null) : null;
        if (!is_array($descriptor) || array_is_list($descriptor)
            || ($descriptor['supported'] ?? null) !== true
            || ($descriptor['version'] ?? null) !== self::VERSION
            || ($descriptor['minimum_protocol_version'] ?? null) !== '1.20'
            || ($descriptor['worker_capability'] ?? null) !== 'cooperative_cancellation'
            || ($descriptor['request_command'] ?? null) !== self::REQUEST_COMMAND) {
            return null;
        }
        $routes = self::strings($descriptor['routes'] ?? null);
        foreach (['open', 'checkpoint', 'prepare', 'deliver'] as $route) {
            if (!in_array($route, $routes, true)) {
                return null;
            }
        }

        $deliveryCallKinds = self::DEFAULT_DELIVERY_CALL_KINDS;
        if (array_key_exists('delivery_call_kinds', $descriptor)) {
            if (!is_array($descriptor['delivery_call_kinds']) || !array_is_list($descriptor['delivery_call_kinds'])) {
                return null;
            }
            $deliveryCallKinds = self::strings($descriptor['delivery_call_kinds']);
        }

        return new self(
            self::strings($descriptor['member_kinds'] ?? null),
            self::strings($descriptor['activity_cancellation_policies'] ?? null),
            self::strings($descriptor['child_cancellation_policies'] ?? null),
            $deliveryCallKinds,
        );
    }

    /** A test or offline replay descriptor equal to the published version 1 block of Native 3.58.0. */
    public static function version1(): self
    {
        return new self(['activity', 'timer', 'child_workflow'], ['try_cancel', 'wait_cancellation_completed'],
            ['try_cancel', 'wait_cancellation_completed', 'abandon']);
    }

    /**
     * A test or offline replay descriptor equal to the version 1 block of Native 3.63.0 and later:
     * signal and condition waits join scopes, and a scope delivers at a selection handle.
     */
    public static function version1WithWaits(): self
    {
        return new self(['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
            ['try_cancel', 'wait_cancellation_completed'], ['try_cancel', 'wait_cancellation_completed', 'abandon'],
            [...self::DEFAULT_DELIVERY_CALL_KINDS, 'selection_handle']);
    }

    /**
     * A test or offline replay descriptor equal to the version 1 block of Native 3.67.0 and later:
     * as {@see self::version1WithWaits()}, and an activity with the Abandon policy joins a scope.
     */
    public static function version1WithAbandon(): self
    {
        return new self(['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
            ['try_cancel', 'wait_cancellation_completed', 'abandon'], ['try_cancel', 'wait_cancellation_completed', 'abandon'],
            [...self::DEFAULT_DELIVERY_CALL_KINDS, 'selection_handle']);
    }

    public function admitsMember(string $kind): bool
    {
        return in_array($kind, $this->memberKinds, true);
    }

    /** Whether the Server delivers a scope's cancellation at a call of this kind. */
    public function deliversAt(string $callKind): bool
    {
        return in_array($callKind, $this->deliveryCallKinds, true);
    }

    /** @return list<string> */
    private static function strings(mixed $values): array
    {
        if (!is_array($values) || !array_is_list($values)) {
            return [];
        }

        return array_values(array_filter($values, 'is_string'));
    }
}
