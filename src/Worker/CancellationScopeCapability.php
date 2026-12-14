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
 */
final class CancellationScopeCapability
{
    public const CAPABILITY = 'cancellation_scopes';

    public const VERSION = 1;

    public const REQUEST_COMMAND = 'request_scope_cancellation';

    /**
     * @param list<string> $memberKinds
     * @param list<string> $activityCancellationPolicies
     * @param list<string> $childCancellationPolicies
     */
    private function __construct(
        public readonly array $memberKinds,
        public readonly array $activityCancellationPolicies,
        public readonly array $childCancellationPolicies,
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

        return new self(
            self::strings($descriptor['member_kinds'] ?? null),
            self::strings($descriptor['activity_cancellation_policies'] ?? null),
            self::strings($descriptor['child_cancellation_policies'] ?? null),
        );
    }

    /** A test or offline replay descriptor equal to the published version 1 block. */
    public static function version1(): self
    {
        return new self(['activity', 'timer', 'child_workflow'], ['try_cancel', 'wait_cancellation_completed'],
            ['try_cancel', 'wait_cancellation_completed', 'abandon']);
    }

    public function admitsMember(string $kind): bool
    {
        return in_array($kind, $this->memberKinds, true);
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
