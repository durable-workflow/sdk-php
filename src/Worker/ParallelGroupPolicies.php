<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use InvalidArgumentException;

/** @internal Version 1 of the Server's parallel-group discovery and registration contract. */
final class ParallelGroupPolicies
{
    public const CAPABILITY = 'parallel_group_policies';
    public const FIELD = 'parallel_group_policy';
    public const PROPAGATE = 'propagate';
    public const CANCEL_REMAINING = 'cancel_remaining';
    public const SETTLE = 'settle';

    private const NAMES = [self::PROPAGATE, self::CANCEL_REMAINING, self::SETTLE];

    public static function supports(mixed $policy): bool
    {
        return in_array($policy, self::NAMES, true);
    }

    /** @param array<mixed> $policies
     *  @return list<string>
     */
    public static function canonical(array $policies): array
    {
        $requested = [];
        foreach ($policies as $policy) {
            if (!is_string($policy) || !self::supports($policy) || isset($requested[$policy])) {
                throw new InvalidArgumentException('parallel_group_policies requires distinct version 1 policy names.');
            }
            $requested[$policy] = true;
        }

        return array_values(array_filter(self::NAMES, static fn (string $name): bool => isset($requested[$name])));
    }

    /** @return non-empty-list<string> */
    public static function readDescriptor(mixed $descriptor): array
    {
        if (!is_array($descriptor) || count($descriptor) !== 3 || ($descriptor['supported'] ?? null) !== true
            || ($descriptor['version'] ?? null) !== 1 || !is_array($descriptor['policies'] ?? null)
            || !array_is_list($descriptor['policies']) || $descriptor['policies'] === []) {
            throw new InvalidArgumentException('parallel_group_policies has an invalid version 1 descriptor.');
        }

        $policies = self::canonical($descriptor['policies']);
        if ($policies === []) {
            throw new InvalidArgumentException('parallel_group_policies has an invalid version 1 descriptor.');
        }

        return $policies;
    }

    /** @param non-empty-list<string> $policies
     *  @return array{supported: true, version: 1, policies: non-empty-list<string>}
     */
    public static function descriptor(array $policies): array
    {
        return ['supported' => true, 'version' => 1, 'policies' => $policies];
    }
}
