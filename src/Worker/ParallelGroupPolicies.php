<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** @internal What all() and parallel() do when a member fails. */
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

    /** @return array{supported: true, version: 1, policies: non-empty-list<string>} */
    public static function descriptor(): array
    {
        return ['supported' => true, 'version' => 1, 'policies' => self::NAMES];
    }
}
