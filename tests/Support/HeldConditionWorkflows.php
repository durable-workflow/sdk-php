<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Worker\ParallelOutcome;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Workflows with a wait that already holds when it is reached, so it records nothing (#771).
 *
 * The histories in tests/fixtures/held-conditions were recorded from this file by released SDKs.
 * Their fingerprints hash the predicates' source, and before 3.10 the whole source lines, so keep
 * every predicate as it is, on its own line. Workflows of the group-* kind end on a wait for the
 * signal "go", which shows that the group finished.
 */
final class HeldConditionWorkflows
{
    /** @return array<string, Closure(WorkflowContext): mixed> */
    public static function all(): array
    {
        return [
            'no-key' => static function (WorkflowContext $context): array {
                $held = $context->waitCondition(self::holds());
                $signalled = $context->waitCondition(self::signals($context, 1));

                return [$held, $signalled, $context->activity('echo', ['after'])];
            },
            'same-key' => static function (WorkflowContext $context): array {
                $held = $context->waitCondition(self::holds(), 'ready');
                $signalled = $context->waitCondition(self::signals($context, 1), 'ready');

                return [$held, $signalled, $context->activity('echo', ['after'])];
            },
            'own-keys' => static function (WorkflowContext $context): array {
                $held = $context->waitCondition(self::holds(), 'first');
                $signalled = $context->waitCondition(self::signals($context, 1), 'second');

                return [$held, $signalled, $context->activity('echo', ['after'])];
            },
            'zero-timeout' => static function (WorkflowContext $context): array {
                $expired = $context->waitCondition(self::never(), null, 0);
                $signalled = $context->waitCondition(self::signals($context, 1));

                return [$expired, $signalled, $context->activity('echo', ['after'])];
            },
            'later-timeout' => static function (WorkflowContext $context): array {
                $held = $context->waitCondition(self::holds());
                $expired = $context->waitCondition(self::never(), null, 2);

                return [$held, $expired, $context->activity('echo', ['after'])];
            },
            'alternating' => static function (WorkflowContext $context): array {
                return [
                    $context->waitCondition(self::holds()),
                    $context->waitCondition(self::signals($context, 1)),
                    $context->waitCondition(self::holds()),
                    $context->waitCondition(self::signals($context, 2)),
                ];
            },
            'loop' => static function (WorkflowContext $context): array {
                $results = [];
                foreach ([0, 0, 1, 2] as $count) {
                    $results[] = $context->waitCondition(self::signals($context, $count));
                }

                return $results;
            },
            'before-group' => static function (WorkflowContext $context): array {
                $held = $context->waitCondition(self::holds());

                return [$held, $context->all([
                    $context->deferCondition(self::signals($context, 1)),
                    $context->deferActivity('echo', ['member']),
                ])];
            },
            'group-first' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferCondition(self::holds(), 'a', 2),
                    $context->deferCondition(self::never(), 'b', 2),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-middle-no-key' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferCondition(self::never(), null, 2),
                    $context->deferCondition(self::holds(), null, 2),
                    $context->deferCondition(self::never(), null, 2),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-last-same-key' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferCondition(self::never(), 'ready', 2),
                    $context->deferCondition(self::holds(), 'ready', 2),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-timer' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferCondition(self::holds()),
                    $context->deferTimer(1),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-activity' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferActivity('echo', ['member']),
                    $context->deferCondition(self::holds(), 'a'),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-all-held' => static fn (WorkflowContext $context): array => [
                $context->all([
                    $context->deferCondition(self::holds()),
                    $context->deferCondition(self::holds()),
                ]),
                $context->all([
                    $context->deferCondition(self::signals($context, 1)),
                    $context->deferCondition(self::never(), null, 2),
                ]),
            ],
            'group-nested' => static fn (WorkflowContext $context): array => [
                $context->all([
                    static fn () => $context->all([
                        $context->deferCondition(self::holds()),
                        $context->deferActivity('echo', ['member']),
                    ]),
                    static fn () => $context->all([
                        $context->deferCondition(self::holds()),
                    ]),
                    $context->deferTimer(1),
                ]),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-settle' => static fn (WorkflowContext $context): array => [
                array_map(static fn (ParallelOutcome $outcome): mixed => $outcome->value, $context->all([
                    $context->deferCondition(self::holds(), 'a'),
                    $context->deferTimer(1),
                    $context->deferActivity('echo', ['member']),
                ], 'settle')),
                $context->waitCondition(self::signals($context, 1), 'end'),
            ],
            'group-loop' => static function (WorkflowContext $context): array {
                $results = [];
                foreach ([1, 2] as $count) {
                    $results[] = $context->all([
                        $context->deferCondition(self::holds()),
                        $context->deferCondition(self::signals($context, $count)),
                        $context->deferCondition(self::holds()),
                    ]);
                }

                return $results;
            },
        ];
    }

    private static function holds(): Closure
    {
        return static fn (): bool => true;
    }

    private static function never(): Closure
    {
        return static fn (): bool => false;
    }

    private static function signals(WorkflowContext $context, int $count): Closure
    {
        return static fn (): bool => count($context->signals('go')) >= $count;
    }
}
