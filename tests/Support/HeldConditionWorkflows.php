<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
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

    /**
     * Workflows that are cancelled at the call after a wait that holds. Each returns the call that
     * received the cancellation, and an activity that ran afterwards.
     *
     * @return array<string, Closure(WorkflowContext): mixed>
     */
    public static function cancelled(): array
    {
        $run = self::cancelledRun(...);
        $scope = static fn (Closure $body): Closure => self::cancelledScope(
            static function (WorkflowContext $context, string &$reached, CancellationScope $scope) use ($body): void {
                $scope->cancel(cleanupTimeoutSeconds: 900);
                $body($context, $reached);
            });
        $calls = static fn (?string $first, ?string $second): Closure => static function (WorkflowContext $context, string &$reached) use ($first, $second): void {
            $reached = 'held';
            $context->waitCondition(self::holds(), $first);
            $reached = 'next';
            $context->waitCondition(self::never(), $second);
        };
        $timer = static function (WorkflowContext $context, string &$reached): void {
            $reached = 'held';
            $context->waitCondition(self::holds());
            $reached = 'next';
            $context->sleep(600);
        };

        return [
            'cancel-run-own-keys' => $run($calls('first', 'second')),
            'cancel-run-same-key' => $run($calls('ready', 'ready')),
            'cancel-run-no-key' => $run($calls(null, null)),
            'cancel-run-timer' => $run($timer),
            'cancel-scope-own-keys' => $scope($calls('first', 'second')),
            'cancel-scope-same-key' => $scope($calls('ready', 'ready')),
            'cancel-scope-no-key' => $scope($calls(null, null)),
            'cancel-scope-timer' => $scope($timer),
        ];
    }

    /**
     * Workflows whose wait gets a `go` signal that leaves it false, in a run with a cancellation
     * scope. The `cancel-` ones are then cancelled: by the workflow, by an update handler, or as a run.
     *
     * @return array<string, Closure(WorkflowContext): mixed>
     */
    public static function reopened(): array
    {
        $signals = static fn (WorkflowContext $context, int $count): Closure => static fn (): bool => count($context->signals('go')) >= $count;
        $wait = static fn (?string $key, ?int $timeout): Closure => static function (WorkflowContext $context, string &$reached) use ($signals, $key, $timeout): void {
            $reached = 'wait';
            $context->waitCondition($signals($context, 2), $key, $timeout);
            $reached = 'done';
        };
        $never = static function (WorkflowContext $context, string &$reached): void {
            $reached = 'wait';
            $context->waitCondition(self::never(), 'ready');
        };
        $work = static fn (WorkflowContext $context): mixed => $context->cancellationScope(
            static fn (): mixed => $context->activity('echo', ['work']));

        return [
            'key' => self::cancelledScope($wait('ready', null)),
            'no-key' => self::cancelledScope($wait(null, null)),
            'timeout' => self::cancelledScope($wait('ready', 600)),
            'two-waits' => self::cancelledScope(static function (WorkflowContext $context, string &$reached) use ($signals): void {
                $reached = 'first';
                $context->waitCondition($signals($context, 1), 'ready');
                $reached = 'second';
                $context->waitCondition($signals($context, 2), 'ready');
                $reached = 'done';
            }),
            'before-scope' => static function (WorkflowContext $context) use ($signals, $work): array {
                return [$context->waitCondition($signals($context, 2), 'ready'), $work($context)];
            },
            'after-scope' => static function (WorkflowContext $context) use ($signals, $work): array {
                return [$work($context), $context->waitCondition($signals($context, 2), 'ready')];
            },
            'cancel-next-wait' => self::cancelledScope(static function (WorkflowContext $context, string &$reached, CancellationScope $scope) use ($signals): void {
                $reached = 'first';
                $context->waitCondition($signals($context, 2), 'ready');
                $scope->cancel(cleanupTimeoutSeconds: 900);
                $reached = 'second';
                $context->waitCondition(self::never(), 'ready');
            }),
            'cancel-next-timer' => self::cancelledScope(static function (WorkflowContext $context, string &$reached, CancellationScope $scope) use ($signals): void {
                $reached = 'first';
                $context->waitCondition($signals($context, 2));
                $scope->cancel(cleanupTimeoutSeconds: 900);
                $reached = 'second';
                $context->sleep(600);
            }),
            'cancel-update' => self::cancelledScope($never),
            'cancel-run' => self::cancelledRun($never),
        ];
    }

    /** @param Closure(WorkflowContext, string): void $body */
    private static function cancelledRun(Closure $body): Closure
    {
        return static function (WorkflowContext $context) use ($body): array {
            $reached = 'start';
            try {
                $body($context, $reached);
            } catch (WorkflowCancelled) {
                $reached .= ' cancelled';
            }

            return [$reached, $context->cancellationShield(static fn () => $context->activity('echo', ['cleanup']))];
        };
    }

    /** @param Closure(WorkflowContext, string, CancellationScope): void $body */
    private static function cancelledScope(Closure $body): Closure
    {
        return static function (WorkflowContext $context) use ($body): array {
            $reached = 'start';
            try {
                $context->cancellationScope(static function (CancellationScope $scope) use ($context, $body, &$reached): void {
                    $body($context, $reached, $scope);
                });
            } catch (WorkflowCancelled) {
                $reached .= ' cancelled';
            }

            return [$reached, $context->activity('echo', ['after'])];
        };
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
