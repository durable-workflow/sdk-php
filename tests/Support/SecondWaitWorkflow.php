<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\SelectionResult;
use DurableWorkflow\Worker\WorkflowContext;

/** A condition with a time limit takes part in a race, and the workflow awaits it after that (sdk-php#1022). */
final class SecondWaitWorkflow
{
    public const LIMIT = 3;

    /** What each form returns: the winner, then the result of each await(). */
    public const RESULTS = [
        'before the limit' => ['timer', false],
        'while the limit passes' => ['timer', false],
        'after the limit' => ['timer', false],
        'twice' => ['timer', false, false],
        'true after the limit' => ['timer', true],
        'in a cleanup' => ['timer', false],
        'in a cleanup, while the limit passes' => ['timer', false],
        'in a cleanup, after the limit' => ['timer', false],
        'in a cleanup, true after the limit' => ['timer', true],
        'the winner at once' => ['approved', true, true],
        'the winner in a cancelled scope' => ['approved', true, true],
    ];

    /** @var (Closure(string): void)|null takes longer than the time limit, once for each run */
    public static ?Closure $slow = null;

    /** @return list<mixed> */
    public static function run(WorkflowContext $context, string $form): array
    {
        if (!str_contains($form, 'in a c')) {
            return self::race($context, $form);
        }
        $result = [];
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $form, &$result): void {
                if ($form === 'the winner in a cancelled scope') {
                    $result = self::race($context, $form, $scope);

                    return;
                }
                $scope->cancel('enough');
                try {
                    $context->sleep(600);
                } finally {
                    $result = $context->cancellationShield(static fn (): array => self::race($context, $form));
                }
            });
        } catch (WorkflowCancelled) {
        }

        return $result;
    }

    /** @return list<mixed> */
    private static function race(WorkflowContext $context, string $form, ?CancellationScope $cancel = null): array
    {
        $signalled = static fn (): bool => $context->signals('go') !== [];
        $race = $context->select(['approved' => $context->deferCondition($signalled, 'approved', self::LIMIT), 'timer' => $context->deferTimer(str_starts_with($form, 'the winner') ? 600 : 1)]);
        if (str_ends_with($form, 'true after the limit')) {
            $context->waitCondition($signalled, 'signalled');
        } elseif (str_ends_with($form, 'after the limit')) {
            $context->sleep(self::LIMIT);
        } elseif (str_ends_with($form, 'while the limit passes') && self::$slow !== null) {
            (self::$slow)($context->workflowId);
        }
        $results = [$race->key];
        $cancel?->cancel('enough'); // The result is there, so the wait for it has nothing to cancel.
        for ($i = 1; $i < count(self::RESULTS[$form]); ++$i) {
            $results[] = $race->handles['approved']->await();
        }
        if ($cancel === null) {
            $context->sleep(1);
        }

        return $results;
    }
}
