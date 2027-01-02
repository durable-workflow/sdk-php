<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A scope is cancelled, and the workflow awaits a step: in the scope, in its cleanup, and after the scope. */
final class AwaitedAtTheCancellationWorkflow
{
    /** What these three awaits gave. The step is a child workflow, or one that lost a race. It ends just before the cancellation arrives, or later. */
    public const SEEN = [
        'child of the scope, ended' => ['cancelled', 'cancelled', 'cancelled'],
        'loser of the scope, ended' => ['cancelled', 'cancelled', 'cancelled'],
        'child of the scope, ended, while the workflow waits for a timer' => ['cancelled', 'ended', 'ended'],
        'child of the run, ended' => ['cancelled', 'ended', 'ended'],
        'loser of the run, ended' => ['cancelled', 'ended', 'ended'],
        'child of the run, open' => ['cancelled', 'ended', 'ended'],
        'loser of the run, open' => ['cancelled', 'ended', 'ended'],
        'child of the scope around it, open' => ['cancelled', 'ended', 'ended'],
        'loser of the scope around it, open' => ['cancelled', 'ended', 'ended'],
        'child of the run, open, while an update cancels the scope' => ['cancelled', 'ended', 'ended'],
    ];

    /** @var int<0, max> in microseconds */
    public static int $pause = 2_500_000;

    /** @return list<string> */
    public static function run(WorkflowContext $context, string $form): array
    {
        $seen = [];
        $see = static function (\Closure $await) use (&$seen): void {
            try {
                $seen[] = $await() === 'ended' ? 'ended' : 'nothing';
            } catch (WorkflowCancelled) {
                $seen[] = 'cancelled';
            }
        };
        $step = null;
        $start = static function () use ($context, $form, &$step): void {
            $seconds = match (true) {
                !str_contains($form, 'ended') => 7,
                str_starts_with($form, 'loser') => 3, // The race takes a second.
                default => 2,
            };
            $step = str_starts_with($form, 'loser')
                ? $context->select(['child' => $context->deferChildWorkflow('brief', [$seconds]), 'timer' => $context->deferTimer(1)])->handles['child']
                : $context->startChildWorkflow('brief', [$seconds]);
        };
        $body = static function (CancellationScope $scope) use ($context, $form, $see, $start, &$step): void {
            if (!str_contains($form, 'an update')) {
                $scope->cancel('enough', 60);
            }
            $context->cancellationShield(static function () use ($context, $form, $start): void {
                if (str_contains($form, 'of the scope,')) {
                    $start();
                }
                $context->sleep(1);
            });
            if (str_contains($form, 'ended')) {
                usleep(self::$pause); // The child ends in another worker while this task runs.
            }
            $see(static fn (): mixed => str_ends_with($form, 'timer') ? $context->sleep(30) : $step->await());
            $context->cancellationShield(static fn () => $see(static fn (): mixed => $step->await()));
        };
        if (str_contains($form, 'of the run')) {
            $start();
        }
        $inner = static function () use ($context, $body): void {
            try {
                $context->cancellationScope($body);
            } catch (WorkflowCancelled) {
            }
        };
        if (str_contains($form, 'around it')) {
            $context->cancellationScope(static function () use ($start, $inner): void {
                $start();
                $inner();
            });
        } else {
            $inner();
        }
        $see(static fn (): mixed => $step->await());

        return $seen;
    }
}
