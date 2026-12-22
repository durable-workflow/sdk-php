<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\WorkflowContext;

/** What code records in a cancelled scope before the cancellation leaves it (sdk-php#819), recorded on Native 3.74.0. */
final class NativeScopeLeaveScenario
{
    public const WORKFLOW = 'golden.native-scope-leave';

    public const STEP = 'golden.scope-leave-step';

    /**
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(array $history, array $input, array $task): array
    {
        return NativeCancellationScopeScenario::replayWith(self::workflow(...), CancellationScopeCapability::version1WithWaits(),
            $history, $input, $task);
    }

    /** The scope cancels itself, waits, and records something of the given kind when the cancellation arrives. */
    public static function workflow(WorkflowContext $context, string $kind): string
    {
        $record = static fn (): mixed => match ($kind) {
            'side-effect' => $context->sideEffect(static fn (): string => 'leaving'),
            'version' => $context->getVersion('leaving', 1, 2),
            'memo' => $context->upsertMemo(['left' => 'yes']),
            'attributes' => $context->upsertSearchAttributes(['left' => 'yes']),
        };
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $record): void {
                $scope->cancel('own request');
                try {
                    $context->sleep(300);
                } catch (WorkflowCancelled $cancelled) {
                    $record();
                    throw $cancelled;
                }
            });
        } catch (WorkflowCancelled) {
            return 'caught '.$context->activity(self::STEP, ['after']);
        }

        return 'ended';
    }
}
