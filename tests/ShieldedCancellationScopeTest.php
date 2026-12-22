<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DateTimeImmutable;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\NativeShieldedScopeScenario;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\ScopedCancellationContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A shield holds back cancellations from outside it, and a scope opened inside it can still be cancelled
 * (sdk-php#814). The recorded runs are in the replay corpus, as `native-shielded-scope-*`.
 */
final class ShieldedCancellationScopeTest extends TestCase
{
    /** @param callable(WorkflowContext): mixed $workflow */
    #[DataProvider('openings')]
    public function testAScopeOpensOutsideItsParentsCancellationOnlyIfAShieldBeganBetweenThem(callable $workflow, bool $shieldParent): void
    {
        // The parent scope A is recorded; the next opening is the one in question.
        $opening = $this->replay($workflow, [self::event(1, 'WorkflowStarted', []), self::event(2, 'CancellationScopeOpened', [
            'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run', 'sequence' => 1, 'scope_id' => 'A',
            'parent_scope_id' => 'root', 'shield_parent' => false])])
            ->cancellationScopeOpening;

        self::assertSame('A', $opening?->parentScopeId);
        self::assertSame($shieldParent, $opening->shieldParent);
    }

    public static function openings(): iterable
    {
        $b = static fn (WorkflowContext $w, bool $shieldParent = false): mixed => $w->cancellationScope(static fn (): int => 1, $shieldParent);
        yield 'A > B' => [static fn (WorkflowContext $w): mixed => $w->cancellationScope(static fn (): mixed => $b($w)), false];
        yield 'A > B, asked for' => [static fn (WorkflowContext $w): mixed => $w->cancellationScope(static fn (): mixed => $b($w, true)), true];
        yield 'shield > A > B' => [static fn (WorkflowContext $w): mixed => $w->cancellationShield(static fn (): mixed => $w->cancellationScope(
            static fn (): mixed => $b($w))), false];
        yield 'A > shield > B' => [static fn (WorkflowContext $w): mixed => $w->cancellationScope(static fn (): mixed => $w->cancellationShield(
            static fn (): mixed => $b($w))), true];
        yield 'shield > A > shield > B' => [static fn (WorkflowContext $w): mixed => $w->cancellationShield(static fn (): mixed => $w->cancellationScope(
            static fn (): mixed => $w->cancellationShield(static fn (): mixed => $b($w)))), true];
        yield 'A > a shield that ended > B' => [static fn (WorkflowContext $w): mixed => $w->cancellationScope(static function () use ($w, $b): mixed {
            $w->cancellationShield(static fn (): int => 1);

            return $b($w);
        }), false];
    }

    public function testARunWaitingSinceAnEarlierWorkerGetsItsScopesCancellationWhileTheCleanupTimeLasts(): void
    {
        ['history' => $history, 'workflow' => $recorded] = self::recorded('before-own');
        $deadline = null;
        foreach ($history as $event) {
            if ($event['event_type'] === 'CancellationScopeRequested') {
                $deadline = ScopedCancellationContext::fromArray($event['payload']['cancellation'])->deadline();
            }
        }
        self::assertInstanceOf(DateTimeImmutable::class, $deadline);
        $workflow = static fn (WorkflowContext $context): string => NativeShieldedScopeScenario::workflow($context, 'own');

        self::assertNotNull($this->replay($workflow, $history, $recorded['task'], $deadline->modify('-1 second'))->cancellationScopeDelivery);
        // The Server refuses every task that delivers later (server#2054). Without the delivery, the run goes on.
        $late = $this->replay($workflow, $history, $recorded['task'], $deadline);
        self::assertNull($late->cancellationScopeDelivery);
        self::assertSame([], $late->commands);
    }

    public function testAShieldInsideAScopeStillHoldsTheScopesOwnCancellationBack(): void
    {
        ['history' => $history, 'workflow' => $recorded] = json_decode((string) file_get_contents(
            __DIR__.'/fixtures/shielded-scopes/scope-of-a-held-shield.json'), true, flags: JSON_THROW_ON_ERROR);
        $workflow = static fn (WorkflowContext $context): string => NativeShieldedScopeScenario::workflow($context, 'held');

        // The step in the shield is still running, so nothing is delivered yet.
        $waiting = $this->replay($workflow, array_slice($history, 0, 7), $recorded['task']);
        self::assertNull($waiting->cancellationScopeDelivery);
        self::assertSame([], $waiting->commands);
        self::assertSame(['complete_workflow'], array_column($this->replay($workflow, $history, $recorded['task'])->commands, 'type'));
    }

    public function testARunThatAnEarlierWorkerCancelledStillReplays(): void
    {
        // The earlier worker requested the scope's cancellation too, and never delivered it.
        ['history' => $history, 'workflow' => $recorded] = json_decode((string) file_get_contents(
            __DIR__.'/fixtures/shielded-scopes/run-cancelled-on-an-earlier-worker.json'), true, flags: JSON_THROW_ON_ERROR);

        // It ends with the run's own cancellation, not with a scope's.
        try {
            $this->replay(static fn (WorkflowContext $context): string => NativeShieldedScopeScenario::workflow($context, 'run'),
                $history, $recorded['task']);
            self::fail('The run was cancelled.');
        } catch (WorkflowCancelled $cancelled) {
            self::assertSame('ActivityCompleted', $history[9]['event_type']);
            self::assertSame($history[4]['payload']['workflow_command_id'], $cancelled->requestId);
        }
    }

    public function testCodeInTheCancelledScopeSeesItsCancellationAndNeedsItsOwnShieldForCleanup(): void
    {
        ['history' => $history, 'workflow' => $recorded] = self::recorded('own');
        $delivered = array_search('CancellationScopeDelivered', array_column($history, 'event_type'), true);
        $seen = new \ArrayObject();
        $this->replay(static fn (WorkflowContext $context): mixed => $context->cancellationShield(
            static fn (): mixed => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $seen): void {
                $context->throwIfCancellationRequested();
                $scope->cancel('own request');
                try {
                    $context->sleep(300);
                } catch (WorkflowCancelled $cancelled) {
                    $seen['context'] = $context->cancellationContext()?->scopeId === $scope->id && $cancelled->context?->scopeId === $scope->id;
                    $context->cancellationShield($context->throwIfCancellationRequested(...));
                    try {
                        $context->throwIfCancellationRequested();
                    } catch (WorkflowCancelled) {
                        $seen['thrown again'] = true;
                    }
                }
            })), array_slice($history, 0, $delivered + 1), $recorded['task']);

        self::assertSame(['context' => true, 'thrown again' => true], $seen->getArrayCopy());
    }

    /**
     * @param callable(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function replay(callable $workflow, array $history, array $task = [], ?DateTimeImmutable $now = null): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue', [
            'workflow_type' => 'shielded', 'workflow_id' => 'workflow', 'run_id' => 'run', ...$task,
        ], allowCancellationScopeAuthoring: true, replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true,
            cancellationScopes: CancellationScopeCapability::version1WithWaits(), now: $now);
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => "event-{$sequence}", 'namespace' => 'default', 'sequence' => $sequence, 'event_type' => $type, 'payload' => $payload];
    }

    /** @return array{history: list<array<string, mixed>>, workflow: array<string, mixed>} */
    private static function recorded(string $mode): array
    {
        return json_decode((string) file_get_contents(__DIR__."/fixtures/replay-regressions/native-shielded-scope-{$mode}.json"), true,
            flags: JSON_THROW_ON_ERROR);
    }
}
