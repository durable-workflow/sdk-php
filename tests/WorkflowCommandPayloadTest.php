<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\UnencodableStep;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkflowCommandPayloadTest extends TestCase
{
    /** @return iterable<string, array{Closure(WorkflowContext, mixed): mixed, string}> */
    public static function steps(): iterable
    {
        yield 'activity' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->activity('work', [$value]), 'The activity "work"'];
        yield 'prepared activity' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->deferActivity('work', [$value]), 'The activity "work"'];
        yield 'local activity' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->localActivity('work', [$value]), 'The local activity "work"'];
        yield 'child' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->childWorkflow('child', [$value]), 'The child workflow "child"'];
        yield 'prepared child' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->deferChildWorkflow('child', [$value]), 'The child workflow "child"'];
        yield 'started child' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->startChildWorkflow('child', [$value]), 'The child workflow "child"'];
        yield 'external signal' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->signalExternalWorkflow('target', 'received', [$value]),
            'The step signal_external_workflow "received"'];
        yield 'continue as new' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->continueAsNew([$value]), 'The step continue_as_new'];
        yield 'memo' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->upsertMemo(['entry' => $value]), 'The memo'];
        yield 'service call' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->serviceOperation('endpoint', 'service', 'operation', $value,
            ['idempotency_key' => 'example']), 'The step '];
        yield 'side effect' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->sideEffect(static fn (): mixed => $value), 'The step record_side_effect'];
    }

    /** @param Closure(WorkflowContext, mixed): mixed $step */
    #[DataProvider('steps')]
    public function testAStepWithAValueThatNoPayloadHoldsFailsTheTaskEvenIfTheErrorIsCaught(Closure $step, string $name): void
    {
        foreach (self::invalidValues() as [$value, $reason]) {
            $refused = self::refusal(static function (WorkflowContext $context) use ($step, $value): string {
                try {
                    $step($context, $value);
                } catch (\Throwable) {
                }

                return 'caught';
            });
            self::assertStringStartsWith($name, $refused->getMessage());
            self::assertStringContainsString($reason, $refused->getMessage());
            self::assertSame('payload_encode_failed', $refused->reason);
        }
    }

    public function testTheWorkflowsResultFailsTheTaskToo(): void
    {
        self::assertStringStartsWith("The workflow's result", self::refusal(static fn (WorkflowContext $context): object => new \stdClass())->getMessage());
    }

    /** Only the SDK's own codec is known to leave the value out of its errors. */
    public function testAnotherCodecsErrorIsOnlyNamed(): void
    {
        $refused = new UnencodableStep('The step', new \RuntimeException('private'));
        self::assertStringNotContainsString('private', $refused->getMessage());
        self::assertStringContainsString('RuntimeException', $refused->getMessage());
    }

    /** @param Closure(WorkflowContext): mixed $workflow */
    private static function refusal(Closure $workflow): UnencodableStep
    {
        try {
            (new Replayer(new AvroPayloadCodec()))->replay($workflow, [], [], 'workers', localActivityExecutor: static fn () => self::fail('The local activity ran.'));
        } catch (UnencodableStep $refused) {
            return $refused;
        }
        self::fail('The value was accepted.');
    }

    /** @return iterable<string, array{mixed, string}> */
    public static function invalidValues(): iterable
    {
        yield 'integer map key' => [[1 => 'a'], 'invalid_map_key'];
        yield 'invalid UTF-8' => ["\xff", 'invalid_utf8'];
        yield 'unsupported object' => [new \stdClass(), 'unsupported_value_type'];
    }
}
