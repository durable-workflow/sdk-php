<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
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
        yield 'service call without a key' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->serviceOperation('endpoint', 'service',
            'operation', $value), 'The service operation'];
        yield 'stream item' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->appendWorkflowStream('stream',
            [new WorkflowStreamAppendItem($value)]), 'The stream item'];
        yield 'group member' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->all([
            $context->deferActivity('first'), $context->deferActivity('work', [$value])]), 'The activity "work"'];
        yield 'race member' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->select([
            'first' => $context->deferTimer(5), 'second' => $context->deferChildWorkflow('child', [$value])]), 'The child workflow "child"'];
        yield 'compensation' => [static fn (WorkflowContext $context, mixed $value): mixed => $context->saga()->addCompensation('undo', [$value])
            ->compensate(new \RuntimeException('forward')), 'The activity "undo"'];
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

    /** @return iterable<string, array{Closure(WorkflowContext, string): mixed, string}> */
    public static function fields(): iterable
    {
        $retries = static fn (string $text): array => ['retry_policy' => ['max_attempts' => 2, 'non_retryable_error_types' => ['Declined', $text]]];
        yield 'activity' => [static fn (WorkflowContext $context, string $text): mixed => $context->activity('pay', [], ['queue' => $text]), 'The activity "pay" can\'t be sent, because JSON can\'t hold its field queue:'];
        yield 'local activity' => [static fn (WorkflowContext $context, string $text): mixed => $context->localActivity('pay', [], $retries($text)),
            'The local activity "pay" can\'t be sent, because JSON can\'t hold its field retry_policy.non_retryable_error_types.1:'];
        yield 'prepared local activity' => [static fn (WorkflowContext $context, string $text): mixed => $context->localActivity('pay', [], ['cancellation_policy' => 'try_cancel', ...$retries($text)]),
            'The local activity "pay" can\'t be sent, because JSON can\'t hold its field retry_policy.non_retryable_error_types.1:'];
        yield 'group of local activities' => [static fn (WorkflowContext $context, string $text): mixed => $context->all([static fn (): mixed => $context->localActivity($text)]),
            'The local activity can\'t be sent, because JSON can\'t hold its field activity_type:'];
        yield 'the name of an attribute' => [static fn (WorkflowContext $context, string $text): mixed => $context->upsertSearchAttributes([$text => 'x']),
            'The step upsert_search_attributes can\'t be sent, because JSON can\'t hold its field attributes:'];
    }

    /** @param Closure(WorkflowContext, string): mixed $step */
    #[DataProvider('fields')]
    public function testATextThatJsonCannotHoldFailsTheTaskAndNamesItsField(Closure $step, string $message): void
    {
        $refused = self::refusal(static fn (WorkflowContext $context): mixed => $step($context, "caf\xe9"));
        self::assertStringStartsWith($message, $refused->getMessage());
        self::assertSame('payload_encode_failed', $refused->reason);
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
        yield 'too deep' => [AvroDecodeLimitsTest::nested(AvroPayloadCodec::MAX_DEPTH + 1), 'nesting_limit_exceeded'];
    }
}
