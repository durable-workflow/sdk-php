<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** If the Server refuses a step, a local activity behind it can't be recorded and would run again with every try (durable-workflow/.github#1089). */
final class StepsBeforeALocalActivityTest extends TestCase
{
    /** @return iterable<string, array{callable(WorkflowContext): mixed, bool}> */
    public static function steps(): iterable
    {
        yield 'a search attribute' => [static fn (WorkflowContext $context): mixed => $context->upsertSearchAttributes(['Stage' => 'paid']), true];
        yield 'a memo' => [static fn (WorkflowContext $context): mixed => $context->upsertMemo(['stage' => 'paid']), true];
        yield 'a condition that already holds' => [static fn (WorkflowContext $context): mixed => $context->waitCondition(static fn (): bool => true), true];
        yield 'a change ID with a space at its end' => [static fn (WorkflowContext $context): mixed => $context->getVersion('fix ', 1, 2), true];
        yield 'a change ID with an invisible character at its start' => [static fn (WorkflowContext $context): mixed => $context->getVersion("\u{200B}fix", 1, 2), true];
        yield 'a version' => [static fn (WorkflowContext $context): mixed => $context->getVersion('fix the price', 1, 2), false];
        yield 'a patch' => [static fn (WorkflowContext $context): mixed => $context->patched('p'), false];
        yield 'a side effect' => [static fn (WorkflowContext $context): mixed => $context->sideEffect(static fn (): int => 1), false];
        yield 'a local activity' => [static fn (WorkflowContext $context): mixed => $context->localActivity('before'), false];
    }

    #[DataProvider('steps')]
    public function testTheServerTakesAStepThatItCanRefuseBeforeTheLocalActivityRuns(callable $step, bool $first): void
    {
        $ran = [];
        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context) use ($step): void {
            $step($context);
            $context->localActivity('after');
        }, [], [], 'queue', ['workflow_id' => 'steps', 'workflow_type' => 'steps', 'run_id' => 'run-1'],
            static function (string $type) use (&$ran): array { $ran[] = $type; return ['outcome' => 'completed', 'result' => null, 'attempts' => []]; }, canRecord: true);

        self::assertNull($result->terminalFailure, (string) $result->terminalFailure);
        self::assertSame($first, $result->recordFirst);
        self::assertSame(!$first, in_array('after', $ran, true));
    }
}
