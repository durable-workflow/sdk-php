<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that PHP SDK 3.70.0 recorded on Server 3.77.1. The fingerprints of the predicates are left out. */
final class RecordedWaitsTest extends TestCase
{
    /** @return iterable<string, array{string, Closure(WorkflowContext): mixed, mixed}> */
    public static function runs(): iterable
    {
        yield 'two signals leave a race open until its limit' => ['limited-condition-race', static fn (WorkflowContext $context): string => $context->select([
            'late' => $context->deferTimer(40),
            'approved' => $context->deferCondition(static fn (): bool => in_array(['yes'], $context->signals('go'), true), 'approved', 8),
        ])->key, 'approved'];
        yield 'a condition that lost its race is awaited' => ['awaited-lost-condition', static function (WorkflowContext $context): bool {
            $race = $context->select(['timer' => $context->deferTimer(1),
                'two' => $context->deferCondition(static fn (): bool => count($context->signals('go')) >= 2, 'two', 6)]);
            $context->waitCondition(static fn (): bool => count($context->signals('go')) >= 3, 'three');
            $held = $race->handles['two']->await();
            $context->sleep(8);

            return $context->activity('golden.activity-one', [$held]);
        }, true];
        yield 'every wait is decided when it begins' => ['decided-at-once', static function (WorkflowContext $context): array {
            $met = $context->waitCondition(static fn (): bool => true, 'met');
            $noTime = $context->waitCondition(static fn (): bool => false, 'no-time', 0);
            $race = $context->select(['late' => $context->deferTimer(60), 'now' => $context->deferCondition(static fn (): bool => true, 'now')])->key;
            $both = $context->all([$context->deferCondition(static fn (): bool => true, 'one'), $context->deferCondition(static fn (): bool => true, 'two')]);
            $mixed = $context->all([$context->deferCondition(static fn (): bool => true, 'at-once'), $context->deferTimer(1)]);

            return [$met, $noTime, $race, $both, $mixed, $context->activity('golden.activity-one', ['end'])];
        }, [true, false, 'now', [true, true], [true, null], 'end']];
    }

    /** @param Closure(WorkflowContext): mixed $workflow */
    #[DataProvider('runs')]
    public function testARunReplaysFromEveryPointToItsResult(string $name, Closure $workflow, mixed $expected): void
    {
        $run = json_decode((string) file_get_contents(__DIR__.'/fixtures/recorded-waits/sdk-3.70.0.json'), true, flags: JSON_THROW_ON_ERROR)[$name];
        self::assertSame('WorkflowCompleted', array_pop($run['history'])['event_type']);
        $replay = static fn (int $length): ReplayResult => (new Replayer(new AvroPayloadCodec()))->replay($workflow, array_slice($run['history'], 0, $length), [],
            'waits', ['workflow_id' => $run['workflow_id'], 'workflow_type' => 'golden.'.$name, 'run_id' => $run['run_id']]);
        for ($length = 2; $length < count($run['history']); ++$length) {
            $replay($length);
        }
        $commands = $replay(count($run['history']))->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame($expected, (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }
}
