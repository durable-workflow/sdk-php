<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Somebody deploys a mistake that the Server refuses, or records differently, while runs are open. They wait for corrected
 * code, so the workflow gets no error that could end it (.github#989).
 */
final class MistakesInNewCodeTest extends TestCase
{
    /** @return iterable<string, array{Closure(WorkflowContext): mixed, string, array<string, mixed>}> the step, and what history has in its place */
    public static function mistakes(): iterable
    {
        yield 'activity' => [static fn (WorkflowContext $x): mixed => $x->activity('charge '), 'ActivityScheduled', ['activity_type' => 'charge']];
        yield 'child workflow' => [static fn (WorkflowContext $x): mixed => $x->childWorkflow('ship '), 'ChildWorkflowScheduled',
            ['child_workflow_type' => 'ship', 'child_workflow_instance_id' => 'w', 'child_workflow_run_id' => 'r']];
        yield 'change ID' => [static fn (WorkflowContext $x): mixed => $x->patched('new '), 'VersionMarkerRecorded',
            ['change_id' => 'new', 'version' => 1, 'min_supported' => -1, 'max_supported' => 1]];
        yield 'version range' => [static fn (WorkflowContext $x): mixed => $x->getVersion('new', 3, 2), 'VersionMarkerRecorded',
            ['change_id' => 'new', 'version' => 1, 'min_supported' => -1, 'max_supported' => 1]];
    }

    /**
     * @param Closure(WorkflowContext): mixed $step
     * @param array<string, mixed> $payload
     */
    #[DataProvider('mistakes')]
    public function testAnOpenRunWaitsForCorrectedCode(Closure $step, string $event, array $payload): void
    {
        $this->expectException(NonDeterministicWorkflow::class);
        (new Replayer(new AvroPayloadCodec()))->replay($step, [['event_type' => $event, 'payload' => ['sequence' => 1, ...$payload]]], [], 'queue');
    }

    public function testANewStepIsLeftToTheServer(): void
    {
        $sent = static fn (Closure $step): array => (new Replayer(new AvroPayloadCodec()))->replay($step, [], [], 'queue')->commands[0];

        self::assertSame('', $sent(static fn (WorkflowContext $x): mixed => $x->activity(''))['activity_type']);
        self::assertSame(['max_attempts' => true], $sent(static fn (WorkflowContext $x): mixed => $x->activity('charge', options: ['retry_policy' => ['max_attempts' => true]]))['retry_policy']);
        self::assertSame(['max_attempts' => '1e1', 'backoff_seconds' => [null]], $sent(static fn (WorkflowContext $x): mixed => $x->childWorkflow('ship',
            options: ['retry_policy' => ['max_attempts' => '1e1', 'backoff_seconds' => [null]]]))['retry_policy']);
    }

    public function testNumbersInAChildsRetryPolicyBecomeIntegers(): void
    {
        $command = (new Replayer(new AvroPayloadCodec()))->replay(static fn (WorkflowContext $x): mixed => $x->childWorkflow('ship',
            options: ['retry_policy' => ['max_attempts' => ' 3', 'backoff_seconds' => [0, 2.0, '5'], 'non_retryable_error_types' => ['Declined', '']]]), [], [], 'queue')->commands[0];

        self::assertSame(['max_attempts' => 3, 'backoff_seconds' => [0, 2, 5], 'non_retryable_error_types' => ['Declined', '']], $command['retry_policy']);
    }
}
