<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\SagaCompensationFailed;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/**
 * Holds Saga to the formal compensation model (durable-workflow/server#1840).
 *
 * The Lean model in the server's formal/DurableWorkflow/Compensation proves the
 * order a saga unwinds in: reverse registration order with none skipped, a stop
 * at the first failure, the failure named by its registration order, and a
 * single unwind whose result a repeated compensation returns.
 * fixtures/formal/compensation-v1.json is the model's
 * `lake exe vectors compensation` output, copied from the server's
 * formal/vectors; copy it again when it changes. PHP has no ContinueOnError,
 * so that scenario is skipped.
 */
final class FormalCompensationTest extends TestCase
{
    private const VECTORS = __DIR__.'/fixtures/formal/compensation-v1.json';

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function scenarios(): iterable
    {
        /** @var array{fixture_schema: string, scenarios: list<array<string, mixed>>} $vectors */
        $vectors = json_decode((string) file_get_contents(self::VECTORS), true, flags: JSON_THROW_ON_ERROR);
        self::assertSame('durable-workflow.formal-compensation/v1', $vectors['fixture_schema']);
        foreach ($vectors['scenarios'] as $scenario) {
            if ($scenario['continue_on_error'] !== true) {
                yield (string) $scenario['id'] => [$scenario];
            }
        }
    }

    /** @param array<string, mixed> $scenario */
    #[DataProvider('scenarios')]
    public function testSagaFollowsTheFormalCompensationModel(array $scenario): void
    {
        /** @var list<array<string, mixed>> $steps */
        $steps = $scenario['steps'];
        $names = [];
        foreach ($steps as $step) {
            if ($step['op'] === 'add') {
                $names[] = (string) $step['name'];
            }
        }
        $fails = [];
        foreach ($steps as $step) {
            if ($step['op'] === 'compensate' && $fails === []) {
                $fails = $step['fails'];
            }
        }

        // Replay the workflow turn by turn: each compensation it schedules
        // completes, or fails when its registration order is listed.
        $history = [];
        $ran = [];
        $outcomes = [];
        for ($turn = 0; ; $turn++) {
            self::assertLessThan(16, $turn, 'the saga never finished');
            $outcomes = [];
            $commands = array_values(array_filter(
                (new Replayer(new AvroPayloadCodec()))
                    ->replay(self::workflow($steps, $outcomes), $history, [], 'formal-workers')->commands,
                static fn (array $command): bool => ($command['type'] ?? null) === 'schedule_activity',
            ));
            if ($commands === []) {
                break;
            }
            self::assertCount(1, $commands, 'one compensation at a time');
            $activityType = (string) $commands[0]['activity_type'];
            $order = array_search($activityType, $names, true) + 1;
            $ran[] = $order;
            $history[] = in_array($order, $fails, true)
                ? self::event('ActivityFailed', count($history) + 1, $activityType)
                : self::event('ActivityCompleted', count($history) + 1, $activityType);
        }

        foreach ($steps as $index => $step) {
            $at = sprintf('%s step %d', $scenario['id'], $index);
            if ($step['op'] === 'add') {
                self::assertSame($step['expect'], $outcomes[$index], $at);
            } else {
                // Compensations run only in the first pass, so every
                // compensation reports the run so far.
                self::assertSame($step['expect_ran'], $ran, $at);
                self::assertSame($step['expect_failed'], $outcomes[$index], $at);
            }
        }
    }

    /**
     * @param list<array<string, mixed>> $steps
     * @param array<int, mixed> $outcomes
     */
    private static function workflow(array $steps, array &$outcomes): callable
    {
        return static function (WorkflowContext $context) use ($steps, &$outcomes): string {
            $saga = $context->saga();
            $cause = new RuntimeException('forward step failed');
            foreach ($steps as $index => $step) {
                if ($step['op'] === 'add') {
                    try {
                        $saga->addCompensation((string) $step['name']);
                        $outcomes[$index] = 'registered';
                    } catch (LogicException) {
                        $outcomes[$index] = 'refused';
                    }

                    continue;
                }
                try {
                    $saga->compensate($cause);
                    $outcomes[$index] = [];
                } catch (SagaCompensationFailed $failure) {
                    self::assertSame($cause, $failure->forwardFailure);
                    $outcomes[$index] = [$failure->compensationRegistrationOrder];
                }
            }

            return 'done';
        };
    }

    /** @return array<string, mixed> */
    private static function event(string $type, int $sequence, string $activityType): array
    {
        $payload = ['sequence' => $sequence, 'activity_type' => $activityType];
        if ($type === 'ActivityCompleted') {
            $payload['result'] = (new AvroPayloadCodec())->envelope(null);
        } else {
            $payload += ['message' => $activityType.' failed', 'exception_type' => 'PlannedFailure', 'non_retryable' => true];
        }

        return ['event_type' => $type, 'payload' => $payload];
    }
}
