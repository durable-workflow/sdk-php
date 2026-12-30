<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DomainException;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\ConsoleLogger;
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationHistory;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A step that a workflow prepares with a `defer…()` method and never starts (#864). */
final class StepNeverStartedTest extends TestCase
{
    /** @param list<string> $steps */
    #[DataProvider('forgottenSteps')]
    public function testAForgottenStepIsNamedWithItsLine(Closure $workflow, array $steps): void
    {
        try {
            $this->commands($workflow);
            self::fail('The workflow must not complete.');
        } catch (StepNeverStarted $forgotten) {
            self::assertSame('step_never_started', $forgotten->reason);
            self::assertCount(count($steps), $forgotten->steps);
            foreach ($steps as $index => $step) {
                self::assertMatchesRegularExpression('/^'.preg_quote("{$step} at ".__FILE__, '/').':\d+$/', $forgotten->steps[$index]);
            }
            self::assertStringContainsString('Await the step with all() or select(), or call cancel() on it', $forgotten->getMessage());
        }
    }

    /** @return iterable<string, array{Closure, list<string>}> */
    public static function forgottenSteps(): iterable
    {
        yield 'the call alone' => [static function (WorkflowContext $context): string { $context->deferActivity('charge'); return 'done'; }, ["deferActivity('charge')"]];
        yield 'the result of the workflow' => [static fn (WorkflowContext $context): mixed => $context->deferChildWorkflow('ship'), ["deferChildWorkflow('ship')"]];
        yield 'several, one of them used' => [static function (WorkflowContext $context): string {
            $timer = $context->deferTimer(5);
            $context->deferCondition(static fn (): bool => true);
            $context->select([$context->deferCondition(static fn (): bool => true), $context->deferActivity('used')]);

            return get_debug_type($timer);
        }, ['deferTimer()', 'deferCondition()']];
    }

    #[DataProvider('finishedWorkflows')]
    public function testAWorkflowThatStartedOrCancelledItsStepsCompletes(Closure $workflow): void
    {
        $commands = $this->commands($workflow);
        self::assertSame('complete_workflow', $commands[array_key_last($commands)]['type']);
    }

    /** @return iterable<string, array{Closure}> */
    public static function finishedWorkflows(): iterable
    {
        yield 'no step' => [static fn (WorkflowContext $context): string => 'done'];
        yield 'left out on purpose' => [static function (WorkflowContext $context): string { $context->deferActivity('charge')->cancel(); return 'done'; }];
        yield 'members of all()' => [static fn (WorkflowContext $context): array => $context->all([
            $context->deferCondition(static fn (): bool => true), static fn (): mixed => $context->deferCondition(static fn (): bool => true),
            static fn (): bool => $context->waitCondition(static fn (): bool => true)])];
        yield 'losers of select()' => [static fn (WorkflowContext $context): int|string => $context->select([
            'now' => $context->deferCondition(static fn (): bool => true), 'timer' => $context->deferTimer(5)])->key];
        yield 'an ordinary wait' => [static fn (WorkflowContext $context): bool => $context->waitCondition(static fn (): bool => true)];
    }

    public function testACancelledStepCannotStart(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('This prepared step was cancelled');
        $this->commands(static function (WorkflowContext $context): array {
            $step = $context->deferActivity('charge');
            $step->cancel();

            return $context->all([$step]);
        });
    }

    public function testTheForgottenStepDecidesOverAnExceptionThatFollowsIt(): void
    {
        try {
            $this->commands(static function (WorkflowContext $context): string {
                $receipt = $context->deferActivity('charge');

                return $receipt['id'];
            });
            self::fail('The exception must not fail the run for good.');
        } catch (StepNeverStarted $forgotten) {
            self::assertMatchesRegularExpression("/a step that it had prepared: deferActivity\\('charge'\\) at .*:\\d+\\. "
                .'The workflow also threw: Cannot use object of type .* as array \\(Error at .*:\\d+\\)\\. Await the step/', $forgotten->getMessage());
            self::assertInstanceOf(\Error::class, $forgotten->getPrevious());
        }
    }

    public function testTheForgottenStepDecidesWhenItIsPassedOnAsAValue(): void
    {
        $this->expectException(StepNeverStarted::class);
        $this->expectExceptionMessage('The workflow also threw: The activity "ship" can\'t be sent');
        $this->commands(static fn (WorkflowContext $context): mixed => $context->activity('ship', [$context->deferActivity('charge')]));
    }

    /** Nothing is forgotten here: the activity fails before the workflow gets to all(). */
    public function testAFailureBeforeThePreparedStepStartsStaysTheResult(): void
    {
        $activity = ['sequence' => 1, 'activity_execution_id' => 'a', 'activity_type' => 'reserve'];
        [$sent, $lines] = $this->work(static function (WorkflowContext $context): mixed {
            $charge = $context->deferActivity('charge');
            $context->activity('reserve');

            return $context->all([$charge])[0];
        }, [
            ['event_type' => 'ActivityScheduled', 'payload' => $activity],
            ['event_type' => 'ActivityFailed', 'payload' => [...$activity, 'message' => 'sold out', 'exception_class' => 'SoldOut']],
        ]);

        self::assertSame(['complete'], array_keys($sent));
        self::assertSame(['fail_workflow'], array_column($sent['complete']['commands'], 'type'));
        self::assertSame('sold out', $sent['complete']['commands'][0]['message']);
        self::assertCount(1, preg_grep('/WARNING Workflow "order" ended with that error before it started what it had prepared: deferActivity\\(\'charge\'\\) at /',
            $lines) ?: [], implode("\n", $lines));
    }

    public function testAnExceptionOfTheWorkflowStaysTheResult(): void
    {
        [$sent, $lines] = $this->work(static function (WorkflowContext $context): mixed {
            $charge = $context->deferActivity('charge');

            return random_int(1, 1) === 1 ? throw new DomainException('no stock') : $context->all([$charge]);
        });

        self::assertSame('no stock', $sent['complete']['commands'][0]['message']);
        self::assertCount(1, preg_grep('/WARNING .*deferActivity/', $lines) ?: [], implode("\n", $lines));
    }

    public function testACancelledStepIsNotLogged(): void
    {
        [$sent, $lines] = $this->work(static function (WorkflowContext $context): never {
            $context->deferActivity('charge')->cancel();
            throw new DomainException('no stock');
        });

        self::assertSame('no stock', $sent['complete']['commands'][0]['message']);
        self::assertSame([], preg_grep('/prepared/', $lines));
    }

    public function testARunThatFailedThatWayKeepsItsError(): void
    {
        $this->expectException(\Error::class);
        $this->expectExceptionMessage('as array');
        $this->commands(static function (WorkflowContext $context): mixed {
            $receipt = $context->deferActivity('charge');

            return $receipt['id'];
        }, [['event_type' => 'WorkflowFailed', 'payload' => ['message' => 'Cannot use object']]]);
    }

    public function testContinuingAsNewDoesNotLoseAForgottenStep(): void
    {
        $this->expectException(StepNeverStarted::class);
        $this->commands(static function (WorkflowContext $context): mixed {
            $context->deferActivity('charge');

            return $context->continueAsNew();
        });
    }

    public function testACancelledRunMayLeaveAStepBehind(): void
    {
        $timer = ['sequence' => 1, 'timer_id' => 't', 'delay_seconds' => 60];
        $request = ['workflow_command_id' => 'cancel-1', 'workflow_run_id' => 'run-1'];
        $commands = $this->commands(static function (WorkflowContext $context): string {
            $refund = $context->deferActivity('refund');
            try {
                $context->sleep(60);
            } catch (WorkflowCancelled) {
                return 'cleaned up';
            }

            return $context->all([$refund])[0];
        }, [
            ['event_type' => 'TimerScheduled', 'payload' => $timer],
            ['event_type' => CancellationHistory::REQUEST_EVENT, 'workflow_command_id' => 'cancel-1', 'recorded_at' => '2026-12-23T00:00:00.000000Z',
                'payload' => [...$request, 'cleanup_deadline_at' => '2026-12-23T00:01:00.000000Z']],
            ['event_type' => CancellationHistory::DELIVERY_EVENT, 'workflow_command_id' => 'cancel-1',
                'payload' => [...$request, 'sequence' => 1, 'call_kind' => 'timer']],
        ]);

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
    }

    /** SDK 3.67.1 completed this run on Server 3.75.1, and the step `charge` never ran. */
    public function testARunThatCompletedThatWayStillReplays(): void
    {
        $history = (string) file_get_contents(__DIR__.'/fixtures/forgotten-step/completed-with-3.67.1.json');
        $result = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(static function (WorkflowContext $context, string $order): string {
            $context->activity('reserve', [$order]);
            $context->deferActivity('charge', [$order]);

            return 'done';
        }, $history, 'q');

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
    }

    public function testTheWorkerFailsTheTaskAndKeepsTheRunOpen(): void
    {
        [$sent, $lines] = $this->work(static function (WorkflowContext $context): string { $context->deferActivity('charge'); return 'done'; });

        self::assertSame(['fail'], array_keys($sent), 'The run is neither completed nor failed.');
        self::assertSame('step_never_started', $sent['fail']['failure']['reason']);
        self::assertStringContainsString("deferActivity('charge') at ".__FILE__, $sent['fail']['failure']['message']);
        self::assertCount(1, preg_grep('/ERROR Workflow "order" failed: .*The run stays open until the code is corrected/', $lines) ?: [], implode("\n", $lines));
    }

    /**
     * What a worker sends for one task, and what it prints.
     *
     * @param list<array<string, mixed>> $history
     * @return array{array<string, array<string, mixed>>, list<string>}
     */
    private function work(Closure $workflow, array $history = []): array
    {
        $sent = [];
        $lines = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$sent, $history): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll') && $sent === []) {
                return ['poll_status' => 'leased', 'task' => ['task_id' => 'task-1', 'workflow_id' => 'order-1', 'run_id' => 'run-1',
                    'workflow_type' => 'order', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'payload_codec' => 'avro', 'history_events' => $history]];
            }
            if (str_ends_with($uri, '/task-1/heartbeat')) {
                return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }
            if (str_contains($uri, '/task-1/')) {
                $sent[basename($uri)] = $body;

                return ['task_id' => 'task-1', 'outcome' => 'failed', 'recorded' => true];
            }

            return ['task' => null, 'poll_status' => $sent === [] ? 'empty' : 'stopped'];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: static fn (): float => 0.0, logger: new ConsoleLogger(static function (string $line) use (&$lines): void { $lines[] = $line; }));
        $worker->registerWorkflow('order', $workflow);

        $worker->run(0);

        return [$sent, $lines];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private function commands(Closure $workflow, array $history = []): array
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue',
            ['workflow_id' => 'order-1', 'workflow_type' => 'order', 'run_id' => 'run-1'])->commands;
    }
}
