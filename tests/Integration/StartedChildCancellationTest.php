<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A run is cancelled after `startChildWorkflow()` returned: the wait ends, the cleanup runs, and the run closes. */
final class StartedChildCancellationTest extends TestCase
{
    private Client $client;
    private string $id;
    private int $worker = 0;

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->id = 'started-'.bin2hex(random_bytes(6));
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker === 0) {
            try {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->id);
                $worker->registerWorkflow('started.child', static fn (WorkflowContext $context): mixed => $context->sleep(60));
                $worker->registerWorkflow('started.parent', self::parent(...));
                $worker->registerWorkflow('started.ended_scope', self::endedScope(...));
                $worker->registerUpdate('started.ended_scope', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope));
                $worker->registerActivity('started.cleanup', static fn (ActivityContext $context): string => 'done');
                $worker->run(1);
            } catch (\Throwable $failure) {
                fwrite(STDERR, "{$failure}\n");
            }
            posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        }
    }

    protected function tearDown(): void
    {
        if ($this->worker > 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    /** @return iterable<string, array{string, ?string, string}> the form, the policy of the child, and how the child stands afterwards */
    public static function waits(): iterable
    {
        yield 'a timer: the child runs on' => ['timer', null, 'open'];
        yield 'the child itself' => ['await', null, 'cancelled'];
        yield 'the child itself, with abandon' => ['await', 'abandon', 'open'];
        yield 'a timer in the scope of the child' => ['scope', null, 'cancelled'];
        yield 'a timer in the scope of the child, with abandon' => ['scope', 'abandon', 'open'];
        yield 'the child, after its scope' => ['after its scope', 'try_cancel', 'cancelled'];
        yield 'the child, in another scope' => ['in another scope', 'try_cancel', 'cancelled'];
    }

    #[DataProvider('waits')]
    public function testTheCancellationEndsTheWait(string $form, ?string $policy, string $expected): void
    {
        $run = $this->client->startWorkflow('started.parent', $this->id, $this->id, [$form, $policy]);
        $runId = (string) $run->selectedRunId;
        $this->until(fn (): bool => $this->events($runId, 'SideEffectRecorded') !== []);
        usleep(500_000);
        $this->client->cancelWorkflow($this->id, 'test');
        $this->until(fn (): bool => $this->events($runId, 'WorkflowCancelled') !== []);

        self::assertCount(1, $this->events($runId, 'ActivityCompleted'), 'The cleanup around the wait runs once.');
        $child = $this->events($runId, 'ChildWorkflowScheduled')[0]['child_workflow_instance_id'];
        if ($expected === 'cancelled') {
            $this->until(fn (): bool => $this->client->describeWorkflow($child)->status === 'cancelled');
        } else {
            usleep(1_500_000);
            self::assertNotContains($this->client->describeWorkflow($child)->status, ['cancelled', 'failed', 'completed', 'terminated']);
            $this->client->terminateWorkflow($child, 'test');
        }
    }

    /** @return iterable<string, array{string, string, string}> who cancels the scope, the policy of the child, and how the child stands afterwards */
    public static function endedScopes(): iterable
    {
        yield 'the workflow, and waits outside' => ['workflow', 'try_cancel', 'cancelled'];
        yield 'the workflow, and returns' => ['the end', 'try_cancel', 'cancelled'];
        yield 'an update' => ['update', 'try_cancel', 'cancelled'];
        yield 'the workflow, with abandon' => ['workflow', 'abandon', 'open'];
        yield 'an update, with abandon' => ['update', 'abandon', 'open'];
    }

    /** sdk-php#920: the scope's body is over, so the workflow goes on without an exception. */
    #[DataProvider('endedScopes')]
    public function testACancelledScopeStopsItsStartedChildAfterItsBody(string $by, string $policy, string $expected): void
    {
        $runId = (string) $this->client->startWorkflow('started.ended_scope', $this->id, $this->id, [$by, $policy])->selectedRunId;
        if ($by === 'update') {
            $this->until(fn (): bool => $this->events($runId, 'TimerScheduled') !== []);
            $this->client->updateWorkflow($this->id, 'stop', [$this->events($runId, 'CancellationScopeOpened')[0]['scope_id']], 'completed', 20);
        }
        $this->until(fn (): bool => $this->events($runId, 'WorkflowCompleted') !== []);

        $child = $this->events($runId, 'ChildWorkflowScheduled')[0]['child_workflow_instance_id'];
        if ($expected === 'cancelled') {
            $this->until(fn (): bool => $this->client->describeWorkflow($child)->status === 'cancelled');
        } else {
            self::assertNotContains($this->client->describeWorkflow($child)->status, ['cancelled', 'failed', 'completed', 'terminated']);
            $this->client->terminateWorkflow($child, 'test');
        }
    }

    private static function endedScope(WorkflowContext $context, string $by, string $policy): void
    {
        $context->cancellationScope(static function (CancellationScope $scope) use ($context, $by, $policy): void {
            $context->startChildWorkflow('started.child', [], ['cancellation_policy' => $policy]);
            if ($by !== 'update') {
                $scope->cancel('test');
            }
        });
        if ($by !== 'the end') {
            $context->sleep(4);
        }
    }

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 20;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), 'The run did not get there in 20 seconds.');
            usleep(200_000);
        }
        $this->addToAssertionCount(1);
    }

    /** @return list<array<string, mixed>> */
    private function events(string $run, string $type): array
    {
        return array_column(array_filter($this->client->workflowHistory($this->id, $run, 200)['events'],
            static fn (array $event): bool => $event['event_type'] === $type), 'payload');
    }

    private static function parent(WorkflowContext $context, string $form, ?string $policy): void
    {
        $start = static fn (): mixed => $context->startChildWorkflow('started.child', [], ['cancellation_policy' => $policy]);
        $body = static function () use ($context, $form, $start): void {
            $child = $form === 'after its scope' ? $context->cancellationScope($start) : $start();
            $context->sideEffect(static fn (): string => 'started');
            try {
                match ($form) {
                    'timer', 'scope' => $context->sleep(60),
                    'in another scope' => $context->cancellationScope(static fn (): mixed => $child->await()),
                    default => $child->await(),
                };
            } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn (): mixed => $context->activity('started.cleanup'));
                throw $cancelled;
            }
        };
        $form === 'scope' ? $context->cancellationScope($body) : $body();
    }
}
