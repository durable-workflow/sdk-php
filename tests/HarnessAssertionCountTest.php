<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Testing\AssertionFailed;
use DurableWorkflow\Testing\InMemoryTransport;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A test that only uses the SDK's own checks isn't risky: PHPUnit counts them. */
final class HarnessAssertionCountTest extends TestCase
{
    /** @param callable(): mixed $check */
    #[DataProvider('checks')]
    public function testPhpunitCountsACheckOnce(callable $check): void
    {
        $before = self::getCount();
        $check();
        $counted = self::getCount() - $before;

        self::assertSame(1, $counted);
    }

    public function testAFailedCheckIsNotCounted(): void
    {
        $before = self::getCount();
        $failed = false;
        try {
            self::harness()->assertActivityResult('greet', 'something else', ['Ada']);
        } catch (AssertionFailed) {
            $failed = true;
        }
        $counted = self::getCount() - $before;

        self::assertTrue($failed);
        self::assertSame(0, $counted);
    }

    /** @return iterable<string, array{callable(): mixed}> */
    public static function checks(): iterable
    {
        $worker = self::harness();
        yield 'registered' => [static fn () => $worker->assertRegistered('activity', 'greet')];
        yield 'workflow emits' => [static fn () => $worker->assertWorkflowEmits('greeter', 'schedule_activity', ['Ada'])];
        yield 'activity result' => [static fn () => $worker->assertActivityResult('greet', 'hello, Ada', ['Ada'])];
        yield 'query result' => [static fn () => $worker->assertQueryResult('greeter', 'status', 'open')];
        yield 'update result' => [static fn () => $worker->assertUpdateResult('greeter', 'rename', 'Grace', ['Grace'])];

        $fake = (new WorkflowClientFake())->setWorkflowResult('w', 1)->setQueryResult('w', 'status', 'open')
            ->setUpdateResult('w', 'rename', 'Grace');
        $handle = $fake->startWorkflow('greeter', 'w', 'queue', ['Ada'], executionTimeoutSeconds: 60, runTimeoutSeconds: 30);
        $handle->signal('wave');
        $handle->query('status');
        $handle->update('rename', ['Grace']);
        $handle->result();
        $handle->cancel('stop');
        yield 'started' => [static fn () => $fake->assertWorkflowStarted('greeter', ['Ada'])];
        yield 'timeouts' => [static fn () => $fake->assertWorkflowStartTimeouts('w', 60, 30)];
        yield 'signal' => [static fn () => $fake->assertSignalSent('w', 'wave')];
        yield 'query' => [static fn () => $fake->assertQueryRequested('w', 'status')];
        yield 'update' => [static fn () => $fake->assertUpdateRequested('w', 'rename')];
        yield 'result' => [static fn () => $fake->assertResultRequested('w')];
        yield 'cancellation' => [static fn () => $fake->assertCancellationRequested('w', 'stop')];
    }

    private static function harness(): WorkerTestHarness
    {
        $worker = new Worker(new Client('http://server.test', transport: new InMemoryTransport()), 'queue');
        $worker->registerWorkflow('greeter', static fn (WorkflowContext $context, string $name): mixed => $context->activity('greet', [$name]));
        $worker->registerActivity('greet', static fn (ActivityContext $context, string $name): string => "hello, {$name}");
        $worker->registerQuery('greeter', 'status', static fn (QueryContext $context): string => 'open');
        $worker->registerUpdate('greeter', 'rename', static fn (QueryContext $context, string $name): string => $name);

        return new WorkerTestHarness($worker);
    }
}
