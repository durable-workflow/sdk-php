<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\Laravel\DeferredWorkflowClient;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClient;
use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TimeoutCleanupNotSupported;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\WorkflowCommand;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** sdk-php#754: timeout_cleanup_seconds at start, for a run and for a child. */
final class TimeoutCleanupStartTest extends TestCase
{
    public function testTheAllowanceIsSentOnlyWhenSet(): void
    {
        $transport = new FakeTransport([
            ['workflow_id' => 'order-1', 'run_id' => 'run-1', 'workflow_type' => 'orders.process'],
            ['workflow_id' => 'order-2', 'run_id' => 'run-2', 'workflow_type' => 'orders.process'],
        ]);
        $client = new Client('https://server.example', transport: $transport);

        $client->startWorkflow('orders.process', 'order-1', 'orders', executionTimeoutSeconds: 70, timeoutCleanupSeconds: 10);
        $client->startWorkflow('orders.process', 'order-2', 'orders', executionTimeoutSeconds: 70);

        self::assertSame('https://server.example/api/workflows', $transport->requests[0]['uri']);
        self::assertSame(10, $transport->requests[0]['body']['timeout_cleanup_seconds']);
        self::assertSame(70, $transport->requests[0]['body']['execution_timeout_seconds']);
        self::assertArrayNotHasKey('timeout_cleanup_seconds', $transport->requests[1]['body']);
    }

    /** @return array<string, array{int, ?int, ?int, string}> */
    public static function invalidAllowances(): array
    {
        return [
            'zero' => [0, 70, null, 'from 1 to 86400'],
            'over a day' => [86_401, 100_000, null, 'from 1 to 86400'],
            'equal to the execution timeout' => [70, 70, null, 'shorter than the execution timeout (70 s)'],
            'longer than the run timeout' => [40, 70, 30, 'shorter than the run timeout (30 s)'],
        ];
    }

    #[DataProvider('invalidAllowances')]
    public function testAnInvalidAllowanceIsRefusedBeforeTheRequest(int $allowance, ?int $execution, ?int $run, string $message): void
    {
        $transport = new FakeTransport();
        $client = new Client('https://server.example', transport: $transport);

        try {
            $client->startWorkflow('orders.process', 'order-1', 'orders', executionTimeoutSeconds: $execution,
                runTimeoutSeconds: $run, timeoutCleanupSeconds: $allowance);
            self::fail('The invalid allowance was sent.');
        } catch (\InvalidArgumentException $refused) {
            self::assertStringContainsString($message, $refused->getMessage());
        }
        self::assertSame([], $transport->requests);
    }

    /** Native 3.70.1's answer when no live worker on the queue advertises timeout cleanup. */
    public function testANoCapableWorkerRefusalIsTyped(): void
    {
        $body = [
            'reason' => 'timeout_cleanup_not_supported',
            'task_queue' => 'orders',
            'message' => 'No live worker on task queue [orders] advertises timeout cleanup. Start without timeout_cleanup_seconds or run a worker that supports it.',
        ];
        $client = new Client('https://server.example', transport: new FakeTransport([
            TransportException::fromResponse(422, $body, json_encode($body, JSON_THROW_ON_ERROR)),
        ]));

        try {
            $client->startWorkflow('orders.process', 'order-1', 'orders', executionTimeoutSeconds: 70, timeoutCleanupSeconds: 10);
            self::fail('The refusal was not raised.');
        } catch (TimeoutCleanupNotSupported $refused) {
            self::assertInstanceOf(ServerException::class, $refused);
            self::assertSame('orders', $refused->taskQueue);
            self::assertSame(422, $refused->status);
            self::assertSame('timeout_cleanup_not_supported', $refused->reason);
            self::assertStringContainsString('advertises timeout cleanup', $refused->getMessage());
            self::assertInstanceOf(ServerException::class, $refused->getPrevious());
        }
    }

    public function testOtherRefusalsKeepTheirServerException(): void
    {
        $body = ['reason' => 'validation_failed', 'message' => 'The given data was invalid.',
            'errors' => ['timeout_cleanup_seconds' => ['Workflow v2 timeout cleanup needs an execution or run timeout to reserve time from.']]];
        $client = new Client('https://server.example', transport: new FakeTransport([
            TransportException::fromResponse(422, $body, json_encode($body, JSON_THROW_ON_ERROR)),
        ]));

        try {
            $client->startWorkflow('orders.process', 'order-1', 'orders', timeoutCleanupSeconds: 10);
            self::fail('The refusal was not raised.');
        } catch (ServerException $refused) {
            self::assertNotInstanceOf(TimeoutCleanupNotSupported::class, $refused);
            self::assertSame('validation_failed', $refused->reason);
        }
    }

    public function testSignalWithStartSendsTheAllowanceToTheStart(): void
    {
        $transport = new FakeTransport([
            ['capabilities' => ['signal_with_start' => true]],
            ['outcome' => 'signal_received', 'start_outcome' => 'started_new'],
        ]);
        $client = new Client('https://server.example', transport: $transport);

        $client->signalWithStart('orders.process', 'order-1', 'orders', 'approve', requestId: 'key-1',
            executionTimeoutSeconds: 70, timeoutCleanupSeconds: 10);

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/workflows/order-1/signal-with-start/approve', $request['uri']);
        self::assertSame(10, $request['body']['timeout_cleanup_seconds']);
    }

    public function testLaravelAndTheFakeCarryTheAllowance(): void
    {
        $fake = new WorkflowClientFake();
        (new DeferredWorkflowClient(static fn (): WorkflowClientFake => $fake))->startWorkflow('orders.process', 'order-1', 'orders',
            executionTimeoutSeconds: 70, timeoutCleanupSeconds: 10);
        $fake->startWorkflow('orders.process', 'order-2', 'orders');

        $starts = (new \ReflectionProperty($fake, 'starts'))->getValue($fake);
        self::assertSame(10, $starts[0]['timeout_cleanup_seconds']);
        self::assertArrayNotHasKey('timeout_cleanup_seconds', $starts[1]);
    }

    public function testAClientThatPredatesTheAllowanceIsRefused(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('cannot set timeout_cleanup_seconds');

        LaravelWorkflowClient::assertAcceptsTimeoutCleanup(new class () {
            public function startWorkflow(string $workflowType): void
            {
            }
        });
    }

    public function testAChildAllowanceAcceptsDurationsAndIsChecked(): void
    {
        $child = WorkflowCommand::childWorkflow('orders.ship', [], ['execution_timeout_seconds' => '10 minutes',
            'timeout_cleanup_seconds' => '1 minute']);
        self::assertSame(60, $child->attributes['timeout_cleanup_seconds']);
        self::assertSame(600, $child->attributes['execution_timeout_seconds']);
        self::assertSame(30, WorkflowCommand::childWorkflow('orders.ship', [], ['timeout_cleanup_seconds' => 30])
            ->attributes['timeout_cleanup_seconds']);
        self::assertArrayNotHasKey('timeout_cleanup_seconds', WorkflowCommand::childWorkflow('orders.ship', [])->attributes);

        foreach ([
            [['timeout_cleanup_seconds' => 0], 'from 1 to 86400'],
            [['timeout_cleanup_seconds' => 86_401], 'from 1 to 86400'],
            [['timeout_cleanup_seconds' => 1.5], 'whole number of seconds'],
            [['timeout_cleanup_seconds' => 60, 'run_timeout_seconds' => 60], 'shorter than its run timeout (60 s)'],
            [['timeout_cleanup_seconds' => '2 minutes', 'execution_timeout_seconds' => 90], 'shorter than its execution timeout (90 s)'],
        ] as [$options, $message]) {
            try {
                WorkflowCommand::childWorkflow('orders.ship', [], $options);
                self::fail('The child allowance '.json_encode($options).' was accepted.');
            } catch (\InvalidArgumentException $refused) {
                self::assertStringContainsString($message, $refused->getMessage());
            }
        }
    }
}
