<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClient;
use DurableWorkflow\Bridge\Laravel\Testing\LaravelWorkflowClientFake;
use DurableWorkflow\Bridge\Laravel\WorkflowStartOptions;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\CancellableWorkflowHandle;
use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Testing\AssertionFailed;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Worker\CancellationRequest;
use DurableWorkflow\WorkflowClientInterface;
use DurableWorkflow\WorkflowHandleInterface;
use InvalidArgumentException;
use LogicException;
use PHPUnit\Framework\TestCase;

final class LaravelWorkflowClientTest extends TestCase
{
    public function testClassShapedStartDerivesTheRegisteredTypeAndDefaultQueue(): void
    {
        $transport = new WorkflowClientFake();
        $client = new LaravelWorkflowClient($transport, $this->configuration());

        $client->start(
            LaravelClientFixtureWorkflow::class,
            ['Ada'],
            workflowId: 'greeting-1',
        );

        $transport->assertWorkflowStarted(
            'laravel.greeting',
            ['Ada'],
            workflowId: 'greeting-1',
            taskQueue: 'laravel-workers',
        );
        self::addToAssertionCount(1);
    }

    public function testTypedOptionsExposeProtocolTypeAndQueueOverrides(): void
    {
        $transport = new WorkflowClientFake();
        $client = new LaravelWorkflowClient($transport, $this->configuration());

        $client->start(
            LaravelClientFixtureWorkflow::class,
            ['Ada'],
            workflowId: 'greeting-override',
            options: new WorkflowStartOptions(
                taskQueue: 'priority-laravel-workers',
                workflowType: 'partner.greeting',
            ),
        );

        $transport->assertWorkflowStarted(
            'partner.greeting',
            ['Ada'],
            workflowId: 'greeting-override',
            taskQueue: 'priority-laravel-workers',
        );
        self::addToAssertionCount(1);
    }

    public function testAnUnregisteredProtocolTypeStartsWithLaravelDefaultsAndAcceptsOptions(): void
    {
        $transport = new FakeTransport([[], ['run_id' => 'invoice-run']]);
        $runtime = new Client('http://localhost:8080', transport: $transport);
        $client = new LaravelWorkflowClient($runtime, $this->configuration([]));

        $handle = $client->start('billing.close_invoice', ['invoice-1']);
        $second = $client->start(
            'billing.close_invoice',
            ['invoice-2'],
            workflowId: 'invoice-2-close',
            options: new WorkflowStartOptions(taskQueue: 'billing-priority', runTimeoutSeconds: 120),
        );

        self::assertMatchesRegularExpression('/^billing-close-invoice-[0-9a-f]{24}$/', $handle->workflowId);
        self::assertSame('invoice-run', $second->selectedRunId);
        $firstRequest = $transport->requests[0];
        self::assertSame('POST', $firstRequest['method']);
        self::assertStringEndsWith('/workflows', $firstRequest['uri']);
        self::assertSame('billing.close_invoice', $firstRequest['body']['workflow_type']);
        self::assertSame('laravel-workers', $firstRequest['body']['task_queue']);
        self::assertSame($handle->workflowId, $firstRequest['body']['workflow_id']);
        self::assertSame(['invoice-1'], $runtime->decodePayload($firstRequest['body']['input'], 'workflow_input'));
        self::assertSame('invoice-2-close', $transport->requests[1]['body']['workflow_id']);
        self::assertSame('billing-priority', $transport->requests[1]['body']['task_queue']);
        self::assertSame(120, $transport->requests[1]['body']['run_timeout_seconds']);
    }

    public function testCancellationUsesTheDurableIdWithoutARegisteredService(): void
    {
        $transport = new FakeTransport([[]]);
        $runtime = new Client('http://localhost:8080', transport: $transport);
        $client = new LaravelWorkflowClient($runtime, $this->configuration([]));

        $client->cancel('invoice 1', 'invoice reopened');

        self::assertSame('POST', $transport->requests[0]['method']);
        self::assertStringEndsWith('/workflows/invoice%201/cancel', $transport->requests[0]['uri']);
        self::assertSame(['reason' => 'invoice reopened'], $transport->requests[0]['body']);
    }

    public function testTheLaravelClientRequestsACancellationWithCleanup(): void
    {
        $answer = (new WorkflowClientFake())->requestCancellation('invoice 1', runId: 'run-1');
        $transport = new FakeTransport([['worker_protocol' => ['version' => '1.20',
            'server_capabilities' => ['cooperative_cancellation' => true]]], $answer]);
        $client = new LaravelWorkflowClient(new Client('http://localhost:8080', transport: $transport), $this->configuration([]));

        self::assertSame($answer, $client->requestCancellation('invoice 1', 'invoice reopened', 90));
        self::assertStringEndsWith('/workflows/invoice%201/request-cancellation', $transport->requests[1]['uri']);
        self::assertSame(['reason' => 'invoice reopened', 'cleanup_timeout_seconds' => 90], $transport->requests[1]['body']);
    }

    public function testAnOwnHandleWithoutTheMethodStillLoadsAndIsNamedInTheError(): void
    {
        $runtime = $this->createStub(WorkflowClientInterface::class);
        $runtime->method('workflowHandle')->willReturn($this->createStub(CancellableWorkflowHandle::class));
        $client = new LaravelWorkflowClient($runtime, $this->configuration([]));
        $client->cancel('invoice-1');

        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('does not provide handles that can request a cancellation');
        $client->requestCancellation('invoice-1');
    }

    public function testFakesTellACancellationWithCleanupFromOneWithout(): void
    {
        $fake = new LaravelWorkflowClientFake($this->configuration([]));
        $first = self::requestThroughTheInterface($fake->workflow('order-1'));
        $second = $fake->requestCancellation('order-1', 'again', 60);
        $fake->cancel('order-2', 'now');

        self::assertFalse($first['duplicate']);
        self::assertTrue($second['duplicate']);
        self::assertSame($first['cancellation_request'], $second['cancellation_request']);
        CancellationRequest::fromObservation($first['cancellation_request']);
        $fake->assertCancellationRequested('order-1', 'customer');
        $fake->assertCancellationRequested('order-1', 'again', withCleanup: true);
        $fake->assertCancellationRequested('order-2', 'now', withCleanup: false);
        foreach ([['order-1', false], ['order-2', true]] as [$id, $withCleanup]) {
            try {
                $fake->assertCancellationRequested($id, withCleanup: $withCleanup);
            } catch (AssertionFailed) {
                continue;
            }
            self::fail("{$id} was not cancelled that way.");
        }
    }

    /** @return array<string, mixed> */
    private static function requestThroughTheInterface(WorkflowHandleInterface $handle): array
    {
        return $handle->requestCancellation('customer', cleanupTimeoutSeconds: 120);
    }

    public function testTheLaravelFakeRecordsProtocolStartsAndIdAddressedOperations(): void
    {
        $id = 'invoice-1-close';
        $fake = (new LaravelWorkflowClientFake($this->configuration([])))
            ->setQueryResult($id, 'status', 'awaiting approval')
            ->setUpdateResult($id, 'revise', 'revised');

        $fake->start('billing.close_invoice', ['invoice-1'], workflowId: $id);
        $fake->signal($id, 'approved', ['Ada']);
        self::assertSame('awaiting approval', $fake->query($id, 'status'));
        self::assertSame('revised', $fake->update($id, 'revise', ['corrected total']));
        $fake->cancel($id, 'invoice reopened');

        $handle = $fake->workflow($id, 'invoice-run');
        self::assertSame($id, $handle->workflowId);
        self::assertSame('invoice-run', $handle->selectedRunId);
        $fake->assertWorkflowStarted('billing.close_invoice', ['invoice-1'], workflowId: $id);
        $fake->assertSignalSent($id, 'approved', ['Ada']);
        $fake->assertQueryRequested($id, 'status', []);
        $fake->assertUpdateRequested($id, 'revise', ['corrected total']);
        $fake->assertCancellationRequested($id, 'invoice reopened');
    }

    public function testLaravelFakeArrangesAndAssertsTheSameClassShapedCall(): void
    {
        $fake = (new LaravelWorkflowClientFake($this->configuration()))
            ->setWorkflowResult('greeting-fake', 'hello from Laravel, Ada');

        $result = $fake->start(
            LaravelClientFixtureWorkflow::class,
            ['Ada'],
            workflowId: 'greeting-fake',
        )->result();

        self::assertSame('hello from Laravel, Ada', $result);
        $fake->assertWorkflowStarted(
            LaravelClientFixtureWorkflow::class,
            ['Ada'],
            workflowId: 'greeting-fake',
        );
        $fake->assertResultRequested('greeting-fake');
    }

    public function testAGeneratedWorkflowIdIsReadableFromTheReturnedHandle(): void
    {
        $fake = new LaravelWorkflowClientFake($this->configuration());

        $handle = $fake->start(LaravelClientFixtureWorkflow::class, ['Ada']);

        self::assertMatchesRegularExpression('/^laravel-greeting-[0-9a-f]{24}$/', $handle->workflowId);
        self::assertNull($handle->selectedRunId);
        $fake->assertWorkflowStarted(LaravelClientFixtureWorkflow::class, ['Ada'], workflowId: $handle->workflowId);
    }

    public function testABlankWorkflowIdFailsWhenTheHandleIsRequested(): void
    {
        $client = new LaravelWorkflowClient(new WorkflowClientFake(), $this->configuration());

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Workflow ID cannot be empty.');

        $client->handle(LaravelClientFixtureWorkflow::class, '');
    }

    public function testLaravelFakeArrangesAndAssertsTheCompensatedSagaJourney(): void
    {
        $fake = (new LaravelWorkflowClientFake($this->configuration([
            LaravelClientFixtureWorkflow::class,
            LaravelClientSagaWorkflow::class,
        ])))->setWorkflowResult('trip-fake', [
            'status' => 'compensated',
            'failed_forward_step' => 'trip.charge',
            'compensations' => ['trip.cancel-hotel', 'trip.cancel-flight'],
        ]);

        $result = $fake->start(
            LaravelClientSagaWorkflow::class,
            ['trip-1'],
            workflowId: 'trip-fake',
        )->result();

        self::assertSame('compensated', $result['status'] ?? null);
        $fake->assertWorkflowStarted(
            LaravelClientSagaWorkflow::class,
            ['trip-1'],
            workflowId: 'trip-fake',
        );
        $fake->assertResultRequested('trip-fake');
    }

    public function testInvalidWorkflowServicesFailBeforeAStartIsRecorded(): void
    {
        $cases = [
            ['Missing\\LaravelWorkflow', 'does not exist'],
            [LaravelClientUnregisteredWorkflow::class, 'Add it to durable-workflow.handlers'],
            [LaravelClientAmbiguousWorkflow::class, 'exactly one non-empty #[Workflow] type'],
        ];

        foreach ($cases as [$workflowService, $message]) {
            $transport = new WorkflowClientFake();
            $configuration = $this->configuration([
                LaravelClientFixtureWorkflow::class,
                LaravelClientAmbiguousWorkflow::class,
            ]);
            $client = new LaravelWorkflowClient($transport, $configuration);

            try {
                $client->start($workflowService, workflowId: 'must-not-start');
                self::fail("{$workflowService} unexpectedly reached the workflow client.");
            } catch (InvalidArgumentException $exception) {
                self::assertStringContainsString($message, $exception->getMessage());
            }

            try {
                $transport->assertWorkflowStarted('laravel.greeting', workflowId: 'must-not-start');
                self::fail("{$workflowService} recorded a transport start before validation.");
            } catch (AssertionFailed) {
                self::addToAssertionCount(1);
            }
        }
    }

    /** @param list<class-string>|null $handlers */
    private function configuration(?array $handlers = null): ServiceConfiguration
    {
        return ServiceConfiguration::fromArray([
            'endpoint' => 'http://localhost:8080',
            'namespace' => 'default',
            'task_queue' => 'laravel-workers',
            'handlers' => $handlers ?? [LaravelClientFixtureWorkflow::class],
        ]);
    }
}

final class LaravelClientFixtureWorkflow
{
    #[Workflow('laravel.greeting')]
    public function run(): void
    {
    }
}

final class LaravelClientUnregisteredWorkflow
{
    #[Workflow('laravel.unregistered')]
    public function run(): void
    {
    }
}

final class LaravelClientSagaWorkflow
{
    #[Workflow('laravel.compensated-trip')]
    public function run(): void
    {
    }
}

final class LaravelClientAmbiguousWorkflow
{
    #[Workflow('laravel.first')]
    public function first(): void
    {
    }

    #[Workflow('laravel.second')]
    public function second(): void
    {
    }
}
