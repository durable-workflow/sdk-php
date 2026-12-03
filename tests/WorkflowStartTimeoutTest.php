<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\Laravel\DeferredWorkflowClient;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClient;
use DurableWorkflow\Bridge\Laravel\Testing\LaravelWorkflowClientFake;
use DurableWorkflow\Bridge\Laravel\WorkflowStartOptions;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Testing\TestWorkflowHandle;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\WorkflowClientInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkflowStartTimeoutTest extends TestCase
{
    public function testPlainStartOmitsUnsetDeadlinesAndPreservesExplicitOnes(): void
    {
        $transport = new FakeTransport([[], []]);
        $client = new Client('https://runtime.example', transport: $transport);

        $client->startWorkflow('invoice.close', 'invoice-1', 'billing');
        $client->startWorkflow(
            'invoice.close', 'invoice-2', 'billing',
            executionTimeoutSeconds: 7200, runTimeoutSeconds: 900,
        );

        self::assertArrayNotHasKey('execution_timeout_seconds', $transport->requests[0]['body']);
        self::assertArrayNotHasKey('run_timeout_seconds', $transport->requests[0]['body']);
        self::assertSame(7200, $transport->requests[1]['body']['execution_timeout_seconds']);
        self::assertSame(900, $transport->requests[1]['body']['run_timeout_seconds']);
    }

    public function testLaravelPreservesAnUnsetDeadlineThroughTheDeferredClient(): void
    {
        $transport = new FakeTransport([[], []]);
        $runtime = new Client('https://runtime.example', transport: $transport);
        $client = new LaravelWorkflowClient(new DeferredWorkflowClient(static fn (): Client => $runtime), $this->configuration());

        $client->start('invoice.close', workflowId: 'invoice-1');
        $client->start('invoice.close', workflowId: 'invoice-2', options: new WorkflowStartOptions(runTimeoutSeconds: 180));

        self::assertArrayNotHasKey('execution_timeout_seconds', $transport->requests[0]['body']);
        self::assertArrayNotHasKey('run_timeout_seconds', $transport->requests[0]['body']);
        self::assertArrayNotHasKey('execution_timeout_seconds', $transport->requests[1]['body']);
        self::assertSame(180, $transport->requests[1]['body']['run_timeout_seconds']);
    }

    #[DataProvider('legacyBindings')]
    public function testLaravelSuppliesLegacyDefaultsToExistingImplementations(bool $defer): void
    {
        $legacy = $this->createMock(WorkflowClientInterface::class);
        $legacy->expects(self::once())->method('startWorkflow')
            ->with('invoice.close', 'invoice-1', 'billing', [], 3600, 200)
            ->willReturn(new TestWorkflowHandle(new WorkflowClientFake(), 'invoice-1'));
        $delegate = $defer ? new DeferredWorkflowClient(static fn (): WorkflowClientInterface => $legacy) : $legacy;
        $client = new LaravelWorkflowClient($delegate, $this->configuration());

        $client->start('invoice.close', workflowId: 'invoice-1', options: new WorkflowStartOptions(runTimeoutSeconds: 200));
    }

    /** @return iterable<string, array{bool}> */
    public static function legacyBindings(): iterable
    {
        yield 'direct' => [false];
        yield 'deferred' => [true];
    }

    public function testLaravelFakeRecordsNullAndExplicitDeadlines(): void
    {
        $fake = new LaravelWorkflowClientFake($this->configuration());

        $fake->start('invoice.close', workflowId: 'invoice-1');
        $fake->start('invoice.close', workflowId: 'invoice-2',
            options: new WorkflowStartOptions(executionTimeoutSeconds: 1800, runTimeoutSeconds: 300));

        $fake->assertWorkflowStartTimeouts('invoice-1', null, null);
        $fake->assertWorkflowStartTimeouts('invoice-2', 1800, 300);
        self::addToAssertionCount(2);
    }

    private function configuration(): ServiceConfiguration
    {
        return ServiceConfiguration::fromArray([
            'endpoint' => 'https://runtime.example',
            'namespace' => 'default',
            'task_queue' => 'billing',
        ]);
    }
}
