<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

/**
 * Native 3.51.0 applies optional namespace maxima to new workflow execution and run timeouts.
 */
final class NamespaceWorkflowTimeoutMaximaTest extends TestCase
{
    private const EXECUTION = 'max_workflow_execution_timeout_seconds';
    private const RUN = 'max_workflow_run_timeout_seconds';

    public function testCreateSendsOnlyTheMaximaGiven(): void
    {
        $transport = new FakeTransport([
            ['name' => 'orders', 'retention_days' => 30],
            ['name' => 'billing', 'retention_days' => 30, self::EXECUTION => 86400, self::RUN => 3600],
        ]);
        $client = $this->client($transport);

        $plain = $client->createNamespace('orders');
        $bounded = $client->createNamespace('billing', maxWorkflowExecutionTimeoutSeconds: 86400, maxWorkflowRunTimeoutSeconds: 3600);

        self::assertArrayNotHasKey(self::EXECUTION, $transport->requests[0]['body']);
        self::assertArrayNotHasKey(self::RUN, $transport->requests[0]['body']);
        self::assertSame(86400, $transport->requests[1]['body'][self::EXECUTION]);
        self::assertSame(3600, $transport->requests[1]['body'][self::RUN]);
        self::assertNull($plain->maxWorkflowExecutionTimeoutSeconds);
        self::assertSame(86400, $bounded->maxWorkflowExecutionTimeoutSeconds);
        self::assertSame(3600, $bounded->maxWorkflowRunTimeoutSeconds);
    }

    public function testUpdateLeavesSetsOrClearsEachMaximumIndependently(): void
    {
        $transport = new FakeTransport(array_fill(0, 3, ['name' => 'orders']));
        $client = $this->client($transport);

        $client->updateNamespace('orders', retentionDays: 7);
        $client->updateNamespace('orders', maxWorkflowRunTimeoutSeconds: 900);
        $client->updateNamespace('orders', maxWorkflowExecutionTimeoutSeconds: null);

        self::assertArrayNotHasKey(self::EXECUTION, $transport->requests[0]['body']);
        self::assertArrayNotHasKey(self::RUN, $transport->requests[0]['body']);
        self::assertSame([self::RUN => 900], $transport->requests[1]['body']);
        self::assertSame([self::EXECUTION => null], $transport->requests[2]['body']);
    }

    public function testOutOfRangeMaximaAreRefusedBeforeARequest(): void
    {
        $transport = new FakeTransport([]);
        $client = $this->client($transport);
        foreach ([0, 3_153_600_001] as $seconds) {
            try {
                $client->updateNamespace('orders', maxWorkflowRunTimeoutSeconds: $seconds);
                self::fail("accepted {$seconds}");
            } catch (InvalidArgumentException) {
            }
        }
        self::assertSame([], $transport->requests);
    }

    private function client(FakeTransport $transport): Client
    {
        return new Client('https://server.invalid', transport: $transport);
    }
}
