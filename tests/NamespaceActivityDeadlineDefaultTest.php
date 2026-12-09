<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

/**
 * Native gives a newly scheduled activity without a start-to-close, schedule-to-close or
 * heartbeat timeout the namespace's default start-to-close timeout (3,600 seconds unless set).
 */
final class NamespaceActivityDeadlineDefaultTest extends TestCase
{
    private const FIELD = 'default_activity_start_to_close_timeout_seconds';

    public function testCreateSendsTheDefaultOnlyWhenGiven(): void
    {
        $transport = new FakeTransport([
            ['name' => 'orders', 'retention_days' => 30, self::FIELD => 3600],
            ['name' => 'billing', 'retention_days' => 7, self::FIELD => 120],
        ]);
        $client = $this->client($transport);

        $default = $client->createNamespace('orders');
        $custom = $client->createNamespace('billing', retentionDays: 7, defaultActivityStartToCloseTimeoutSeconds: 120);

        self::assertArrayNotHasKey(self::FIELD, $transport->requests[0]['body']);
        self::assertSame(120, $transport->requests[1]['body'][self::FIELD]);
        self::assertSame(3600, $default->defaultActivityStartToCloseTimeoutSeconds);
        self::assertSame(120, $custom->defaultActivityStartToCloseTimeoutSeconds);
    }

    public function testUpdateLeavesSetsOrResetsTheDefault(): void
    {
        $transport = new FakeTransport(array_fill(0, 3, ['name' => 'orders', self::FIELD => 3600]));
        $client = $this->client($transport);

        $client->updateNamespace('orders', description: 'unchanged deadline');
        $client->updateNamespace('orders', defaultActivityStartToCloseTimeoutSeconds: 900);
        $client->updateNamespace('orders', defaultActivityStartToCloseTimeoutSeconds: null);

        self::assertSame(['description' => 'unchanged deadline'], $transport->requests[0]['body']);
        self::assertSame([self::FIELD => 900], $transport->requests[1]['body']);
        self::assertSame([self::FIELD => null], $transport->requests[2]['body']);
        self::assertTrue(array_key_exists(self::FIELD, $transport->requests[2]['body']));
        foreach ($transport->requests as $request) {
            self::assertSame('PUT', $request['method']);
            self::assertStringEndsWith('/api/namespaces/orders', $request['uri']);
        }
    }

    public function testDescriptionsWithoutTheFieldReportNoDefault(): void
    {
        $transport = new FakeTransport([['name' => 'legacy', 'retention_days' => 30]]);

        self::assertNull($this->client($transport)->describeNamespace('legacy')->defaultActivityStartToCloseTimeoutSeconds);
    }

    public function testNonPositiveDefaultsAreRefusedBeforeAnyRequest(): void
    {
        $transport = new FakeTransport();
        $client = $this->client($transport);

        foreach ([0, -5] as $seconds) {
            try {
                $client->updateNamespace('orders', defaultActivityStartToCloseTimeoutSeconds: $seconds);
                self::fail("Expected {$seconds} to be refused.");
            } catch (InvalidArgumentException) {
            }
        }
        $this->expectException(InvalidArgumentException::class);
        try {
            $client->createNamespace('orders', defaultActivityStartToCloseTimeoutSeconds: 0);
        } finally {
            self::assertSame([], $transport->requests);
        }
    }

    private function client(FakeTransport $transport): Client
    {
        return new Client('https://server.example', token: 'operator-token', transport: $transport);
    }
}
