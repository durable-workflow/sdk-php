<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** What PHP prints for an uncaught exception. */
final class ServerExceptionPrintoutTest extends TestCase
{
    #[DataProvider('failures')]
    public function testItIsShortWhenTheMessageSaysWhatToDo(TransportException $failure, string $message, bool $short): void
    {
        $client = new Client('http://localhost:8080', transport: new FakeTransport(handler: static function () use ($failure): never { throw $failure; }));
        try {
            $client->describeWorkflow('order-1');
            self::fail('The request must fail.');
        } catch (ServerException $error) {
            self::assertStringContainsString($message, (string) $error);
            self::assertMatchesRegularExpression('/^#\d+ '.preg_quote(__FILE__, '/').'\((\d+)\)/m', (string) $error);
            self::assertSame($short, !str_contains((string) $error, 'Stack trace:'));
            self::assertSame($short, !str_contains((string) $error, $failure::class));
            self::assertSame($failure, $error->getPrevious());
        }
    }

    /** @return iterable<string, array{TransportException, string, bool}> */
    public static function failures(): iterable
    {
        yield 'no Server' => [new TransportException('HTTP request failed: cURL error 7: Failed to connect', transientConnectionFailure: true), "Can't reach the Durable Workflow Server", true];
        yield 'refused token' => [new TransportException('Unauthenticated.', 401, ['reason' => 'unauthorized']), 'refused the token', true];
        yield 'another failure' => [new TransportException('Server Error', 500), 'Server Error', false];
    }
}
