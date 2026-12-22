<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\WorkflowStillRunning;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** A client that waits for a result outlives a Server that's away for a while (durable-workflow/.github#928). */
final class ResultOutageTest extends TestCase
{
    /** @return iterable<string, array{TransportException}> */
    public static function outages(): iterable
    {
        yield 'no connection' => [new TransportException('Connection refused', transientConnectionFailure: true)];
        yield 'a timeout' => [new TransportException('The control-plane HTTP request timed out.', response: ['reason' => 'request_timeout'], transientConnectionFailure: true)];
        yield 'a proxy' => [new TransportException('Bad Gateway', 502)];
        yield 'a busy database' => [new TransportException('Storage is unavailable.', 503, ['reason' => 'storage_unavailable'])];
        yield 'another reason' => [new TransportException('Unavailable.', 503, ['reason' => 'backend_lock_pressure'])];
        yield 'a slow proxy' => [new TransportException('Gateway Timeout', 504)];
        yield 'too many requests' => [new TransportException('Slow down.', 429, ['reason' => 'rate_limited'])];
    }

    #[DataProvider('outages')]
    public function testItAsksAgainAndWarnsOnce(TransportException $outage): void
    {
        [$client, $log, $requests] = $this->client([$outage, $outage, $outage, 'running', 'completed']);

        self::assertNull($client->workflowResult('order-42', timeoutSeconds: 20, pollIntervalSeconds: 0.01));

        self::assertCount(6, $requests, 'three failed reads, two answers and the history');
        self::assertCount(1, $log);
        self::assertStringStartsWith('warning can\'t read workflow "order-42", trying again until the wait is over: ', $log[0]);
    }

    public function testTheLastReadIsRepeatedToo(): void
    {
        [$client, $log, $requests] = $this->client(['completed', new TransportException('Connection reset', transientConnectionFailure: true)]);

        self::assertNull($client->workflowResult('order-42'));

        self::assertCount(3, $requests);
        self::assertStringEndsWith('/history', $requests[1]);
        self::assertSame($requests[1], $requests[2]);
        self::assertCount(1, $log);
    }

    public function testTheErrorSaysHowLongTheServerWasAway(): void
    {
        $outage = new TransportException('Storage is unavailable.', 503, ['reason' => 'storage_unavailable']);
        [$client, $log] = $this->client(array_fill(0, 1000, $outage));
        $started = microtime(true);
        try {
            $client->workflowResult('order-42', timeoutSeconds: 1.2);
            self::fail('The Server is away.');
        } catch (ServerException $exception) {
            self::assertStringStartsWith('The Durable Workflow Server was away for a second while the client waited for workflow "order-42". The workflow may still be running. Last error: ',
                $exception->getMessage());
            self::assertSame([503, 'storage_unavailable'], [$exception->status, $exception->reason]);
        }
        self::assertEqualsWithDelta(1.2, microtime(true) - $started, 0.4);
        self::assertCount(1, $log);
    }

    public function testItWaitsAsLongAsTheServerSays(): void
    {
        [$client] = $this->client([new TransportException('Slow down.', 429, ['reason' => 'rate_limited', 'retry_after_seconds' => 1]), 'completed']);
        $started = microtime(true);

        $client->workflowResult('order-42');

        self::assertGreaterThan(0.95, microtime(true) - $started);
    }

    /** @return iterable<string, array{int}> */
    public static function answers(): iterable
    {
        yield 'refused token' => [401];
        yield 'forbidden' => [403];
        yield 'unknown workflow' => [404];
        yield 'an error in the Server' => [500];
    }

    #[DataProvider('answers')]
    public function testAnAnswerEndsTheWait(int $status): void
    {
        [$client, $log, $requests] = $this->client([new TransportException('No.', $status, ['reason' => 'no'])]);
        try {
            $client->workflowResult('order-42');
            self::fail("HTTP {$status} is an answer.");
        } catch (ServerException $exception) {
            self::assertSame($status, $exception->status);
        }
        self::assertCount(1, $requests);
        self::assertCount(0, $log);
    }

    public function testAnOutageDoesNotExtendTheWait(): void
    {
        $outage = new TransportException('Connection refused', transientConnectionFailure: true);
        [$client] = $this->client([$outage, ...array_fill(0, 1000, 'running')]);
        $this->expectException(WorkflowStillRunning::class);

        $client->workflowResult('order-42', timeoutSeconds: 0.8);
    }

    public function testAWaitForAnUpdateOutlivesAnOutageToo(): void
    {
        $away = new TransportException('Connection refused', transientConnectionFailure: true);
        $done = ['update_id' => 'upd-1', 'update_status' => 'completed', 'result_envelope' => (new AvroPayloadCodec())->envelope('done')];
        [$client, $answers, $requests] = $this->updates([$away, ['capabilities' => ['update_outcome_reads' => true]], $away, new TransportException('Bad Gateway', 502), $done]);

        self::assertSame('done', $client->updateOutcome('order-42', 'upd-1', waitTimeoutSeconds: 20));
        self::assertCount(0, $answers);
        self::assertStringEndsWith('/updates/upd-1?wait_for=completed&wait_timeout_seconds=20', $requests[2]);
    }

    public function testTheUpdateErrorSaysHowLongTheServerWasAway(): void
    {
        $away = new TransportException('Bad Gateway', 502);
        [$client] = $this->updates([['capabilities' => ['update_outcome_reads' => true]], ...array_fill(0, 1000, $away)]);
        $this->expectException(ServerException::class);
        $this->expectExceptionMessage('The Durable Workflow Server was away for a second while the client waited for update "upd-1" of workflow "order-42".');

        $client->updateOutcome('order-42', 'upd-1', waitTimeoutSeconds: 1);
    }

    /** Reading a receipt and sending an update are single requests, and the caller decides about a repeat. */
    public function testOnlyAWaitIsRepeated(): void
    {
        $away = new TransportException('Bad Gateway', 502);
        [$client, , $requests] = $this->updates([['capabilities' => ['update_outcome_reads' => true]], $away, $away]);
        foreach ([fn () => $client->updateOutcomeReceipt('order-42', 'upd-1'), fn () => $client->updateWorkflow('order-42', 'rename')] as $call) {
            try {
                $call();
                self::fail('The Server is away.');
            } catch (ServerException $exception) {
                self::assertSame(502, $exception->status);
            }
        }
        self::assertCount(3, $requests);
    }

    /**
     * @param list<TransportException|array<string, mixed>> $answers
     * @return array{Client, \ArrayObject<int, TransportException|array<string, mixed>>, \ArrayObject<int, string>}
     */
    private function updates(array $answers): array
    {
        $left = new \ArrayObject($answers);
        $requests = new \ArrayObject();
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use ($left, $requests): array {
            $requests[] = $uri;
            $key = array_key_first($left->getArrayCopy());
            self::assertNotNull($key, "No answer for {$uri}");
            $answer = $left[$key];
            unset($left[$key]);

            return $answer instanceof TransportException ? throw $answer : $answer;
        });

        return [new Client('https://server.example', transport: $transport), $left, $requests];
    }

    /**
     * @param list<TransportException|string> $answers a failure or the run's status, in order
     * @return array{Client, \ArrayObject<int, string>, \ArrayObject<int, string>}
     */
    private function client(array $answers): array
    {
        $log = new \ArrayObject();
        $requests = new \ArrayObject();
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use (&$answers, $requests): array {
            $requests[] = $uri;
            $answer = ($answers[0] ?? null) instanceof TransportException || !str_contains($uri, '/history') ? array_shift($answers) : 'history';
            if ($answer instanceof TransportException) {
                throw $answer;
            }

            return $answer === 'history' ? ['events' => []]
                : ['workflow_id' => 'order-42', 'run_id' => 'run-1', 'workflow_type' => 'greeter', 'status' => $answer, 'output' => null];
        });
        $logger = new class ($log) extends AbstractLogger {
            /** @param \ArrayObject<int, string> $lines */
            public function __construct(private readonly \ArrayObject $lines)
            {
            }

            public function log($level, $message, array $context = []): void
            {
                $this->lines[] = "{$level} {$message}";
            }
        };

        return [new Client('https://server.example', transport: $transport, logger: $logger), $log, $requests];
    }
}
