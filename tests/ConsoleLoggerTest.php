<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\ConsoleLogger;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

final class ConsoleLoggerTest extends TestCase
{
    public function testItShowsWhatTheWorkerServesAndHowToStopIt(): void
    {
        self::assertSame(
            ['Registered and polling: runtime=http://localhost:8080 namespace=default queue=orders workflows=[orders.ship] activities=[]. Press Ctrl+C to stop.'],
            $this->lines(static fn (ConsoleLogger $log) => $log->info('worker.registered', [
                'task_queue' => 'orders', 'server' => 'http://localhost:8080', 'namespace' => 'default',
                'workflow_types' => ['orders.ship'], 'activity_types' => [],
            ])),
        );
    }

    public function testAFailureNamesTheHandlerTheErrorAndTheRun(): void
    {
        $error = new \RuntimeException("mail server\nsaid no");
        $task = ['workflow_id' => 'order-7', 'run_id' => 'run-1', 'activity_type' => 'orders.mail', 'exception' => $error];

        self::assertSame([
            'ERROR Activity "orders.mail" failed: mail server said no (RuntimeException in '.$error->getFile().':'.$error->getLine().') [workflow order-7, run run-1]',
            'ERROR Workflow "orders.ship" failed: mail server said no (RuntimeException in '.$error->getFile().':'.$error->getLine().') [workflow order-7, run run-1]',
            'WARNING worker.session_invalid: gone',
        ], $this->lines(static function (ConsoleLogger $log) use ($task): void {
            $log->error('worker.handler_failed', ['handler_kind' => 'activity', 'handler' => 'attempt-1'] + $task);
            $log->error('worker.handler_failed', ['handler_kind' => 'workflow', 'handler' => 'orders.ship'] + $task);
            $log->warning('worker.session_invalid', ['reason' => 'gone']);
        }));
    }

    public function testAResultThatWasNotSentIsExplained(): void
    {
        $lines = [];
        $logger = new ConsoleLogger(static function (string $line) use (&$lines): void { $lines[] = $line; });
        $logger->error('worker.outcome_unpublished', ['task_id' => 'task-1', 'task_kind' => 'activity', 'activity_type' => 'charge',
            'workflow_id' => 'order-1', 'run_id' => 'run-1', 'attempt_number' => 2, 'exception' => new \RuntimeException('Connection timed out.')]);
        self::assertCount(1, $lines);
        self::assertStringContainsString(
            " ERROR Activity \"charge\" finished, but the Server didn't confirm its result: Connection timed out. If it didn't arrive, the Server counts the attempt as failed", $lines[0]);
        self::assertStringContainsString('workflow order-1', $lines[0]);
    }

    public function testItHidesOtherWorkerMessagesAndKeepsWorkflowLogs(): void
    {
        self::assertSame(['Packing order 7 [workflow order-7]'], $this->lines(static function (ConsoleLogger $log): void {
            $log->info('worker.starting', []);
            $log->info('worker.activity_continuation', []);
            $log->info('Packing order 7', ['workflow_id' => 'order-7']);
        }));
    }

    public function testARequestThatKeepsFailingIsNotShownEveryTime(): void
    {
        self::assertSame([
            'WARNING Request failed (registration): refused Trying again.',
            'WARNING Request failed (registration): closed Trying again.',
        ], $this->lines(static function (ConsoleLogger $log): void {
            foreach (['refused', 'refused', 'refused', 'closed'] as $message) {
                $log->warning('worker.retrying', ['operation' => 'registration', 'exception' => new \RuntimeException($message)]);
            }
        }));
    }

    public function testAWorkerUsesItOnlyWithoutALoggerAndADiagnosticListener(): void
    {
        // PHPUnit's own process is left out, so ask another one.
        $code = <<<'PHP'
            require $argv[1];
            $client = new DurableWorkflow\Client('https://server.example');
            $logger = static fn (object $owner): string => get_class((new ReflectionProperty($owner, 'logger'))->getValue($owner));
            echo json_encode([
                $logger($client),
                $logger(DurableWorkflow\Worker::create($client, 'orders')),
                $logger(DurableWorkflow\Worker::create($client, 'orders', logger: new Psr\Log\NullLogger())),
                $logger(DurableWorkflow\Worker::create($client, 'orders', diagnosticListener: static function (): void {})),
            ]);
            PHP;
        exec(implode(' ', array_map('escapeshellarg', [PHP_BINARY, '-r', $code, '--', dirname(__DIR__).'/vendor/autoload.php'])), $output);

        self::assertSame([ConsoleLogger::class, ConsoleLogger::class, NullLogger::class, NullLogger::class], json_decode(implode('', $output), true));
        $client = new Client('https://server.example', transport: new FakeTransport([]));
        self::assertInstanceOf(NullLogger::class, (new \ReflectionProperty(Client::class, 'logger'))->getValue($client));
    }

    #[DataProvider('refusals')]
    public function testARefusedStartSaysWhatToDo(TransportException $refusal, string $message, int $status, ?string $reason): void
    {
        $client = new Client('https://user:secret@server.example/durable?key=secret', transport: new FakeTransport(handler: static fn () => throw $refusal));
        try {
            $client->startWorkflow('orders.ship', 'order-7', 'orders');
            self::fail('The start was refused.');
        } catch (ServerException $exception) {
            self::assertSame($message, $exception->getMessage());
            self::assertSame($status, $exception->status);
            self::assertSame($reason, $exception->reason);
        }
    }

    /** @return iterable<string, array{TransportException, string, int, string|null}> */
    public static function refusals(): iterable
    {
        yield 'unreachable' => [
            new TransportException('HTTP request failed: cURL error 7: Failed to connect to server.example port 443 (see https://curl.se/libcurl/c/libcurl-errors.html) for https://server.example/api/workflows', transientConnectionFailure: true),
            "Can't reach the Durable Workflow Server at https://server.example/durable. Check that it's running and that the address is right. Failed to connect to server.example port 443.", 0, null,
        ];
        // These may have reached the Server, so "can't reach" would be wrong.
        foreach (['The control-plane HTTP request timed out.', 'HTTP request failed: cURL error 28: Operation timed out after 5000 milliseconds with 0 bytes received',
            'HTTP request failed: cURL error 56: Recv failure: Connection reset by peer'] as $lost) {
            yield $lost => [new TransportException($lost, transientConnectionFailure: true), $lost, 0, null];
        }
        yield 'token' => [
            new TransportException('Invalid or missing authentication token.', 401, ['reason' => 'unauthorized', 'message' => 'Invalid or missing authentication token.']),
            'The Durable Workflow Server at https://server.example/durable refused the token of this client request (HTTP 401). Check the controlToken or token argument of the Client. The Server said: Invalid or missing authentication token.', 401, 'unauthorized',
        ];
        foreach (['signal', 'update'] as $kind) {
            yield "{$kind} with an optional parameter" => [
                new TransportException("unsupported_{$kind}_contract", 422, ['reason' => "unsupported_{$kind}_contract"]),
                "The Server refused this {$kind}, because its declaration in the worker has a parameter that the Server cannot check: one with a default value, or with a type other than int, float, string, bool, array or mixed. Make the parameter required, and leave out a type like ?int. For optional arguments, declare ...\$arguments at the end. Then start a new run, because an open one keeps its declaration (HTTP 422).",
                422, "unsupported_{$kind}_contract",
            ];
        }
        yield 'used workflow ID' => [
            new TransportException('Server returned HTTP 409.', 409, ['reason' => 'instance_already_started', 'message' => null]),
            'The workflow ID "order-7" is already in use in namespace "default". Choose a new ID for a new run. To join a run that\'s still open, pass duplicatePolicy: \'use-existing\' (HTTP 409).', 409, 'instance_already_started',
        ];
        yield 'only a reason' => [
            new TransportException('Server returned HTTP 409.', 409, ['reason' => 'task_queue_draining', 'message' => null]),
            'Server returned HTTP 409: task_queue_draining.', 409, 'task_queue_draining',
        ];
    }

    /** @return list<string> */
    private function lines(\Closure $write): array
    {
        $stream = fopen('php://memory', 'w+');
        self::assertIsResource($stream);
        $write(new ConsoleLogger($stream));
        rewind($stream);
        $text = trim((string) stream_get_contents($stream));

        return array_map(static fn (string $line): string => (string) preg_replace('/^\d\d:\d\d:\d\d /', '', $line), explode(PHP_EOL, $text));
    }
}
