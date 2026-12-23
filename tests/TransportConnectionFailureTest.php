<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\Psr18Transport;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Exception\RequestException;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Psr7\Response;
use GuzzleHttp\TransferStats;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;

final class TransportConnectionFailureTest extends TestCase
{
    #[DataProvider('transferFailures')]
    public function testStructuredTransferClassification(mixed $error, bool $retryable, bool $requestError = false): void
    {
        $observations = 0;
        $http = new GuzzleClient([
            'on_stats' => static function () use (&$observations): void {
                ++$observations;
            },
            'handler' => static function (RequestInterface $request, array $options) use ($error, $requestError) {
                self::assertFalse($options['allow_redirects']);
                self::assertFalse($options['http_errors']);
                self::assertTrue($options['synchronous']);
                $options['on_stats'](new TransferStats($request, null, 0.0, $error));

                return Create::rejectionFor($requestError ? new RequestException('Network failure.', $request)
                    : new ConnectException('Network failure.', $request));
            },
        ]);
        $client = new Client('https://server.example', transport: new Psr18Transport($http));

        try {
            $client->heartbeatWorker('worker-1');
            self::fail('The transport should surface the failure without retrying a request.');
        } catch (ServerException $exception) {
            self::assertSame($retryable, $exception->isTransientConnectionFailure());
            self::assertSame(0, $exception->status);
        }
        self::assertSame(1, $observations);
    }

    /** @return iterable<string, array{mixed, bool}> */
    public static function transferFailures(): iterable
    {
        foreach ([5, 6, 7, 28, 52, 55, 56] as $errno) {
            yield "transient cURL {$errno}" => [$errno, true];
        }
        foreach ([55, 56] as $errno) {
            yield "transient cURL {$errno} as Guzzle 7 reports it" => [$errno, true, true];
        }
        yield 'another request error' => [23, false, true];
        foreach ([1, 2, 3, 35, 43, 58, 59, 60, 77, 83, 90, 91, 98, 0] as $errno) {
            yield "permanent cURL {$errno}" => [$errno, false];
        }
        yield 'opaque handler' => [null, false];
        yield 'stream handler boolean' => [true, false];
        yield 'string is not an errno' => ['7', false];
        yield 'local stream failure' => [new \RuntimeException('Stream failed.'), false];
    }

    public function testFailureStatisticsDoNotLeakIntoTheNextRequest(): void
    {
        $calls = 0;
        $http = new GuzzleClient(['handler' => static function (RequestInterface $request, array $options) use (&$calls) {
            if (++$calls === 1) {
                $options['on_stats'](new TransferStats($request, null, 0.0, 7));

                return Create::rejectionFor(new ConnectException('Connection refused.', $request));
            }

            return Create::promiseFor(new Response(200, [], 'invalid JSON'));
        }]);
        $client = new Client('https://server.example', transport: new Psr18Transport($http));

        foreach ([true, false] as $expected) {
            try {
                $client->heartbeatWorker('worker-1');
                self::fail('The request should fail.');
            } catch (ServerException $exception) {
                self::assertSame($expected, $exception->isTransientConnectionFailure());
            }
        }
    }

    public function testOpaquePsrNetworkFailureIsNotSilentlyRetried(): void
    {
        $http = new class implements ClientInterface {
            public function sendRequest(RequestInterface $request): ResponseInterface
            {
                throw new ConnectException('cURL error 7 is just prose, not classification.', $request);
            }
        };

        try {
            (new Client('https://server.example', transport: new Psr18Transport($http)))->heartbeatWorker('worker-1');
            self::fail('The unclassified network failure should be surfaced.');
        } catch (ServerException $exception) {
            self::assertFalse($exception->isTransientConnectionFailure());
        }
    }

    #[DataProvider('answersThatBreakOff')]
    public function testAnAnswerThatBreaksOff(int $status, bool $reset, bool $retryable): void
    {
        if (!extension_loaded('curl') || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Real cURL and process control are required.');
        }
        $listener = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
        self::assertIsResource($listener);
        $address = stream_socket_get_name($listener, false);
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            $connection = stream_socket_accept($listener, 3);
            if ($connection !== false) {
                for ($length = 0; !$reset && ($line = fgets($connection)) !== false && $line !== "\r\n";) {
                    $length = sscanf(strtolower($line), 'content-length: %d')[0] ?? $length;
                }
                if (!$reset && $length > 0) {
                    stream_get_contents($connection, $length);
                }
                fwrite($connection, "HTTP/1.1 {$status} Fixture\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"acknowledged\":");
                usleep(200_000);
                fclose($connection); // With the request unread, the system resets the connection.
            }
            posix_kill(getmypid(), SIGKILL);
        }
        fclose($listener);
        try {
            (new Client('http://'.$address))->heartbeatWorker('worker-1');
            self::fail('The incomplete answer should fail the request.');
        } catch (ServerException $exception) {
            self::assertStringContainsString($reset ? 'cURL error 56' : 'cURL error 18', (string) $exception->getPrevious()?->getMessage());
            self::assertSame($retryable, $exception->isTransientConnectionFailure());
        } finally {
            posix_kill($pid, SIGKILL);
            self::assertSame($pid, pcntl_waitpid($pid, $status));
        }
    }

    /** @return iterable<string, array{int, bool, bool}> */
    public static function answersThatBreakOff(): iterable
    {
        yield 'closed' => [200, false, true];
        yield 'reset' => [201, true, true];
        yield 'a proxy without the Server' => [502, false, true];
        yield 'a refusal is certain without its text' => [401, false, false];
        yield 'a conflict says in its text what it is about' => [409, false, true];
    }

    public function testAConnectionThatTheServerResetsIsClassifiedByTheDefaultTransport(): void
    {
        if (!extension_loaded('curl') || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Real cURL and process control are required.');
        }
        $listener = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
        self::assertIsResource($listener);
        $address = stream_socket_get_name($listener, false);
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            $connection = stream_socket_accept($listener, 3);
            usleep(200_000);
            if ($connection !== false) {
                fclose($connection); // With the request unread, the system resets the connection.
            }
            posix_kill(getmypid(), SIGKILL);
        }
        fclose($listener);
        try {
            (new Client('http://'.$address))->heartbeatWorker('worker-1');
            self::fail('The reset connection should fail the request.');
        } catch (ServerException $exception) {
            self::assertStringContainsString('cURL error 56', (string) $exception->getPrevious()?->getMessage());
            self::assertTrue($exception->isTransientConnectionFailure());
        } finally {
            posix_kill($pid, SIGKILL);
            self::assertSame($pid, pcntl_waitpid($pid, $status));
        }
    }

    public function testRealConnectionRefusalIsClassifiedByTheDefaultTransport(): void
    {
        if (!extension_loaded('curl')) {
            self::markTestSkipped('The default cURL transport requires ext-curl.');
        }
        // Reserve a local port without listening, so no other process can claim it.
        $socket = stream_socket_server('tcp://127.0.0.1:0', $errno, $error, STREAM_SERVER_BIND);
        self::assertIsResource($socket);
        try {
            $address = stream_socket_get_name($socket, false);
            self::assertIsString($address);
            (new Client('http://'.$address))->heartbeatWorker('worker-1');
            self::fail('The reserved non-listening port should refuse the connection.');
        } catch (ServerException $exception) {
            self::assertTrue($exception->isTransientConnectionFailure());
        } finally {
            fclose($socket);
        }
    }
}
