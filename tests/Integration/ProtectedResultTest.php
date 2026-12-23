<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * With payload protection, a client reads the results of queries, updates and workflows from their encrypted envelopes.
 * The Server puts a placeholder beside each of them. DURABLE_WORKFLOW_SCOPES_URL names the Server.
 */
final class ProtectedResultTest extends TestCase
{
    private const PRIVATE_TEXT = 'Ada Example';

    private int $worker = 0;

    protected function tearDown(): void
    {
        if ($this->worker !== 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    #[DataProvider('orders')]
    public function testEveryResultIsReadFromItsEncryptedEnvelope(bool $workerFirst): void
    {
        $replies = [];
        $client = $this->client(new ObservedTransport(after: static function (string $uri, ?array $reply) use (&$replies): void {
            $replies[] = [$uri, $reply];
        }));
        $queue = 'php-protected-result-'.bin2hex(random_bytes(4));
        if ($workerFirst) {
            $this->startWorker($queue);
            $deadline = microtime(true) + 20;
            while (($client->listWorkers($queue)['workers'] ?? []) === [] && microtime(true) < $deadline) {
                usleep(100_000);
            }
        }
        $handle = $client->startWorkflow('protected-result', $queue, $queue);
        if (!$workerFirst) {
            // The Server knows no worker for this workflow yet, so it names no signature for its queries and updates.
            $this->startWorker($queue);
        }

        self::assertSame(['customer' => self::PRIVATE_TEXT], $handle->query('customer'));
        self::assertSame(['renamed' => self::PRIVATE_TEXT], $handle->update('rename', [self::PRIVATE_TEXT]));
        $receipt = $client->updateWorkflowReceipt($queue, 'rename', [self::PRIVATE_TEXT], 'accepted');
        self::assertSame(['renamed' => self::PRIVATE_TEXT], $client->updateOutcome($queue, $receipt['update_id'], waitTimeoutSeconds: 20));
        $handle->signal('finish', ['now']);
        self::assertSame(['done' => self::PRIVATE_TEXT], $handle->result(timeoutSeconds: 30));

        self::assertStringNotContainsString(self::PRIVATE_TEXT, json_encode($replies, JSON_THROW_ON_ERROR));
        $placeholders = array_filter(array_column($replies, 1), static fn (?array $reply): bool => ($reply['result'] ?? null) === ['$type' => 'protected', 'version' => 1]);
        self::assertNotSame([], $placeholders, 'This Server sends no placeholder, so the test shows nothing.');
    }

    /** @return iterable<string, array{bool}> */
    public static function orders(): iterable
    {
        yield 'worker first' => [true];
        yield 'run first' => [false];
    }

    private function client(?ObservedTransport $transport = null): Client
    {
        $url = getenv('DURABLE_WORKFLOW_SCOPES_URL');
        if (!is_string($url) || $url === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_SCOPES_URL to run this connected check.');
        }
        if (!function_exists('pcntl_fork') || !function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('This check needs pcntl and sodium.');
        }
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($url, token: is_string($token) && $token !== '' ? $token : 'test-token', transport: $transport,
            payloadProtection: new PayloadProtection(['live' => str_repeat('k', 32)], 'live'));
    }

    private function startWorker(string $queue): void
    {
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid !== 0) {
            $this->worker = $pid;

            return;
        }
        try {
            $worker = new Worker($this->client(), $queue);
            $worker->registerWorkflow('protected-result', static function (WorkflowContext $context): array {
                $context->waitCondition(static fn (): bool => $context->signals('finish') !== [], 'finish');

                return ['done' => self::PRIVATE_TEXT];
            });
            $worker->declareSignal('protected-result', 'finish', static function (string $when): void {
            });
            $worker->registerQuery('protected-result', 'customer', static fn (QueryContext $context): array => ['customer' => self::PRIVATE_TEXT]);
            $worker->registerUpdate('protected-result', 'rename', static fn (QueryContext $context, string $name): array => ['renamed' => $name]);
            $worker->run(2);
        } catch (\Throwable $exception) {
            fwrite(STDERR, $exception::class.': '.$exception->getMessage()."\n");
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
