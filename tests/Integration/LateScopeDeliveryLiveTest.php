<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use GuzzleHttp\Psr7\HttpFactory;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestFactoryInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Log\AbstractLogger;

/** The cleanup time of a cancelled scope counts from the delivery of its cancellation (durable-workflow/server#2054). */
final class LateScopeDeliveryLiveTest extends TestCase
{
    private string $id;
    private string $log = '';
    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'cleanup-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'cleanup');
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    public function testADeliveryInTime(): void
    {
        $this->startWorker(false);
        $run = $this->client()->startWorkflow('cleanup', $this->id, $this->id);

        $this->assertTheWholeTimeIsLeft($run->result(30));
    }

    public function testADeliveryAfterMoreThanTheCleanupTime(): void
    {
        $client = $this->client();
        $this->startWorker(true);
        $run = $client->startWorkflow('cleanup', $this->id, $this->id);
        $this->until(fn (): bool => str_contains($this->log(), 'about to deliver'));
        time_sleep_until(microtime(true) + 31);
        self::assertContains('ScopeCancellationRequested', $this->events($client));
        self::assertNotContains('CancellationScopeDeliveryPrepared', $this->events($client));
        $this->startWorker(false);

        if ($this->acceptsALateDelivery()) {
            $this->assertTheWholeTimeIsLeft($run->result(60));
        } else {
            $this->until(fn (): bool => str_contains($this->log(), "The scope's cleanup time is over"), 60);
        }
    }

    private function assertTheWholeTimeIsLeft(mixed $remaining): void
    {
        self::assertIsFloat($remaining, $this->log());
        self::assertGreaterThan(20.0, $remaining);
        self::assertLessThanOrEqual(30.0, $remaining);
    }

    /** From Server 3.79.0 on. */
    private function acceptsALateDelivery(): bool
    {
        $info = file_get_contents(getenv('DURABLE_WORKFLOW_RUNTIME_URL').'/api/cluster/info', context: stream_context_create(['http' => [
            'header' => ['Authorization: Bearer '.(getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client')],
        ]]));

        return str_contains((string) $info, '"late_delivery":true');
    }

    /** @param bool $dies whether it dies when it's about to deliver the cancellation */
    private function startWorker(bool $dies): void
    {
        $known = substr_count($this->log(), 'worker.registered');
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;
            $this->until(fn (): bool => substr_count($this->log(), 'worker.registered') > $known);

            return;
        }
        $file = $this->log;
        $logger = new class ($file) extends AbstractLogger {
            public function __construct(private readonly string $file)
            {
            }

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                file_put_contents($this->file, "{$level} {$message} ".(($context['exception'] ?? null)?->getMessage() ?? '')."\n", FILE_APPEND);
            }
        };
        $requests = new class ($file) implements RequestFactoryInterface {
            public function __construct(private readonly string $file)
            {
            }

            public function createRequest(string $method, $uri): RequestInterface
            {
                if (str_ends_with((string) $uri, '/cancellation-scopes/prepare')) {
                    file_put_contents($this->file, "about to deliver\n", FILE_APPEND);
                    posix_kill(posix_getpid(), SIGKILL);
                }

                return (new HttpFactory())->createRequest($method, $uri);
            }
        };
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), transport: $dies ? new Psr18Transport(requestFactory: $requests) : null, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $this->id, logger: $logger);
            $worker->registerWorkflow('cleanup', static fn (WorkflowContext $context): float =>
                $context->cancellationScope(static function (CancellationScope $scope) use ($context): float {
                    $scope->cancel('give up');
                    try {
                        $context->sleep(3600);
                    } catch (WorkflowCancelled $cancelled) {
                        return (float) $cancelled->context?->remaining();
                    }

                    return -1.0;
                }));
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    /** @return list<string> */
    private function events(Client $client): array
    {
        return array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false), 'event_type');
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds, int $seconds = 30): void
    {
        $deadline = microtime(true) + $seconds;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in {$seconds} seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
