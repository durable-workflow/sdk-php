<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** With supportedPatchIds, the Server may record a run in logical turns. A cancellation scope works there too. */
final class TrackedScopeTest extends TestCase
{
    private string $log = '';
    private int $worker = 0;

    protected function tearDown(): void
    {
        if ($this->worker > 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{0: list<string>|null, 1: string, 2?: bool}> */
    public static function runs(): iterable
    {
        foreach (['ends', 'is cancelled by the workflow', 'is cancelled with the run'] as $end) {
            yield "without patches, the scope {$end}" => [null, $end];
            yield "with patches, the scope {$end}" => [[], $end];
            yield "with patches, started before the worker, the scope {$end}" => [[], $end, true];
        }
    }

    /** @param list<string>|null $listed */
    #[DataProvider('runs')]
    public function testAScopeNeedsNoSecondAttempt(?array $listed, string $end, bool $before = false): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $id = 'tracked-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'tracked');
        // The Server records a run in logical turns if every worker of its queue can replay them, and none is no such worker.
        $run = $before ? $client->startWorkflow('tracked', $id, $id, [$end]) : null;
        $this->startWorker($url, $id, $listed);
        $this->until(fn (): bool => str_contains($this->log(), 'worker.registered'));
        $run ??= $client->startWorkflow('tracked', $id, $id, [$end]);
        if ($end === 'is cancelled with the run') {
            usleep(1_500_000);
            $client->cancelWorkflow($id, 'test');
        }
        $this->until(fn (): bool => in_array($client->describeWorkflow($id)->status, ['completed', 'cancelled', 'failed'], true));
        self::assertSame($end === 'is cancelled with the run' ? 'cancelled' : 'completed', $client->describeWorkflow($id)->status, $this->log());
        if ($end !== 'is cancelled with the run') {
            self::assertSame($end, $run->result(10));
        }
        self::assertDoesNotMatchRegularExpression('/^(warning|error) /m', $this->log());
    }

    /** @param list<string>|null $listed */
    private function startWorker(string $url, string $queue, ?array $listed): void
    {
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
            return;
        }
        $logger = new class ($this->log) extends AbstractLogger {
            public function __construct(private readonly string $file)
            {
            }

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                file_put_contents($this->file, "{$level} {$message} ".(($context['exception'] ?? null)?->getMessage() ?? '')."\n", FILE_APPEND);
            }
        };
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $queue, logger: $logger, supportedPatchIds: $listed);
            $worker->registerWorkflow('tracked', self::workflow(...));
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
    }

    private static function workflow(WorkflowContext $context, string $end): string
    {
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $end): mixed {
                if ($end === 'is cancelled by the workflow') {
                    $scope->cancel('not needed');
                }

                return $context->sleep($end === 'ends' ? 1 : 60);
            });
        } catch (\DurableWorkflow\Exception\WorkflowCancelled $cancelled) {
            if ($end !== 'is cancelled by the workflow') {
                throw $cancelled;
            }
        }

        return $end;
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 30;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in 30 seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
