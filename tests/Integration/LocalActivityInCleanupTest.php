<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** A scope is cancelled, and a local activity cleans up in it. */
final class LocalActivityInCleanupTest extends TestCase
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

    /** @return iterable<string, array{string, bool}> */
    public static function cleanups(): iterable
    {
        foreach (['the workflow cancels the scope', 'the outer scope is cancelled'] as $case) {
            yield "{$case}, in the worker's process" => [$case, false];
            yield "{$case}, in its own process" => [$case, true];
        }
    }

    /** The scope has five seconds for its cleanup, and the local activity takes six. */
    #[DataProvider('cleanups')]
    public function testItRunsOnceAndTheWorkflowGoesOn(string $case, bool $processes): void
    {
        $this->startWorker($processes);
        $run = $this->client()->startWorkflow('cleanup', $this->id, $this->id, [$case]);

        self::assertSame('refunded, went on', $run->result(30), $this->log());
        self::assertSame(1, substr_count($this->log(), 'refund began'), $this->log());
        self::assertStringNotContainsString('handler_failed', $this->log());
    }

    public function testItRunsWhenTheWholeRunIsCancelled(): void
    {
        $this->startWorker(false);
        $client = $this->client();
        $client->startWorkflow('cleanup', $this->id, $this->id, ['the run is cancelled']);
        $this->until(fn (): bool => in_array('TimerScheduled', $this->events($client), true));
        $client->cancelWorkflow($this->id);
        $this->until(fn (): bool => $client->describeWorkflow($this->id)->status === 'cancelled');

        self::assertContains('ActivityCompleted', $this->events($client));
        self::assertSame(1, substr_count($this->log(), 'refund ended'), $this->log());
    }

    /** sdk-php#922: the Server leases the task of a cancelled run for a few seconds only. */
    public function testALongOneRunsOnceInACancelledRun(): void
    {
        $this->startWorker(false, 25);
        $this->startWorker(false, 25);
        $client = $this->client();
        $client->startWorkflow('cleanup', $this->id, $this->id, ['the run is cancelled']);
        $this->until(fn (): bool => in_array('TimerScheduled', $this->events($client), true));
        $client->cancelWorkflow($this->id, cleanupTimeoutSeconds: 120);
        $this->until(fn (): bool => $client->describeWorkflow($this->id)->status === 'cancelled', 60);

        self::assertSame(1, substr_count($this->log(), 'refund began'), $this->log());
    }

    /** Therefore the docs ask for an idempotency key. */
    public function testItRunsAgainAfterItsWorkerIsKilled(): void
    {
        $worker = $this->startWorker(false);
        $run = $this->client()->startWorkflow('cleanup', $this->id, $this->id, ['the workflow cancels the scope']);
        $this->until(fn (): bool => str_contains($this->log(), 'refund began'));
        posix_kill($worker, SIGKILL);
        $this->startWorker(false);

        self::assertSame('refunded, went on', $run->result(40), $this->log());
        self::assertSame(2, substr_count($this->log(), 'refund began'), $this->log());
    }

    public function testItIsRefusedWhileTheEnclosingScopeIsOpen(): void
    {
        $this->startWorker(false);
        $client = $this->client();
        $client->startWorkflow('cleanup', $this->id, $this->id, ['the outer scope stays open']);
        $this->until(fn (): bool => str_contains($this->log(), 'cancellation_scope_local_activity_not_supported'));

        self::assertStringNotContainsString('refund began', $this->log());
        self::assertSame('waiting', $client->describeWorkflow($this->id)->status);
    }

    private static function workflow(WorkflowContext $context, string $case): string
    {
        $result = 'not cancelled';
        $inner = static function (CancellationScope $scope, ?CancellationScope $outer = null) use ($context, $case, &$result): void {
            match ($case) {
                'the workflow cancels the scope', 'the outer scope stays open' => $scope->cancel('give up', 5),
                'the outer scope is cancelled' => $outer?->cancel('give up', 5),
                default => null,
            };
            try {
                $context->sleep(3600);
            } catch (WorkflowCancelled $cancelled) {
                $result = $context->cancellationShield(static fn (): string => $context->localActivity('refund'));
                if ($case === 'the run is cancelled') {
                    throw $cancelled;
                }
            }
        };
        if (str_contains($case, 'outer')) {
            $context->cancellationScope(static function (CancellationScope $outer) use ($context, $inner): void {
                $context->cancellationScope(static fn (CancellationScope $scope) => $inner($scope, $outer));
            });
        } else {
            $context->cancellationScope($inner(...));
        }

        return $result.', '.$context->activity('after');
    }

    private function startWorker(bool $processes, int $seconds = 6): int
    {
        $known = substr_count($this->log(), 'worker.registered');
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;
            $this->until(fn (): bool => substr_count($this->log(), 'worker.registered') > $known);

            return $worker;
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
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $this->id, logger: $logger, activityProcesses: $processes);
            $worker->registerWorkflow('cleanup', self::workflow(...));
            $worker->registerActivity('refund', static function (ActivityContext $context) use ($file, $seconds): string {
                file_put_contents($file, "refund began\n", FILE_APPEND);
                time_sleep_until(microtime(true) + $seconds);
                file_put_contents($file, "refund ended\n", FILE_APPEND);

                return 'refunded';
            });
            $worker->registerActivity('after', static fn (ActivityContext $context): string => 'went on');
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
