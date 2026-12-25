<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** Somebody who sees a warning or an error in the worker's log looks for a fault. A run that is stopped on purpose has none. */
final class OrdinaryEndsInTheLogTest extends TestCase
{
    private Client $client;
    private string $url;
    private string $id;
    private string $log;
    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->url = $url;
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->id = 'ends-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'ends');
    }

    protected function tearDown(): void
    {
        $this->stop(SIGKILL);
        if (isset($this->log)) {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string, string, list<string>}> where the workflow waits, how the run ends, and the warnings and errors */
    public static function ends(): iterable
    {
        yield 'cancelled at a timer' => ['timer', 'cancel', []];
        yield 'cancelled in a scope' => ['scope', 'cancel', []];
        yield 'cancelled during an activity' => ['activity', 'cancel', []];
        yield 'terminated during an activity' => ['activity', 'terminate', []];
        yield 'out of time in a scope, with time to clean up' => ['scope', 'timeout', []];
        yield 'failed because it cancelled its own scope' => ['own scope', '', ['error worker.handler_failed']];
    }

    #[DataProvider('ends')]
    public function testOnlyAFaultIsAWarningOrAnError(string $form, string $end, array $expected): void
    {
        foreach ($form === 'activity' ? [false, true] : [false] as $activityProcesses) {
            $id = $this->id.($activityProcesses ? '-processes' : '');
            // One worker does one task at a time. The second one delivers the cancellation while the activity runs.
            $this->startWorker($id, $activityProcesses);
            $this->startWorker($id, $activityProcesses);
            $this->until(fn (): bool => substr_count((string) file_get_contents($this->log), 'worker.registered') === 2);
            $timeout = $end === 'timeout' ? 6 : null;
            $this->client->startWorkflow('ends', $id, $id, [$form], runTimeoutSeconds: $timeout, timeoutCleanupSeconds: $timeout === null ? null : 4);
            usleep(1_500_000);
            match ($end) {
                'cancel' => $this->client->cancelWorkflow($id, 'test'),
                'terminate' => $this->client->terminateWorkflow($id, 'test'),
                default => null,
            };
            $this->until(fn (): bool => in_array($this->client->describeWorkflow($id)->status, ['cancelled', 'terminated', 'failed'], true));
            if ($form === 'activity') {
                $this->until(fn (): bool => str_contains((string) file_get_contents($this->log), 'worker.activity_cancelled'));
            }
            $this->stop(SIGTERM);

            $lines = file($this->log, FILE_IGNORE_NEW_LINES);
            self::assertSame($expected, array_values(array_filter($lines, static fn (string $line): bool => !str_starts_with($line, 'info '))));
            file_put_contents($this->log, '');
        }
    }

    private function startWorker(string $queue, bool $activityProcesses): void
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        $logger = new class ($this->log) extends AbstractLogger {
            public function __construct(private readonly string $file)
            {
            }

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                file_put_contents($this->file, "{$level} {$message}\n", FILE_APPEND);
            }
        };
        try {
            $worker = new Worker(new Client($this->url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $queue, logger: $logger, activityProcesses: $activityProcesses);
            $worker->registerWorkflow('ends', self::workflow(...));
            $worker->registerActivity('ends.slow', static function (ActivityContext $context): void {
                for ($i = 0; $i < 100; ++$i) {
                    usleep(200_000);
                    $context->heartbeat();
                }
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
    }

    private function stop(int $signal): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, $signal);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 20;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "The run did not get there in 20 seconds.\n".file_get_contents($this->log));
            usleep(200_000);
        }
    }

    private static function workflow(WorkflowContext $context, string $form): mixed
    {
        return match ($form) {
            'timer' => $context->sleep(60),
            'activity' => $context->activity('ends.slow', [], ['start_to_close_timeout' => 60, 'heartbeat_timeout' => 10]),
            'scope' => $context->cancellationScope(static fn (): mixed => $context->sleep(60)),
            'own scope' => $context->cancellationScope(static function (CancellationScope $scope) use ($context): mixed {
                $scope->cancel('not needed');

                return $context->sleep(60);
            }),
        };
    }
}
