<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** A worker is asked to stop in the middle of its work, as in every deployment. The run must not notice. */
final class WorkerStopTest extends TestCase
{
    private string $log = '';
    /** @var list<int> */
    private array $workers = [];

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

    /** @return iterable<string, array{bool, bool, bool}> */
    public static function workers(): iterable
    {
        foreach ([false, true] as $heartbeats) {
            $how = $heartbeats ? 'with heartbeats' : 'without heartbeats';
            yield "in the worker's process, {$how}" => [false, false, $heartbeats];
            yield "in its own process, {$how}" => [true, false, $heartbeats];
            yield "recorded before its start, in the worker's process, {$how}" => [false, true, $heartbeats];
            yield "recorded before its start, in its own process, {$how}" => [true, true, $heartbeats];
        }
    }

    #[DataProvider('workers')]
    public function testAStoppingWorkerFinishesTheLocalActivitiesOfItsTask(bool $processes, bool $recorded, bool $heartbeats): void
    {
        [$client, $id] = $this->begin();
        $worker = $this->startWorker($id, $processes);
        $run = $client->startWorkflow('stopped', $id, $id, [1.5, $heartbeats, $recorded]);
        $this->until(fn (): bool => str_contains($this->log(), 'first began'));
        posix_kill($worker, SIGTERM);
        $this->until(fn (): bool => $this->ended($worker));
        if ($recorded) {
            $this->startWorker($id, $processes);
        }

        self::assertSame('first, second', $run->result(20), $this->log());
        self::assertSame(['first began', 'first ended', 'second began', 'second ended'], $this->steps());
    }

    /** @return iterable<string, array{bool, bool, bool}> */
    public static function workersThatCanEndIt(): iterable
    {
        foreach (self::workers() as $name => $worker) {
            if ($worker[0] || $worker[2]) { // PHP can't end a function in its own process that sends no heartbeat.
                yield $name => $worker;
            }
        }
    }

    #[DataProvider('workersThatCanEndIt')]
    public function testAnotherWorkerGoesOnWhenTheTimeToStopIsOver(bool $processes, bool $recorded, bool $heartbeats): void
    {
        [$client, $id] = $this->begin();
        $worker = $this->startWorker($id, $processes, 1.0);
        $run = $client->startWorkflow('stopped', $id, $id, [6.0, $heartbeats, $recorded]);
        $this->until(fn (): bool => str_contains($this->log(), 'first began'));
        $stopped = microtime(true);
        posix_kill($worker, SIGTERM);
        $this->until(fn (): bool => $this->ended($worker));
        self::assertLessThan(5.0, microtime(true) - $stopped, $this->log());
        self::assertNotContains('first ended', $this->steps());

        $this->startWorker($id, $processes);
        self::assertSame('first, second', $run->result(100), $this->log());
    }

    /** The Server gives the tasks of a worker that says nothing for 30 seconds to another one. All cases run at once, because each takes 45 seconds. */
    public function testASlowStopLeavesNothingToAnotherWorker(): void
    {
        [$client, $id] = $this->begin();
        $runs = $stopping = $ids = [];
        foreach (['local', 'activity', 'pause'] as $step) {
            foreach ([false, true] as $processes) {
                $name = $step.($processes ? ' in its own process' : '');
                $queue = $id.'-'.count($runs);
                $stopping[$name] = $this->startWorker($queue, $processes, 60.0);
                $runs[$name] = $client->startWorkflow('slow', $queue, $queue, [$step, $name]);
                $this->until(fn (): bool => str_contains($this->log(), "step {$name} began"));
                usleep(2_000_000);
                posix_kill($stopping[$name], SIGTERM);
                $ids[$name] = $client->listWorkers($queue)['workers'][0]['worker_id'];
                $this->startWorker($queue, $processes);
            }
        }
        sleep(20);
        foreach ($ids as $name => $worker) {
            // The Server also takes the renewal of a lease for a heartbeat, but after 30 seconds the other worker's poll can come first.
            $heard = new \DateTimeImmutable($client->describeWorker($worker)['last_heartbeat_at']);
            self::assertGreaterThan(microtime(true) - 15, (float) $heard->format('U.u'), "The worker stopped its heartbeats: {$name}.");
        }
        foreach ($runs as $name => $run) {
            self::assertSame($name, $run->result(100), $this->log());
            $this->until(fn (): bool => $this->ended($stopping[$name]));
            $steps = array_values(array_filter($this->steps(), static fn (string $step): bool => in_array($step, ["{$name} began", "{$name} ended"], true)));
            self::assertSame(["{$name} began", "{$name} ended"], $steps, $this->log());
        }
    }

    /** Docker kills a container 10 seconds after SIGTERM, Kubernetes 30 seconds after. */
    #[TestWith([false, false], "in the worker's process")]
    #[TestWith([true, false], 'in its own process')]
    #[TestWith([false, true], "recorded before its start, in the worker's process")]
    #[TestWith([true, true], 'recorded before its start, in its own process')]
    public function testAnotherWorkerGoesOnAfterAKill(bool $processes, bool $recorded): void
    {
        [$client, $id] = $this->begin();
        $worker = $this->startWorker($id, $processes);
        $run = $client->startWorkflow('stopped', $id, $id, [4.0, false, $recorded]);
        $this->until(fn (): bool => str_contains($this->log(), 'first began'));
        posix_kill($worker, SIGTERM);
        usleep(1_000_000);
        posix_kill($worker, SIGKILL);
        $this->until(fn (): bool => $this->ended($worker));
        self::assertNotContains('first ended', $this->steps());

        $this->startWorker($id, $processes);
        self::assertSame('first, second', $run->result(100), $this->log());
        self::assertSame(['first began', 'first began', 'first ended', 'second began', 'second ended'], $this->steps());
    }

    /** @return iterable<string, array{string}> */
    public static function handlers(): iterable
    {
        foreach (['query', 'validator', 'update', 'side effect'] as $handler) {
            yield "a {$handler}" => [$handler];
        }
    }

    /** Two workers run. The one that gets the handler is asked to stop in the middle of it. */
    #[DataProvider('handlers')]
    public function testAStoppingWorkerFinishesItsHandler(string $handler): void
    {
        [$client, $id] = $this->begin();
        $workers = [$this->startWorker($id), $this->startWorker($id)];
        $run = $client->startWorkflow('asked', $id, $id, [$handler]);
        if ($handler === 'query') {
            self::assertSame('answered', $run->query('ask'), $this->log());
        } elseif ($handler !== 'side effect') {
            self::assertSame('updated', $run->update('change', [$handler], waitTimeoutSeconds: 20), $this->log());
        }
        $run->signal('go');

        self::assertSame('done', $run->result(20), $this->log());
        $this->until(fn (): bool => $this->ended($workers[0]) || $this->ended($workers[1]));
        self::assertSame(["{$handler} began", "{$handler} ended"], $this->steps(), $this->log());
    }

    /** @return array{Client, string} */
    private function begin(): array
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->log = (string) tempnam(sys_get_temp_dir(), 'stopped');

        return [new Client(getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client'),
            'stopped-'.bin2hex(random_bytes(6))];
    }

    private function startWorker(string $queue, bool $processes = false, ?float $timeout = null): int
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
                $queue, logger: $logger, activityProcesses: $processes, shutdownTimeoutSeconds: $timeout);
            $worker->registerActivity('step', static function (ActivityContext $context, string $name, float $seconds, bool $heartbeats) use ($file): string {
                file_put_contents($file, "step {$name} began\n", FILE_APPEND);
                $end = microtime(true) + $seconds;
                while (microtime(true) < $end) {
                    time_sleep_until(min($end, microtime(true) + 0.2) + 0.001);
                    if ($heartbeats) {
                        $context->heartbeat(['at' => $name]);
                    }
                }
                file_put_contents($file, "step {$name} ended\n", FILE_APPEND);

                return $name;
            });
            // Without a retry policy, a local activity has one attempt. With a cancellation policy, the Server records its start, and counts an attempt that was cut off.
            $worker->registerWorkflow('stopped', static fn (WorkflowContext $context, float $seconds, bool $heartbeats, bool $recorded): string =>
                $context->localActivity('step', ['first', $seconds, $heartbeats], $recorded ? ['retry_policy' => ['max_attempts' => 2], 'cancellation_policy' => 'try_cancel'] : [])
                    .', '.$context->localActivity('step', ['second', 0.1, $heartbeats]));
            $worker->registerActivity('fails once', static function (ActivityContext $context, string $name) use ($file): string {
                file_put_contents($file, "step {$name} ".($context->attemptNumber === 1 ? 'began' : 'ended')."\n", FILE_APPEND);

                return $context->attemptNumber === 1 ? throw new \RuntimeException('once') : $name;
            });
            $worker->registerWorkflow('slow', static fn (WorkflowContext $context, string $step, string $name): string => match ($step) {
                'local' => $context->localActivity('step', [$name, 45.0, false]),
                'activity' => $context->activity('step', [$name, 45.0, false], ['retry_policy' => ['max_attempts' => 1]]),
                'pause' => $context->localActivity('fails once', [$name], ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [45]]]),
            });
            $process = posix_getpid();
            $stopInTheMiddle = static function (string $handler) use ($file, $process): void {
                file_put_contents($file, "step {$handler} began\n", FILE_APPEND);
                posix_kill($process, SIGTERM);
                time_sleep_until(microtime(true) + 1.5);
                file_put_contents($file, "step {$handler} ended\n", FILE_APPEND);
            };
            $worker->registerWorkflow('asked', static function (WorkflowContext $context, string $handler) use ($stopInTheMiddle): string {
                if ($handler === 'side effect') {
                    $context->sideEffect(static fn () => $stopInTheMiddle($handler));
                }
                $context->waitCondition(static fn (): bool => $context->signals('go') !== []);

                return 'done';
            });
            $worker->declareSignal('asked', 'go');
            $worker->registerQuery('asked', 'ask', static function (QueryContext $context) use ($stopInTheMiddle): string {
                $stopInTheMiddle('query');

                return 'answered';
            });
            $worker->registerUpdate('asked', 'change', static function (QueryContext $context, string $handler) use ($stopInTheMiddle): string {
                if ($handler === 'update') {
                    $stopInTheMiddle($handler);
                }

                return 'updated';
            });
            $worker->registerUpdateValidator('asked', 'change', static function (QueryContext $context, string $handler) use ($stopInTheMiddle): void {
                if ($handler === 'validator') {
                    $stopInTheMiddle($handler);
                }
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        exit(1);
    }

    private function ended(int $worker): bool
    {
        if (pcntl_waitpid($worker, $status, WNOHANG) !== $worker) {
            return false;
        }
        $this->workers = array_values(array_diff($this->workers, [$worker]));

        return true;
    }

    /** @return list<string> */
    private function steps(): array
    {
        preg_match_all('/^step (.+)$/m', $this->log(), $steps);

        return $steps[1];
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
            usleep(50_000);
        }
    }
}
