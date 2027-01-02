<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\Exception\WorkflowCancelled;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * The Server's answer about a local activity can come just after the time limit if the request arrived just before it. The worker refused
 * that answer: the workflow task failed, a result that was ready in time got lost, or the run waited until the task's lease was over.
 */
final class AnswerAfterTheLimitLiveTest extends TestCase
{
    private ?int $worker = null;
    private string $directory;

    protected function setUp(): void
    {
        $this->directory = sys_get_temp_dir().'/after-the-limit-'.bin2hex(random_bytes(6));
        mkdir($this->directory);
    }

    protected function tearDown(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        array_map(unlink(...), glob($this->directory.'/*') ?: []);
        rmdir($this->directory);
    }

    /** @return iterable<string, array{bool, string, int, string}> Whether it runs in a process of its own, the late answer, how long the function works, and the result. */
    public static function lateAnswers(): iterable
    {
        foreach ([false, true] as $processes) {
            $where = $processes ? 'in a process of its own' : 'in the worker';
            yield "a heartbeat, {$where}" => [$processes, 'heartbeat', 1700, 'timed out'];
            yield "the start, {$where}" => [$processes, 'prepare', 0, 'timed out'];
        }
        yield 'a check while it runs' => [true, 'control', 5000, 'timed out'];
        yield 'no check before its result goes out' => [false, 'control', 1700, 'done'];
    }

    #[DataProvider('lateAnswers')]
    public function testTheTaskGoesOnAndNoStepRunsAgain(bool $processes, string $operation, int $milliseconds, string $result): void
    {
        $client = $this->client();
        $queue = 'after-the-limit-'.bin2hex(random_bytes(6));
        $this->startWorker($queue, $processes, $operation);
        $run = $client->startWorkflow('limited', $queue, $queue, [$milliseconds]);
        self::assertSame(['first', $result], $run->result(30));
        self::assertSame("first\n", file_get_contents($this->directory.'/ran'), 'The first step ran again.');
        self::assertSame('', (string) @file_get_contents($this->directory.'/failed'));
        $types = array_count_values(array_column($client->exportWorkflowHistory($queue, (string) $run->selectedRunId)['history_events'], 'type'));
        self::assertSame($result === 'done' ? 0 : 1, $types['ActivityTimedOut'] ?? 0);
    }

    /** The result goes out without a question before it, so the Server's refusal is the first the worker hears of the cancellation. */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testACancellationWhileItRunsReachesTheWorkflow(bool $inScope): void
    {
        $client = $this->client();
        $queue = 'refused-result-'.bin2hex(random_bytes(6));
        $this->startWorker($queue, false, 'none');
        $client->startWorkflow('cancelled', $queue, $queue, [$inScope]);
        for ($until = microtime(true) + 20; !file_exists($this->directory.'/ran'); usleep(20_000)) {
            self::assertLessThan($until, microtime(true), 'The function did not start.');
        }
        $client->cancelWorkflow($queue, 'enough');
        for ($until = microtime(true) + 20; !($run = $client->describeWorkflow($queue))->isTerminal; usleep(100_000)) {
            self::assertLessThan($until, microtime(true), 'The run did not end.');
        }
        self::assertSame('cancelled', $run->status);
        self::assertSame("effect\ncleanup\n", file_get_contents($this->directory.'/ran'));
        self::assertSame('', (string) @file_get_contents($this->directory.'/failed'));
        // The last one is from the cleanup.
        self::assertSame(['outcome', 'control', 'acknowledge-cancellation', 'outcome'], file($this->directory.'/requests', FILE_IGNORE_NEW_LINES));
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function lastMoments(): iterable
    {
        foreach ([false, true] as $processes) {
            foreach ([false, true] as $fails) {
                yield ($fails ? 'a failure' : 'a result').($processes ? ' in a process of its own' : ' in the worker') => [$processes, $fails];
            }
        }
    }

    /** The worker reports what the function did without asking first, and the Server takes that before it delivers the cancellation. */
    #[DataProvider('lastMoments')]
    public function testACancellationJustBeforeItReturnsDoesNotTakeItsOutcome(bool $processes, bool $fails): void
    {
        $client = $this->client();
        $queue = 'last-moment-'.bin2hex(random_bytes(6));
        $this->startWorker($queue, $processes, 'none');
        $client->startWorkflow('last-moment', $queue, $queue, [$fails]);
        for ($until = microtime(true) + 20; !file_exists($this->directory.'/ran'); usleep(5_000)) {
            self::assertLessThan($until, microtime(true), 'The function did not start.');
        }
        usleep(1_300_000); // The function has 0.2 seconds left. In a process of its own, the worker asked after one second, and asks again after two.
        $client->cancelWorkflow($queue, 'enough');
        for ($until = microtime(true) + 20; !($run = $client->describeWorkflow($queue))->isTerminal; usleep(100_000)) {
            self::assertLessThan($until, microtime(true), 'The run did not end.');
        }
        self::assertSame('cancelled', $run->status, (string) @file_get_contents($this->directory.'/failed'));
        self::assertSame("effect\n", file_get_contents($this->directory.'/ran'));
        $types = array_count_values(array_column($client->exportWorkflowHistory($queue, (string) $run->runId)['history_events'], 'type'));
        self::assertSame(1, $types[$fails ? 'ActivityFailed' : 'ActivityCompleted'] ?? 0);
    }

    /** The process that renews the task's lease can take long to start, for example on a busy machine. */
    public function testTheStartOfTheWorkersOwnProcessIsNotPartOfTheLimit(): void
    {
        $client = $this->client();
        $queue = 'slow-start-'.bin2hex(random_bytes(6));
        file_put_contents($this->directory.'/slow', '');
        $this->startWorker($queue, false, 'none');
        $run = $client->startWorkflow('short', $queue, $queue);
        self::assertSame('in time', $run->result(30));
        self::assertSame("effect\n", file_get_contents($this->directory.'/ran'));
    }

    private function client(): Client
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }

        return new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    private function startWorker(string $queue, bool $processes, string $operation): void
    {
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
            return;
        }
        try {
            $url = (string) getenv('DURABLE_WORKFLOW_RUNTIME_URL');
            $token = getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker';
            file_put_contents($this->directory.'/client.php', '<?php '.(file_exists($this->directory.'/slow') ? 'sleep(2); ' : '').'return new DurableWorkflow\Client('.var_export($url, true).', workerToken: '.var_export($token, true).');');
            $client = (new Client($url, workerToken: $token, transport: new LateAnswerTransport($this->directory.'/requests', $operation, ['prepare' => 2, 'control' => $processes ? 1.2 : 0.7, 'heartbeat' => 0.5][$operation] ?? 0)))
                ->withActivityLeaseBootstrap($this->directory.'/client.php');
            $worker = new Worker($client, $queue, activityProcesses: $processes,
                diagnosticListener: function (string $event, array $fields): void {
                    if ($event === 'worker.handler_failed' && $fields['handler_kind'] === 'workflow' && !$fields['exception'] instanceof WorkflowCancelled) {
                        file_put_contents($this->directory.'/failed', $fields['exception']->getMessage()."\n", FILE_APPEND);
                    }
                });
            $worker->registerWorkflow('limited', static function (WorkflowContext $context, int $milliseconds): array {
                $first = $context->localActivity('first');
                try {
                    return [$first, $context->localActivity('effect', [$milliseconds], ['start_to_close_timeout' => 2, 'cancellation_policy' => 'try_cancel'])];
                } catch (ActivityTimedOut) {
                    return [$first, 'timed out'];
                }
            });
            $worker->registerWorkflow('cancelled', static function (WorkflowContext $context, bool $inScope): mixed {
                $step = static fn (): mixed => $context->localActivity('noted', ['effect', 1500], ['cancellation_policy' => 'try_cancel']);
                try {
                    return $inScope ? $context->cancellationScope($step) : $step();
                } catch (WorkflowCancelled $cancelled) {
                    $context->cancellationShield(static fn (): mixed => $context->localActivity('noted', ['cleanup', 0], ['cancellation_policy' => 'try_cancel']));
                    throw $cancelled;
                }
            });
            $worker->registerWorkflow('short', static function (WorkflowContext $context): string {
                $context->localActivity('noted', ['effect', 300], ['start_to_close_timeout' => 1, 'retry_policy' => ['max_attempts' => 2]]);

                return 'in time';
            });
            $worker->registerWorkflow('last-moment', static function (WorkflowContext $context, bool $fails): void {
                try {
                    $context->localActivity('noted', ['effect', 1500, $fails]);
                } catch (ActivityFailed) {
                }
                $context->sleep(60);
            });
            $worker->registerActivity('noted', function (ActivityContext $context, string $name, int $milliseconds, bool $fails = false): void {
                file_put_contents($this->directory.'/ran', "{$name}\n", FILE_APPEND);
                usleep($milliseconds * 1000);
                if ($fails) {
                    throw new \RuntimeException('It failed by itself.');
                }
            });
            $worker->registerActivity('first', function (ActivityContext $context): string {
                file_put_contents($this->directory.'/ran', "first\n", FILE_APPEND);

                return 'first';
            });
            $worker->registerActivity('effect', static function (ActivityContext $context, int $milliseconds) use ($operation): string {
                for ($left = $milliseconds; $left > 0; $left -= 100) {
                    usleep(100_000);
                    if ($operation === 'heartbeat') {
                        $context->heartbeat();
                    }
                }

                return 'done';
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
