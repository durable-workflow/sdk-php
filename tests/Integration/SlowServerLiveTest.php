<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * Each answer of the Server takes 1.5 seconds. When a function returned decides whether it was in time, and not when the worker
 * gets the answer to something else. If one that returned in time counted as timed out, it would run again.
 */
final class SlowServerLiveTest extends TestCase
{
    private string $directory = '';
    /** @var resource|null */
    private $relay = null;
    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
        if (is_resource($this->relay)) {
            posix_kill(-proc_get_status($this->relay)['pid'], SIGKILL);
            proc_close($this->relay);
        }
        if ($this->directory !== '') {
            array_map(unlink(...), glob($this->directory.'/*') ?: []);
            rmdir($this->directory);
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testALateAnswerNeitherTakesAResultNorALimitFromAnActivity(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->directory = sys_get_temp_dir().'/dw-slow-'.bin2hex(random_bytes(6));
        mkdir($this->directory);
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'slow-'.bin2hex(random_bytes(6));
        $slow = $this->startRelay($url);
        $runs = [];
        foreach (['alone', 'policy', 'group', 'scope', 'remote'] as $form) {
            foreach ([false, true] as $heartbeat) {
                // Only for a local activity that runs alone does the worker count the limit. For all others, the time until the worker
                // hears that the attempt has started is part of it.
                foreach ([[$form === 'alone' ? 3 : 5, 2400], [2, 6000]] as [$limit, $milliseconds]) {
                    $case = $form.($heartbeat ? ' with a heartbeat' : '').", {$milliseconds} ms of {$limit} s";
                    $id = $queue.'-'.count($runs);
                    $this->startWorker($slow, $id, $processes);
                    $runs[$case] = $client->startWorkflow('limited', $id, $id, [$form, $limit, $milliseconds, $heartbeat]);
                }
            }
        }
        foreach ($runs as $case => $run) {
            $late = str_contains($case, '6000 ms');
            self::assertSame($late ? 'timed out' : 'done', $run->result(90), $case);
            $attempts = glob($this->directory.'/'.$run->workflowId.'.*') ?: [];
            self::assertCount(1, $attempts, $case);
            $events = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
            if ($late && $processes) {
                self::assertLessThan(3, (float) file_get_contents($attempts[0]), $case.': it was stopped at its limit, and not when an answer came.');
            }
            foreach ($late ? [] : $events as $event) {
                if ($event['type'] === 'ActivityCompleted') {
                    $recorded = (float) (new \DateTimeImmutable($event['recorded_at']))->format('U.u');
                    self::assertLessThan(0.5, $recorded - (float) explode(' ', (string) file_get_contents($attempts[0]))[1], $case.': its result waited for an answer.');
                }
            }
            $types = array_count_values(array_column($events, 'type'));
            self::assertSame(1, $types['ActivityStarted'] ?? 0, $case);
            self::assertSame($late ? 1 : 0, $types['ActivityTimedOut'] ?? 0, $case);
            self::assertArrayNotHasKey('WorkflowTaskFailed', $types, $case);
        }
    }

    /** The worker gives up its first request to start an activity after 3 seconds. The Server has recorded the start by then. */
    public function testEachStepRunsOnceWhenEachAnswerTakesFourSeconds(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->directory = sys_get_temp_dir().'/dw-slow-'.bin2hex(random_bytes(6));
        mkdir($this->directory);
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'slow-'.bin2hex(random_bytes(6));
        $relay = $this->startRelay($url, ['LATE_ANSWERS_MICROSECONDS' => '4000000']);
        $runs = [];
        foreach (['two remote' => 2, 'alone' => 1, 'two policies' => 2, 'two in a group' => 2, 'scope' => 1, 'cancelled scope' => 1, 'cancelled scope, remote' => 1] as $form => $calls) {
            $id = $queue.'-'.count($runs);
            $this->startWorker($relay, $id, false);
            $runs[$form] = [$client->startWorkflow('limited', $id, $id, [$form, 50, 500, false]), $calls];
        }
        foreach ($runs as $form => [$run, $calls]) {
            self::assertSame('done', $run->result(120), $form);
            self::assertCount($calls, glob($this->directory.'/'.$run->workflowId.'.*') ?: [], $form);
            $types = array_count_values(array_column($client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'], 'type'));
            self::assertSame($calls, $types['ActivityStarted'] ?? 0, $form);
            self::assertArrayNotHasKey('WorkflowTaskFailed', $types, $form);
        }
    }

    /** Each request about a task gets no answer, 500, 503 or 429 for 3 seconds. The reasons in these say nothing about the request. */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testAnOutageTakesNoResultAndRunsNoFunctionAgain(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->directory = sys_get_temp_dir().'/dw-outage-'.bin2hex(random_bytes(6));
        mkdir($this->directory);
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'outage-'.bin2hex(random_bytes(6));
        $relay = $this->startRelay($url, ['NO_ANSWERS_SECONDS' => '3', 'NO_ANSWERS_STATE' => $this->directory]);
        $runs = [];
        foreach (['alone', 'policy', 'group', 'scope', 'remote'] as $form) {
            foreach (['done', 'failed'] as $end) {
                $id = $queue.'-'.count($runs);
                $this->startWorker($relay, $id, $processes);
                $runs[$form.', '.$end] = $client->startWorkflow('limited', $id, $id, [$form, 50, $end === 'done' ? 1500 : -1500, true]);
            }
        }
        foreach ($runs as $case => $run) {
            self::assertSame(explode(', ', $case)[1], $run->result(90), $case);
            self::assertCount(1, glob($this->directory.'/'.$run->workflowId.'.*') ?: [], $case);
            $types = array_count_values(array_column($client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'], 'type'));
            self::assertSame(1, $types['ActivityStarted'] ?? 0, $case);
            self::assertArrayNotHasKey('ActivityTimedOut', $types, $case);
            self::assertArrayNotHasKey('WorkflowTaskFailed', $types, $case);
        }
        self::assertNotEmpty(glob($this->directory.'/complete-*'));
    }

    /** @param array<string, string> $faults */
    private function startRelay(string $url, array $faults = ['LATE_ANSWERS_MICROSECONDS' => '1500000']): string
    {
        $port = random_int(20000, 29999);
        $relay = proc_open(['setsid', PHP_BINARY, '-S', '127.0.0.1:'.$port, dirname(__DIR__).'/Support/late-answers.php'],
            [1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']], $pipes, null,
            ['PHP_CLI_SERVER_WORKERS' => '90', 'LATE_ANSWERS_FROM' => $url] + $faults + getenv());
        self::assertIsResource($relay);
        $this->relay = $relay;
        for ($wait = 0; $wait < 100 && ($socket = @fsockopen('127.0.0.1', $port)) === false; ++$wait) {
            usleep(50000);
        }
        self::assertIsResource($socket ?? false);
        fclose($socket);

        return 'http://127.0.0.1:'.$port;
    }

    private function startWorker(string $url, string $queue, bool $processes): void
    {
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;

            return;
        }
        try {
            $file = $this->directory.'/'.$queue;
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $processes);
            $worker->registerWorkflow('limited', static function (WorkflowContext $context, string $form, int $limit, int $milliseconds, bool $heartbeat): mixed {
                $options = ['start_to_close_timeout' => $limit];
                $call = static fn (array $more = []): mixed => $context->localActivity('effect', [$milliseconds, $heartbeat], $options + $more);
                $remote = static fn (): mixed => $context->activity('effect', [$milliseconds, $heartbeat], $options + ['retry_policy' => ['max_attempts' => 1]]);
                if (str_starts_with($form, 'cancelled scope')) {
                    try {
                        $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                            $scope->cancel('enough');
                            $context->sleep(600);
                        });
                    } catch (WorkflowCancelled) {
                        return $form === 'cancelled scope' ? $call() : $remote();
                    }
                }
                try {
                    return match ($form) {
                        'alone' => $call(),
                        'policy' => $call(['cancellation_policy' => 'try_cancel']),
                        'two policies' => [$call(['cancellation_policy' => 'try_cancel']), $call(['cancellation_policy' => 'try_cancel'])][1],
                        'two in a group' => $context->all([static fn (): mixed => $call(), static fn (): mixed => $call()])[1],
                        'group' => $context->all([static fn (): mixed => $call()])[0],
                        'scope' => $context->cancellationScope(static fn (): mixed => $call()),
                        'remote' => $remote(),
                        'two remote' => $context->all([$remote, $remote])[1],
                    };
                } catch (ActivityTimedOut) {
                    return 'timed out';
                } catch (ActivityFailed) {
                    return 'failed';
                }
            });
            $worker->registerActivity('effect', static function (ActivityContext $context, int $milliseconds, bool $heartbeat) use ($file): string {
                $file .= '.'.bin2hex(random_bytes(4)); // One for each attempt. It says how long the function has run, and until when.
                for ($began = microtime(true); ($ran = microtime(true) - $began) < abs($milliseconds) / 1000; usleep(20000)) {
                    file_put_contents($file, $ran.' '.microtime(true));
                    if ($heartbeat && $ran > 0.9) {
                        $heartbeat = false;
                        $context->heartbeat(['ran' => $ran]);
                    }
                }
                file_put_contents($file, $ran.' '.microtime(true));

                return $milliseconds < 0 ? throw new \RuntimeException('It failed.') : 'done';
            });
            $worker->run(2);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
