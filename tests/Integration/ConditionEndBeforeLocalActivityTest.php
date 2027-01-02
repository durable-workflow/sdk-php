<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A task ends a condition of a race or a group, and runs a local activity. Meanwhile the other member ends (durable-workflow/.github#1037). */
final class ConditionEndBeforeLocalActivityTest extends TestCase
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
        $this->id = 'ends-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'ends');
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

    /** @return iterable<string, array{string, string, int}> */
    public static function cases(): iterable
    {
        foreach (['race', 'time limit'] as $wait) {
            foreach (['local activity', 'side effect'] as $step) {
                yield "{$wait}, {$step}" => [$wait, $step, 100];
                yield "{$wait}, {$step}, no run stays cached" => [$wait, $step, 1];
            }
        }
    }

    #[DataProvider('cases')]
    public function testTheNextStepRunsOnce(string $wait, string $step, int $cached): void
    {
        $this->startWorker($cached, false);
        $this->startWorker(1, true); // The other one is busy with the step.
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $run = $client->startWorkflow('ends', $this->id, $this->id, [$wait, $step]);
        $deadline = microtime(true) + 20;
        while (!in_array('ConditionWaitOpened', array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false), 'event_type'), true)) {
            self::assertLessThan($deadline, microtime(true));
            usleep(100_000);
        }
        $client->signalWorkflow($this->id, 'go');

        self::assertSame('condition, charged', $run->result(40));
        self::assertSame("charged\n", file_get_contents($this->log));
    }

    /** In a group, the condition is true from the start, or a signal makes it true during the first local activity. The next one outlasts its time limit. */
    #[DataProvider('times')]
    public function testATrueConditionCountsAlthoughALocalActivityBesideItOutlastsItsLimit(bool $fromTheStart): void
    {
        $this->startWorker(100, false);
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $run = $client->startWorkflow('beside', $this->id, $this->id, [$fromTheStart]);
        if (!$fromTheStart) {
            $deadline = microtime(true) + 20;
            while (!str_contains((string) file_get_contents($this->log), 'short')) {
                self::assertLessThan($deadline, microtime(true));
                usleep(50_000);
            }
            $client->signalWorkflow($this->id, 'go');
        }

        self::assertTrue($run->result(40));
        self::assertSame($fromTheStart ? "ordinary\nlong\n" : "ordinary\nshort\nlong\n", file_get_contents($this->log));
        $types = array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, (string) $run->selectedRunId), false), 'event_type');
        if ($fromTheStart) {
            $starts = array_keys($types, 'ActivityStarted', true);
            self::assertLessThan(end($starts), array_search('ConditionWaitSatisfied', $types, true), implode(', ', $types));
        } // The workflow sees a signal with its next task. Until then, the Server keeps the time limit open.
        self::assertNotContains('TimerFired', $types);
    }

    /** @return iterable<string, array{bool}> */
    public static function times(): iterable
    {
        yield 'true from the start' => [true];
        yield 'true after the first local activity' => [false];
    }

    private function startWorker(int $cached, bool $forTheChild): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;

            return;
        }
        // The child or the time limit ends after about four seconds, while the step still runs.
        $charge = static function () use ($file): string {
            file_put_contents($file, "charged\n", FILE_APPEND);
            time_sleep_until(microtime(true) + 6);

            return 'charged';
        };
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $this->id.($forTheChild ? '-child' : ''), stickyCacheCapacity: $cached);
            $worker->registerWorkflow('ends', function (WorkflowContext $context, string $wait, string $step) use ($charge): string {
                $gone = static fn (): bool => $context->signals('go') !== [];
                $won = $wait === 'race'
                    ? $context->select(['condition' => $context->deferCondition($gone, 'go'), 'child' => $context->deferChildWorkflow('sleeper', [], ['queue' => $this->id.'-child'])])->key
                    : ($context->waitCondition($gone, 'go', 4) ? 'condition' : 'late');

                return "{$won}, ".($step === 'side effect' ? $context->sideEffect($charge) : $context->localActivity('charge'));
            });
            $worker->registerWorkflow('beside', static function (WorkflowContext $context, bool $fromTheStart): bool {
                $context->activity('step', ['ordinary', 0]);
                $short = $fromTheStart ? [] : [static fn (): mixed => $context->localActivity('step', ['short', 2])];

                return $context->all([
                    $context->deferCondition(static fn (): bool => $fromTheStart || $context->signals('go') !== [], 'true', 4),
                    ...$short,
                    static fn (): mixed => $context->localActivity('step', ['long', 6]),
                ])[0];
            });
            $worker->declareSignal('beside', 'go', static fn (): mixed => null);
            $worker->registerActivity('step', static function (ActivityContext $context, string $name, int $seconds) use ($file): void {
                file_put_contents($file, "{$name}\n", FILE_APPEND);
                time_sleep_until(microtime(true) + $seconds + 0.001);
            });
            $worker->registerWorkflow('sleeper', static fn (WorkflowContext $context): mixed => $context->sleep(4));
            $worker->declareSignal('ends', 'go', static fn (): mixed => null);
            $worker->registerActivity('charge', static fn (ActivityContext $context): string => $charge());
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
