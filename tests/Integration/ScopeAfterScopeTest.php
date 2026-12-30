<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** Two scopes are cancelled one after the other. The cancellation of each can arrive at every kind of step. */
final class ScopeAfterScopeTest extends TestCase
{
    private const STEPS = ['activity', 'local activity', 'timer', 'condition', 'child', 'group', 'race', 'started child'];
    private const CLEANUPS = ['activity', 'local activity', 'local group'];

    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    public function testEveryStepAfterEveryStep(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $queue = 'after-'.bin2hex(random_bytes(6));
        for ($process = 0; $process < 4; ++$process) {
            $this->startWorker($url, $queue);
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $runs = $expected = $toCancel = [];
        foreach (self::STEPS as $i => $first) {
            foreach (self::STEPS as $j => $second) {
                $cleanup = self::CLEANUPS[($i + $j) % 3];
                foreach (['the workflow', 'the run'] as $by) {
                    $id = $queue.'-'.count($runs);
                    $client->startWorkflow('after', $id, $queue, [$first, $second, $cleanup, $by]);
                    $runs[$name = "{$first}, then {$second}, cleanup {$cleanup}, {$by} is cancelled"] = $id;
                    $expected[$name] = $by === 'the run' ? ['cancelled', 'cancelled'] : ['completed', 'completed'];
                    if ($by === 'the run') {
                        $toCancel[] = $id;
                    }
                }
            }
        }
        foreach ($toCancel as $id) {
            $deadline = microtime(true) + 60;
            while (!in_array('TimerScheduled', array_column(iterator_to_array($client->iterateWorkflowHistory($id, (string) $client->describeWorkflow($id)->runId), false), 'event_type'), true)) {
                self::assertLessThan($deadline, microtime(true));
                usleep(100_000);
            }
            $client->cancelWorkflow($id, 'stop', cleanupTimeoutSeconds: 600);
        }
        $until = microtime(true) + 240;
        $seen = [];
        while (count($seen) < count($runs) && microtime(true) < $until) {
            foreach (array_diff_key($runs, $seen) as $name => $id) {
                $run = $client->describeWorkflow($id);
                if (in_array($run->status, ['completed', 'failed', 'cancelled'], true)) {
                    $export = $client->exportPortableWorkflowHistory($id, (string) $run->runId);
                    $seen[$name] = [$run->status, self::replay($export)];
                }
            }
            usleep(500_000);
        }
        foreach (array_diff_key($runs, $seen) as $name => $id) {
            $seen[$name] = ['stands still', ''];
        }
        ksort($seen);
        ksort($expected);
        self::assertSame($expected, $seen);
    }

    /** How the exported history ends in a replay test. */
    private static function replay(string $export): string
    {
        try {
            $result = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(self::workflow(...), $export, 'queue');
        } catch (WorkflowCancelled) {
            return 'cancelled';
        } catch (\Throwable $error) {
            return $error->getMessage();
        }
        $last = $result->commands[array_key_last($result->commands) ?? 0]['type'] ?? null;

        return $last === 'complete_workflow' ? 'completed' : json_encode([$last, $result->terminalFailure?->getMessage()], JSON_THROW_ON_ERROR);
    }

    public static function workflow(WorkflowContext $context, string $first, string $second, string $cleanup, string $by): string
    {
        $scopes = static function () use ($context, $first, $second, $cleanup): void {
            foreach (['first' => $first, 'second' => $second] as $name => $step) {
                try {
                    $context->cancellationScope(static function (CancellationScope $scope) use ($context, $name, $step, $cleanup): void {
                        $handle = $step === 'started child' ? $context->startChildWorkflow('sleeper') : null;
                        $scope->cancel('enough');
                        try {
                            self::step($context, $step, 'lost');
                            $handle?->await();
                        } catch (WorkflowCancelled $cancelled) {
                            $context->cancellationShield(static fn () => self::step($context, $cleanup, "{$name} cleanup"));
                            throw $cancelled;
                        }
                        throw new \LogicException("The cancellation of the {$name} scope didn't arrive.");
                    });
                } catch (WorkflowCancelled) {
                }
            }
            $context->localActivity('mark', ['last']);
        };
        if ($by === 'the workflow') {
            $scopes();

            return 'done';
        }
        try {
            $context->sleep(600);
        } catch (WorkflowCancelled $cancelled) {
            $scopes();
            throw $cancelled;
        }

        return 'never';
    }

    private static function step(WorkflowContext $context, string $step, string $mark): void
    {
        match ($step) {
            'activity' => $context->activity('mark', [$mark]),
            'local activity' => $context->localActivity('mark', [$mark]),
            'timer' => $context->sleep(600),
            'condition' => $context->waitCondition(static fn (): bool => false, $mark),
            'child' => $context->childWorkflow('sleeper'),
            'group' => $context->all([$context->deferActivity('mark', [$mark]), $context->deferTimer(600)]),
            'local group' => $context->all([static fn (): mixed => $context->localActivity('mark', [$mark]), static fn (): mixed => $context->localActivity('mark', [$mark.' too'])]),
            'race' => $context->select([$context->deferTimer(600), $context->deferCondition(static fn (): bool => false, $mark)]),
            'started child' => null,
        };
    }

    private function startWorker(string $url, string $queue): void
    {
        $process = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $process);
        if ($process !== 0) {
            $this->workers[] = $process;

            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                activityProcesses: true, enablePreparedLocalActivities: true);
            $worker->registerWorkflow('after', self::workflow(...));
            $worker->registerWorkflow('sleeper', static fn (WorkflowContext $context): mixed => $context->sleep(600));
            $worker->registerActivity('mark', static fn (ActivityContext $context, string $name): string => $name);
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
