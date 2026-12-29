<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** What a workflow does right before an error that nothing catches is in its history, also in the cleanup of a cancelled run. */
final class LastStepsBeforeAnErrorTest extends TestCase
{
    private const STEPS = ['memo' => 'MemoUpserted', 'search attribute' => 'SearchAttributesUpserted', 'side effect' => 'SideEffectRecorded',
        'version' => 'VersionMarkerRecorded', 'child' => 'ChildWorkflowScheduled', 'local activity and memo' => 'MemoUpserted'];

    public function testTheLastStepIsRecorded(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'last-steps-'.bin2hex(random_bytes(6));
        $worker = $this->startWorker($url, $queue);
        try {
            $runs = [];
            foreach ([false, true] as $cancel) {
                foreach (array_keys(self::STEPS) as $step) {
                    $runs[$step.($cancel ? ', cancelled' : '')] = [$id = $queue.'-'.count($runs), $cancel, self::STEPS[$step]];
                    $client->startWorkflow('ends', $id, $queue, [$step, $cancel]);
                }
            }
            sleep(3);
            foreach ($runs as [$id, $cancel]) {
                if ($cancel) {
                    $client->cancelWorkflow($id, 'test');
                }
            }
            $wrong = [];
            foreach ($runs as $name => [$id, $cancel, $event]) {
                $until = microtime(true) + 20;
                do {
                    usleep(200_000);
                    $run = $client->describeWorkflow($id);
                } while (!in_array($run->status, ['failed', 'cancelled', 'completed'], true) && microtime(true) < $until);
                $types = array_column($client->exportWorkflowHistory($id, (string) $run->runId)['history_events'], 'type');
                if ($run->status !== ($cancel ? 'cancelled' : 'failed') || !in_array($event, $types, true)) {
                    $wrong[$name] = $run->status.': '.implode(' ', $types);
                }
            }
            self::assertSame([], $wrong);
        } finally {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    private static function ends(WorkflowContext $context, string $step, bool $cancelled): void
    {
        $error = new \RuntimeException('the end');
        if ($cancelled) {
            try {
                $context->sleep(600);
            } catch (WorkflowCancelled $error) {
            }
        }
        $context->cancellationShield(static fn (): mixed => match ($step) {
            'memo' => $context->upsertMemo(['last' => 'step']),
            'search attribute' => $context->upsertSearchAttributes(['last' => 'step']),
            'side effect' => $context->sideEffect(static fn (): int => 1),
            'version' => $context->getVersion('last', 1, 1),
            'child' => $context->startChildWorkflow('ends', ['memo', false], ['parent_close_policy' => 'abandon']),
            'local activity and memo' => [$context->localActivity('quick'), $context->upsertMemo(['last' => 'step'])],
        });
        throw $error;
    }

    private function startWorker(string $url, string $queue): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, stickyCacheCapacity: 1);
            $worker->registerWorkflow('ends', self::ends(...));
            $worker->registerActivity('quick', static fn (ActivityContext $context): string => 'done');
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
