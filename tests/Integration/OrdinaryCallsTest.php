<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\SignalFailed;
use DurableWorkflow\Exception\UpdateStillPending;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Tests\Support\RecordingMetricsRecorder;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** What the client and the worker's metrics report about ordinary runs. DURABLE_WORKFLOW_SCOPES_URL names the Server. */
final class OrdinaryCallsTest extends TestCase
{
    public function testAnUpdateWaitsForItsWorkerAndARequestIdCountsOnce(): void
    {
        $client = $this->client();
        $id = 'php-calls-'.bin2hex(random_bytes(4));
        $handle = $client->startWorkflow('calls', $id, $id);
        $run = $handle->selectedRunId;
        // Each call runs a new worker for one task.
        $work = static function () use ($client, $id): void {
            $worker = new Worker($client, $id);
            $worker->declareSignal('calls', 'go', static function (string $when): void {
            });
            $worker->registerUpdate('calls', 'nothing', static fn (QueryContext $context): mixed => null);
            $worker->registerWorkflow('calls', static function (WorkflowContext $context) use ($worker): array {
                $worker->requestShutdown();
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');

                return $context->signals('go');
            });
            $worker->run(1);
        };
        $work(); // The run's first task tells the Server about the update.

        try {
            $client->updateWorkflow($id, 'nothing', waitTimeoutSeconds: 1, requestId: 'update');
            self::fail('No worker has answered the update.');
        } catch (UpdateStillPending $pending) {
            self::assertSame([$id, $run, 'update'], [$pending->workflowId, $pending->runId, $pending->requestId]);
        }
        $work();
        self::assertNull($client->updateOutcome($id, (string) $pending->updateId, waitTimeoutSeconds: 10));

        $first = $client->signalWorkflow($id, 'go', ['now'], requestId: 'signal');
        self::assertSame($first['command_id'], $client->signalWorkflow($id, 'go', ['now'], requestId: 'signal')['command_id']);
        try {
            $client->signalWorkflow($id, 'go', ['later'], requestId: 'signal');
            self::fail('The request ID belongs to another signal.');
        } catch (SignalFailed $conflict) {
            self::assertTrue($conflict->isRequestIdConflict());
            self::assertSame($first['command_id'], $conflict->retainedCommandId());
        }
        $work();

        self::assertSame([['now']], $handle->result(timeoutSeconds: 10));
        $counts = array_count_values(array_column(iterator_to_array($client->iterateWorkflowHistory($id, (string) $run), false), 'event_type'));
        self::assertSame([1, 1, 1], [$counts['UpdateAccepted'], $counts['UpdateCompleted'], $counts['SignalReceived']]);
    }

    public function testAnActivityKeepsItsIdAndEveryPageAndMetricArrives(): void
    {
        $pages = [];
        $client = $this->client(new ObservedTransport(after: static function (string $uri) use (&$pages): void {
            if (str_contains($uri, 'page_size=2')) {
                $pages[] = $uri;
            }
        }));
        $id = 'php-calls-'.bin2hex(random_bytes(4));
        $metrics = new RecordingMetricsRecorder();
        $worker = new Worker($this->client(), $id, metrics: $metrics);
        $attempts = [];
        $worker->registerActivity('second-time', static function (ActivityContext $context, string $text) use (&$attempts): void {
            $attempts[] = [$context->activityExecutionId, $context->activityAttemptId, $context->attemptNumber];
            if ($context->attemptNumber === 1) {
                throw new \RuntimeException('Once more.');
            }
        });
        $ended = 0;
        $worker->registerWorkflow($id, static function (WorkflowContext $context, int $bytes) use ($worker, &$ended): void {
            $step = static fn (): mixed => $context->deferActivity('second-time', [str_repeat('x', $bytes)],
                ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [0]]]);
            $context->all([$step(), $step(), $step()]);
            if (++$ended === 3) {
                $worker->requestShutdown();
            }
        });
        $runs = [];
        // The last run's three arguments together are larger than the Server's limit for one value.
        foreach (['a' => 1, 'b' => 1, 'c' => 800_000] as $name => $bytes) {
            $runs[$id.$name] = $client->startWorkflow($id, $id.$name, $id, [$bytes])->selectedRunId;
        }
        $worker->run(1);

        $executions = array_count_values(array_column($attempts, 0));
        self::assertSame(array_fill(0, 9, 2), array_values($executions));
        self::assertCount(18, array_unique(array_column($attempts, 1)));

        $listed = [];
        foreach ($client->iterateWorkflows(workflowType: $id, status: 'completed', pageSize: 2) as $run) {
            $listed[$run->workflowId] = $run->runId;
        }
        ksort($listed);
        self::assertSame($runs, $listed);
        self::assertCount(2, $pages);
        $history = $client->workflowHistory($id.'a', (string) $runs[$id.'a'], pageSize: 100)['events'];
        self::assertSame($history, iterator_to_array($client->iterateWorkflowHistory($id.'a', (string) $runs[$id.'a'], pageSize: 2), false));
        self::assertCount(2 + (int) ceil(count($history) / 2), $pages);

        foreach (['workflow' => 3, 'activity' => 18] as $kind => $least) {
            $of = static fn (string $name, array $tags): int => count(array_filter($metrics->events, static fn (array $event): bool =>
                $event['name'] === 'durable_workflow_worker_'.$name && $event['value'] >= 0
                && $event['tags'] == $tags + ['task_kind' => $kind, 'task_queue' => $id]));
            self::assertGreaterThanOrEqual($least, $of('tasks', ['outcome' => 'completed']) + $of('tasks', ['outcome' => 'failed']));
            self::assertGreaterThanOrEqual($least, $of('task_schedule_to_start_seconds', []));
        }
    }

    private function client(?ObservedTransport $transport = null): Client
    {
        $url = getenv('DURABLE_WORKFLOW_SCOPES_URL');
        if (!is_string($url) || $url === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_SCOPES_URL to run this connected check.');
        }

        return new Client($url, token: getenv('DURABLE_WORKFLOW_AUTH_TOKEN') ?: 'test-token', transport: $transport);
    }
}
