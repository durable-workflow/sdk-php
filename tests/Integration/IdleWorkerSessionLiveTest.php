<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkerSessionOptions;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A worker keeps its session while none of the session's activities runs, whatever else it does, so the next one runs on the same worker. */
final class IdleWorkerSessionLiveTest extends TestCase
{
    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
    }

    #[TestWith(['timer', 1, false])]
    #[TestWith(['timer', 3, false])]
    #[TestWith(['timer', 3, true])]
    #[TestWith(['activity', 1, false])]
    #[TestWith(['localActivity', 1, false])]
    #[TestWith(['retry', 2, false])]
    #[TestWith(['continueAsNew', 2, false])]
    public function testTheSessionOutlivesAPauseLongerThanItsLease(string $pause, int $workers, bool $reacquire): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $queue = 'idle-session-'.bin2hex(random_bytes(6));
        for ($i = 0; $i < $workers; ++$i) {
            $this->startWorker($url, $queue);
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        [$first, $second] = $client->startWorkflow('series', $queue, $queue, [$queue, $pause, $reacquire])->result(40);
        self::assertSame($first, $second, 'The second activity ran on another worker.');

        if ($pause !== 'timer' || $workers > 1) {
            return;
        }
        // The workflow ended without closing the session, so its place is free once the lease is over.
        sleep(7);
        $session = json_decode((string) file_get_contents($url.'/api/worker-sessions/'.$queue, context: stream_context_create(['http' => [
            'header' => ['Authorization: Bearer '.(getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client'), 'X-Namespace: default',
                'X-Durable-Workflow-Control-Plane-Version: 2']]])), true, 32, JSON_THROW_ON_ERROR);
        self::assertSame('lease_expired', ($session['session'] ?? $session)['failure_reason'], json_encode($session, JSON_THROW_ON_ERROR));
    }

    private function startWorker(string $url, string $queue): void
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
            $worker->registerWorkflow('series', static function (WorkflowContext $context, string $id, string $pause, bool $reacquire, ?int $first = null): array {
                $session = ['worker_session' => (new WorkerSessionOptions($id, leaseSeconds: 5, allowReacquireAfterFailure: $reacquire))->toWire()];
                $continued = $first !== null;
                $first ??= $context->activity('worker', [], $session);
                if ($pause === 'continueAsNew' && !$continued) {
                    $context->continueAsNew([$id, $pause, $reacquire, $first]);
                }
                match ($pause) {
                    'timer', 'continueAsNew' => $context->sleep(8),
                    'retry' => null,
                    'activity' => $context->activity('work', [8]),
                    'localActivity' => $context->localActivity('work', [8]),
                };

                return [$first, $context->activity($pause === 'retry' ? 'fails once' : 'worker', [],
                    $session + ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [8]]])];
            });
            $worker->registerActivity('worker', static fn (ActivityContext $context): int => (int) getmypid());
            $worker->registerActivity('fails once', static fn (ActivityContext $context): int => $context->attemptNumber === 1
                ? throw new \RuntimeException('Not yet.') : (int) getmypid());
            $worker->registerActivity('work', static function (ActivityContext $context, int $seconds): void {
                for ($until = microtime(true) + $seconds; microtime(true) < $until;) {
                    usleep(100_000);
                }
            });
            $worker->run();
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
