<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\UpdateFailed;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** The error of an update's handler reaches the caller. */
final class UpdateFailureTest extends TestCase
{
    public function testTheCallerGetsTheMessageOfTheHandlersError(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $id = 'update-failure-'.bin2hex(random_bytes(6));
        $client = self::client();
        $handle = $client->startWorkflow('order', $id, $id);
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            try {
                $worker = new Worker(self::client(), $id);
                $worker->registerWorkflow('order', static fn (WorkflowContext $context): mixed => $context->sleep(300));
                $worker->registerUpdate('order', 'refund', static fn (QueryContext $context): never => throw new \DomainException('The order has no payment.'));
                $worker->run();
            } finally {
                posix_kill((int) getmypid(), SIGKILL);
            }
        }
        try {
            for ($until = time() + 60; $client->describeWorkflow($id)->status !== 'waiting' && time() < $until;) {
                usleep(100_000);
            }
            $handle->update('refund', waitTimeoutSeconds: 30);
            self::fail('The update has no answer.');
        } catch (UpdateFailed $failure) {
            self::assertSame('The order has no payment.', $failure->getMessage());
        } finally {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
    }

    private static function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client',
            workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker');
    }
}
