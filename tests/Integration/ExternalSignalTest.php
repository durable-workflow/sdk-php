<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** A workflow signals another one: the arguments arrive as they were sent, once, and the sender learns which run got them. */
final class ExternalSignalTest extends TestCase
{
    private int $worker = 0;

    protected function tearDown(): void
    {
        if ($this->worker > 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    public function testASignalToAnotherWorkflowArrives(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $id = 'external-signal-'.bin2hex(random_bytes(6));
        $sent = ['Ada', 3, ['amount' => 5.0, 'tags' => ['new', null]]];
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker === 0) {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $id);
            $worker->registerWorkflow('external-signal.sender', static function (WorkflowContext $context, string $target) use ($sent): array {
                $result = $context->signalExternalWorkflow($target, 'approve', $sent);
                $context->sleep(1);

                return [$result->outcome->value, $result->targetRunId];
            });
            $worker->registerWorkflow('external-signal.target', static function (WorkflowContext $context): array {
                $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], 'approved');
                $context->sleep(2);

                return $context->signals('approve');
            });
            $worker->declareSignal('external-signal.target', 'approve');
            $worker->run(1);
            exit(0);
        }

        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $target = $client->startWorkflow('external-signal.target', $id.'-target', $id);
        $sender = $client->startWorkflow('external-signal.sender', $id.'-sender', $id, [$target->workflowId]);

        self::assertSame(['delivered', $target->selectedRunId], $sender->result(30, 0.2));
        self::assertSame([$sent], $target->result(30, 0.2));
    }
}
