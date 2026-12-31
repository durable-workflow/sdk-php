<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** While a scope's cancellation waits for a step to stop, an update that cancels another scope stays open, and no task fails (sdk-php#944). */
final class OpenUpdateBesideADeliveryTest extends TestCase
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
        $this->id = 'open-update-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'update');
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

    /** @return iterable<string, array{string, bool}> */
    public static function steps(): iterable
    {
        yield 'a child of the same worker' => ['child', false];
        yield 'an activity' => ['activity', false];
        yield 'a child, and another worker delivers' => ['child', true];
    }

    #[DataProvider('steps')]
    public function testItIsAnsweredAfterTheDelivery(string $step, bool $replaced): void
    {
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $worker = $this->startWorker($this->id);
        $this->startWorker("{$this->id}-steps");
        $run = $client->startWorkflow('stopping', $this->id, $this->id, [$step, "{$this->id}-steps"]);
        $events = fn (): array => $client->workflowHistory($this->id, $run->selectedRunId, 500)['events'];
        $this->until(static fn (): bool => in_array('CancellationScopeDeliveryPrepared', array_column($events(), 'event_type'), true));
        $outer = array_values(array_filter($events(), static fn (array $event): bool => $event['event_type'] === 'CancellationScopeOpened'))[0]['payload']['scope_id'];
        $client->updateWorkflow($this->id, 'stop', [$outer], 'accepted', 5);
        self::assertSame('pong', $run->update('ping', []));
        self::assertNotContains('CancellationScopeDelivered', array_column($events(), 'event_type'), 'The step still stops.');
        if ($replaced) {
            posix_kill($worker, SIGKILL);
            $this->startWorker($this->id);
        }

        self::assertSame(['inner', 'outer'], $run->result(90), $this->log());
        self::assertStringNotContainsString('failed', $this->log());
        $names = array_map(static fn (array $event): string => $event['event_type'].(isset($event['payload']['update_name']) ? ':'.$event['payload']['update_name'] : ''), $events());
        $order = array_values(array_intersect($names, ['UpdateCompleted:ping', 'CancellationScopeDelivered', 'ScopeCancellationRequested', 'UpdateCompleted:stop']));
        self::assertSame(['ScopeCancellationRequested', 'UpdateCompleted:ping', 'CancellationScopeDelivered', 'ScopeCancellationRequested', 'UpdateCompleted:stop',
            'CancellationScopeDelivered'], $order, implode(',', $names));
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $look): void
    {
        $deadline = microtime(true) + 40;
        while (!$look()) {
            self::assertLessThan($deadline, microtime(true), $this->log());
            usleep(50_000);
        }
    }

    private function startWorker(string $queue): int
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            return $this->workers[] = $worker;
        }
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                diagnosticListener: static fn (string $event, array $details): mixed => str_ends_with($event, 'failed') || str_ends_with($event, 'aborted')
                    ? file_put_contents($file, "failed: {$event} ".json_encode($details, JSON_PARTIAL_OUTPUT_ON_ERROR)."\n", FILE_APPEND) : null);
            if ($queue !== $this->id) {
                $worker->registerActivity('slow', static function (ActivityContext $context): void {
                    try {
                        while (true) {
                            usleep(200_000);
                            $context->heartbeat([]);
                        }
                    } finally {
                        time_sleep_until(microtime(true) + 6);
                    }
                });
            } else {
                $worker->registerWorkflow('slow', static function (WorkflowContext $context): void {
                    try {
                        $context->sleep(600);
                    } catch (WorkflowCancelled) {
                        $context->sleep(6);
                    }
                });
                $worker->registerWorkflow('stopping', static function (WorkflowContext $context, string $step, string $queue): array {
                    $said = [];
                    try {
                        $context->cancellationScope(static function () use ($context, $step, $queue, &$said): void {
                            try {
                                $context->cancellationScope(static function (CancellationScope $inner) use ($context, $step, $queue): void {
                                    $slow = $context->select([
                                        'slow' => $step === 'child' ? $context->deferChildWorkflow('slow', [], ['cancellation_policy' => 'wait_cancellation_completed'])
                                            : $context->deferActivity('slow', [], ['queue' => $queue, 'cancellation_policy' => 'wait_cancellation_completed', 'start_to_close_timeout' => 300]),
                                        'began' => $context->deferTimer(2),
                                    ])->handles['slow'];
                                    $inner->cancel('enough');
                                    $slow->await();
                                });
                            } catch (WorkflowCancelled) {
                                $said[] = 'inner';
                            }
                            $context->sleep(600);
                        });
                    } catch (WorkflowCancelled) {
                        $said[] = 'outer';
                    }

                    return $said;
                });
                $worker->registerUpdate('stopping', 'stop', static fn (QueryContext $context, string $scopeId): mixed => $context->requestScopeCancellation($scopeId, 'stop'));
                $worker->registerUpdate('stopping', 'ping', static fn (QueryContext $context): string => 'pong');
            }
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
