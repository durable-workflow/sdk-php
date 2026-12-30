<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use GuzzleHttp\Psr7\HttpFactory;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\StreamFactoryInterface;
use Psr\Http\Message\StreamInterface;
use Psr\Log\AbstractLogger;

/**
 * A scope is cancelled after a scope inside it had its own cancellation (sdk-php#912). If the run cancels it, the run's cancellation arrives
 * with the outer one's, so nothing interrupts the next step (durable-workflow/.github#904).
 */
final class NestedScopeCancellationTest extends TestCase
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
        $this->id = 'cleanup-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'cleanup');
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

    /** @return iterable<string, array{string, string}> */
    public static function cases(): iterable
    {
        foreach (['update', 'workflow', 'run'] as $by) {
            foreach (['timer', 'activity', 'inner cleanup', 'inner condition'] as $waits) {
                yield "cancelled by the {$by}, waiting for: {$waits}" => [$by, $waits];
            }
        }
    }

    #[DataProvider('cases')]
    public function testEachScopeKeepsTheCancellationThatReachedItFirst(string $by, string $waits): void
    {
        $client = $this->client();
        $this->startWorker();
        $client->startWorkflow('nested', $this->id, $this->id, [$by, $waits]);
        if ($by !== 'workflow') {
            $timers = match ($waits) {
                'activity' => ['ActivityScheduled', 1],
                'inner condition' => ['TimerScheduled', 1],
                default => ['TimerScheduled', 2],
            };
            $this->until(fn (): bool => count(array_keys($this->events($client), $timers[0], true)) >= $timers[1]);
        }
        if ($by === 'update') {
            $client->updateWorkflow($this->id, 'stop', [$this->outerScope($client)], 'completed', 30);
        } elseif ($by === 'run') {
            $client->cancelWorkflow($this->id);
        }

        $this->until(fn (): bool => str_contains($this->log(), 'report: '), 60);
        preg_match('/^report: (.*)$/m', $this->log(), $report);
        self::assertSame([
            'inner: inner',
            ...($waits === 'inner cleanup' ? ['inner cleaned up'] : []),
            'outer: outer', 'outer cleaned up',
            'went on',
        ], json_decode($report[1], true), $this->log());
        self::assertStringNotContainsString('worker.handler_failed', $this->log());
    }

    /** @return iterable<string, array{string, string}> */
    public static function stoppingActivities(): iterable
    {
        foreach (['workflow', 'run', 'update'] as $by) {
            foreach (['slow to stop', 'never stops'] as $activity) {
                yield "the {$by} cancels the outer one, the activity is: {$activity}" => [$by, $activity];
            }
        }
    }

    /** The inner scope waits for an activity to stop when the outer one is cancelled. A second worker takes over between the two deliveries. */
    #[DataProvider('stoppingActivities')]
    public function testTheInnerCancellationArrivesFirst(string $by, string $activity): void
    {
        $client = $this->client();
        $this->startWorker(queue: "{$this->id}-slow");
        $this->startWorker(queue: "{$this->id}-after");
        $this->startWorker(dies: true);
        $client->startWorkflow('stopping', $this->id, $this->id, [$by, $activity]);
        $this->until(fn (): bool => in_array('CancellationScopeDeliveryPrepared', $this->events($client), true));
        if ($by === 'run') {
            $client->cancelWorkflow($this->id);
        }
        if ($by === 'update') {
            // sdk-php#914: its answer has to wait for the inner scope's cancellation.
            $client->updateWorkflow($this->id, 'stop', [$this->outerScope($client)], 'accepted', 10);
        }
        if ($activity === 'never stops' && !$this->acceptsALateDelivery()) {
            time_sleep_until(microtime(true) + 6);
            self::assertNotContains('CancellationScopeDelivered', $this->events($client), 'The run stands still.');

            return;
        }
        $this->until(fn (): bool => str_contains($this->log(), 'about to deliver the second'), 60);
        self::assertCount(1, array_keys($this->events($client), 'CancellationScopeDelivered', true), $this->log());
        $this->startWorker();
        $this->until(fn (): bool => str_contains($this->log(), 'report: '), 60);
        preg_match('/^report: (.*)$/m', $this->log(), $report);
        self::assertSame(['inner: inner', 'inner cleaned up', 'outer: outer', 'outer cleaned up', 'went on'],
            json_decode($report[1], true), $this->log());
        if ($by === 'update') {
            self::assertSame(['CancellationScopeDelivered', 'UpdateCompleted', 'CancellationScopeDelivered'], array_values(array_filter($this->events($client),
                static fn (string $type): bool => in_array($type, ['CancellationScopeDelivered', 'UpdateCompleted'], true))));
            self::assertStringNotContainsString('update_not_answered', $this->log(), 'The task keeps the answer that it owes.');
        }

        $requests = array_column(array_filter($this->history($client), static fn (array $event): bool => $event['event_type'] === 'CancellationScopeRequested'), 'payload');
        $deliveries = array_column(array_filter($this->history($client), static fn (array $event): bool => $event['event_type'] === 'CancellationScopeDelivered'), 'payload');
        self::assertCount(2, $requests);
        self::assertSame(array_column($requests, 'request_id'), array_column($deliveries, 'request_id'), 'Each delivery has the identity of its own request.');
        self::assertSame(array_column($requests, 'scope_id'), array_column($deliveries, 'scope_id'));
    }

    private function outerScope(Client $client): string
    {
        return array_values(array_filter($this->history($client),
            static fn (array $event): bool => $event['event_type'] === 'CancellationScopeOpened'))[0]['payload']['scope_id'];
    }

    private static function stopping(WorkflowContext $context, string $by, string $activity): void
    {
        $seen = [];
        $names = [];
        $see = static function (string $where, WorkflowCancelled $cancelled) use (&$names, &$seen): void {
            $seen[] = $where.': '.($names[$cancelled->context?->scopeId] ?? 'unknown');
        };
        $after = static fn (string $what): string => $context->activity('after', [$what], ['queue' => $context->workflowId.'-after']);
        $cleanUp = static fn (string $what): string => $context->cancellationShield(static fn (): string => $after($what));
        try {
            $context->cancellationScope(static function (CancellationScope $outer) use ($context, $by, $activity, $see, $cleanUp, &$names, &$seen): void {
                $names[$outer->id] = 'outer';
                $context->cancellationScope(static function (CancellationScope $inner) use ($context, $by, $activity, $see, $cleanUp, $outer, &$names, &$seen): void {
                    $names[$inner->id] = 'inner';
                    $running = $context->select([
                        'running' => $context->deferActivity($activity, [], ['queue' => $context->workflowId.'-slow',
                            'cancellation_policy' => 'wait_cancellation_completed', 'start_to_close_timeout' => 300]),
                        'began' => $context->deferTimer(3),
                    ])->handles['running'];
                    $inner->cancel('not needed', $activity === 'never stops' ? 4 : 30);
                    if ($by === 'workflow') {
                        $outer->cancel('enough');
                    }
                    try {
                        $running->await();
                    } catch (WorkflowCancelled $cancelled) {
                        $see('inner', $cancelled);
                        $seen[] = $cleanUp('inner cleaned up');
                    }
                });
                $context->sleep(600);
            });
        } catch (WorkflowCancelled $cancelled) {
            $see('outer', $cancelled);
            $seen[] = $cleanUp('outer cleaned up');
        }
        try {
            $seen[] = $after('went on');
        } catch (WorkflowCancelled) {
            $seen[] = 'run';
            $seen[] = $cleanUp('went on');
        }
        $context->cancellationShield(static fn () => $context->activity('report', [$seen], ['queue' => $context->workflowId.'-after']));
    }

    private static function workflow(WorkflowContext $context, string $by, string $waits): void
    {
        $seen = [];
        $names = [];
        $name = static function (WorkflowCancelled $cancelled) use (&$names): string {
            return $names[$cancelled->context?->scopeId] ?? 'unknown';
        };
        try {
            $context->cancellationScope(static function (CancellationScope $outer) use ($context, $by, $waits, $name, &$names, &$seen): void {
                $names[$outer->id] = 'outer';
                $context->cancellationScope(static function (CancellationScope $inner) use ($context, $by, $waits, $name, $outer, &$names, &$seen): void {
                    $names[$inner->id] = 'inner';
                    $inner->cancel('not needed');
                    try {
                        // The outer delivery repeats the Server's receipt for a wait that the inner one cancelled.
                        match ($waits) {
                            'inner condition' => $context->waitCondition(static fn (): bool => false, 'never'),
                            default => $context->sleep(600),
                        };
                    } catch (WorkflowCancelled $cancelled) {
                        $seen[] = 'inner: '.$name($cancelled);
                        if ($waits === 'inner cleanup') {
                            $context->cancellationShield(static function () use ($context, $by, $outer): void {
                                if ($by === 'workflow') {
                                    $outer->cancel('enough');
                                }
                                $context->sleep(3);
                            });
                            $seen[] = $context->cancellationShield(static fn (): string => $context->activity('after', ['inner cleaned up']));
                        }
                    }
                });
                if ($by === 'workflow' && $waits !== 'inner cleanup') {
                    $outer->cancel('enough');
                }
                $waits === 'activity' ? $context->activity('never', [], ['queue' => 'nobody']) : $context->sleep(600);
            });
        } catch (WorkflowCancelled $cancelled) {
            $seen[] = 'outer: '.$name($cancelled);
            $seen[] = $context->cancellationShield(static fn (): string => $context->activity('after', ['outer cleaned up']));
        }
        try {
            $seen[] = $context->activity('after', ['went on']);
        } catch (WorkflowCancelled) {
            $seen[] = 'run';
            $seen[] = $context->cancellationShield(static fn (): string => $context->activity('after', ['went on']));
        }

        $context->cancellationShield(static fn () => $context->activity('report', [$seen]));
    }

    /** @param bool $dies whether it dies when it's about to deliver a second cancellation */
    private function startWorker(bool $dies = false, ?string $queue = null): void
    {
        $known = substr_count($this->log(), 'worker.registered');
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;
            $this->until(fn (): bool => substr_count($this->log(), 'worker.registered') > $known);

            return;
        }
        $file = $this->log;
        $logger = new class ($file) extends AbstractLogger {
            public function __construct(private readonly string $file)
            {
            }

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                file_put_contents($this->file, "{$level} {$message} ".(($context['exception'] ?? null)?->getMessage() ?? '')."\n", FILE_APPEND);
            }
        };
        $bodies = new class ($file) implements StreamFactoryInterface {
            private ?string $first = null;

            public function __construct(private readonly string $file)
            {
            }

            public function createStream(string $content = ''): StreamInterface
            {
                $body = json_decode($content, true);
                if (isset($body['call_kind'], $body['scope_id'])) {
                    $this->first ??= $body['scope_id'];
                    if ($body['scope_id'] !== $this->first) {
                        file_put_contents($this->file, "about to deliver the second\n", FILE_APPEND);
                        posix_kill(posix_getpid(), SIGKILL);
                    }
                }

                return (new HttpFactory())->createStream($content);
            }

            public function createStreamFromFile(string $filename, string $mode = 'r'): StreamInterface
            {
                return (new HttpFactory())->createStreamFromFile($filename, $mode);
            }

            public function createStreamFromResource($resource): StreamInterface
            {
                return (new HttpFactory())->createStreamFromResource($resource);
            }
        };
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), transport: $dies ? new Psr18Transport(streamFactory: $bodies) : null, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $queue ?? $this->id, logger: $logger);
            $worker->registerWorkflow('nested', self::workflow(...));
            $worker->registerWorkflow('stopping', self::stopping(...));
            foreach (['nested', 'stopping'] as $workflow) {
                $worker->registerUpdate($workflow, 'stop', static fn (QueryContext $context, string $scopeId) => $context->requestScopeCancellation($scopeId, 'enough', 30));
            }
            if (!$dies) {
                $worker->registerActivity('report', static function (ActivityContext $context, array $seen) use ($file): void {
                    file_put_contents($file, 'report: '.json_encode($seen)."\n", FILE_APPEND);
                });
                $worker->registerActivity('after', static fn (ActivityContext $context, string $what): string => $what);
            }
            if ($queue !== null) {
                // It never asks whether it's cancelled.
                $worker->registerActivity('never stops', static fn (ActivityContext $context): bool => time_sleep_until(microtime(true) + 120));
                $worker->registerActivity('slow to stop', static function (ActivityContext $context): void {
                    try {
                        while (true) {
                            usleep(200_000);
                            $context->heartbeat([]);
                        }
                    } finally {
                        time_sleep_until(microtime(true) + 8);
                    }
                });
            }
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** From Server 3.79.0 on. */
    private function acceptsALateDelivery(): bool
    {
        $info = file_get_contents(getenv('DURABLE_WORKFLOW_RUNTIME_URL').'/api/cluster/info', context: stream_context_create(['http' => [
            'header' => ['Authorization: Bearer '.(getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client')],
        ]]));

        return str_contains((string) $info, '"late_delivery":true');
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    /** @return list<string> */
    private function events(Client $client): array
    {
        return array_column($this->history($client), 'event_type');
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client): array
    {
        return iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false);
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds, int $seconds = 30): void
    {
        $deadline = microtime(true) + $seconds;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in {$seconds} seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
