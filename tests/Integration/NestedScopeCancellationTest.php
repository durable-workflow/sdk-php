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
use Psr\Log\AbstractLogger;

/** A scope is cancelled after a scope inside it had its own cancellation (sdk-php#912). */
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
            foreach (['timer', 'activity', 'inner cleanup'] as $waits) {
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
            $timers = $waits === 'activity' ? ['ActivityScheduled', 1] : ['TimerScheduled', 2];
            $this->until(fn (): bool => count(array_keys($this->events($client), $timers[0], true)) >= $timers[1]);
        }
        if ($by === 'update') {
            $opened = array_values(array_filter(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false),
                static fn (array $event): bool => $event['event_type'] === 'CancellationScopeOpened'));
            $client->updateWorkflow($this->id, 'stop', [$opened[0]['payload']['scope_id']], 'completed', 30);
        } elseif ($by === 'run') {
            $client->cancelWorkflow($this->id);
        }

        $this->until(fn (): bool => str_contains($this->log(), 'report: '), 60);
        preg_match('/^report: (.*)$/m', $this->log(), $report);
        self::assertSame([
            'inner: inner',
            ...($waits === 'inner cleanup' ? ['inner cleaned up'] : []),
            'outer: outer', 'outer cleaned up',
            ...($by === 'run' ? ['run'] : []),
            'went on',
        ], json_decode($report[1], true), $this->log());
        self::assertStringNotContainsString('worker.handler_failed', $this->log());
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
                        $context->sleep(600);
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

    private function startWorker(): void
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
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $this->id, logger: $logger);
            $worker->registerWorkflow('nested', self::workflow(...));
            $worker->registerUpdate('nested', 'stop', static fn (QueryContext $context, string $scopeId) => $context->requestScopeCancellation($scopeId, 'enough', 30));
            $worker->registerActivity('report', static function (ActivityContext $context, array $seen) use ($file): void {
                file_put_contents($file, 'report: '.json_encode($seen)."\n", FILE_APPEND);
            });
            $worker->registerActivity('after', static fn (ActivityContext $context, string $what): string => $what);
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    /** @return list<string> */
    private function events(Client $client): array
    {
        return array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false), 'event_type');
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
