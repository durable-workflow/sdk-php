<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** With prepared local activities, an inner scope is cancelled and cleans up. Then the scope around it is cancelled. */
final class PreparedCleanupInNestedScopesTest extends TestCase
{
    /** The inner cleanup, and the activities that it runs. */
    private const CLEANUPS = [
        'one' => ['one'],
        'two in a row' => ['first', 'second'],
        'a group' => ['left', 'right'],
        'still open' => ['slow', 'after it'],
        'failed' => ['fails'],
        'ordinary activity' => ['ordinary'],
        'three scopes deep' => ['one'],
        'activity in a shielded scope' => ['one'],
        'local in a shielded scope' => ['one'],
        'group in a shielded scope' => ['left', 'right'],
        'child in a shielded scope' => ['child'],
    ];

    private string $id;
    private string $log = '';
    private int $worker = 0;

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
        if ($this->worker !== 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string, int}> */
    public static function cases(): iterable
    {
        foreach (['workflow', 'run'] as $by) {
            yield "the {$by} cancels the outer one" => [$by, 100];
            yield "the {$by} cancels the outer one, no run stays cached" => [$by, 1];
        }
    }

    #[DataProvider('cases')]
    public function testEachCleanupRunsOnceAndTheRunEnds(string $by, int $cached): void
    {
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->startWorker($cached);
        foreach (array_keys(self::CLEANUPS) as $cleanup) {
            $client->startWorkflow('nested', $this->workflowId($cleanup), $this->id, [$by, $cleanup]);
        }
        if ($by === 'run') {
            foreach (self::CLEANUPS as $cleanup => $activities) {
                $this->until(fn (): bool => $cleanup === 'still open' ? str_contains($this->log(), "{$cleanup}: slow\n")
                    : in_array('TimerScheduled', $this->events($client, $cleanup), true));
                $client->cancelWorkflow($this->workflowId($cleanup));
            }
        }
        $expected = [];
        foreach (self::CLEANUPS as $cleanup => $activities) {
            $expected[$cleanup] = [$by === 'run' ? 'cancelled' : 'completed', ...$activities, 'outer cleaned up', 'last'];
        }
        $ended = [];
        $deadline = microtime(true) + 40;
        while ($ended !== $expected && microtime(true) < $deadline) {
            usleep(500_000);
            foreach (self::CLEANUPS as $cleanup => $activities) {
                preg_match_all("/^{$cleanup}: (.*)$/m", $this->log(), $called);
                if (str_contains($cleanup, 'group')) {
                    sort($called[1]); // Its activities run at the same time.
                    $called[1] = [...array_diff($called[1], ['outer cleaned up', 'last']), ...array_intersect(['outer cleaned up', 'last'], $called[1])];
                }
                $ended[$cleanup] = [$client->describeWorkflow($this->workflowId($cleanup))->status, ...$called[1]];
            }
        }
        self::assertSame($expected, $ended, $this->log());
        // A run that ends as cancelled is the only failure. No task had to be repeated.
        preg_match_all('/^.*(?:handler_failed|claim_aborted) (?!Workflow cancellation was requested).*$/m', $this->log(), $failed);
        self::assertSame([], $failed[0]);
    }

    /** @return iterable<string, array{string, bool, int}> */
    public static function shields(): iterable
    {
        foreach (['single', 'group', 'after an activity', 'shielded scope'] as $steps) {
            foreach ([false, true] as $inScope) {
                yield $steps.($inScope ? ', in a scope' : '') => [$steps, $inScope, 100];
                yield $steps.($inScope ? ', in a scope' : '').', no run stays cached' => [$steps, $inScope, 1];
            }
        }
    }

    /** The Server knows a shield only from a scope, so the SDK opens one for the local activities in it. */
    #[DataProvider('shields')]
    public function testAShieldHoldsBackTheCancellationOfTheRun(string $steps, bool $inScope, int $cached): void
    {
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->startWorker($cached);
        $client->startWorkflow('shield', $this->id, $this->id, [$steps, $inScope]);
        $this->until(fn (): bool => str_contains($this->log(), 'shield: slow'));
        $client->cancelWorkflow($this->id);
        $this->until(fn (): bool => !in_array($client->describeWorkflow($this->id)->status, ['pending', 'running', 'waiting'], true));

        self::assertSame('cancelled', $client->describeWorkflow($this->id)->status, $this->log());
        preg_match_all('/^shield: (.*)$/m', $this->log(), $called);
        sort($called[1]);
        $expected = ['slow', ...(in_array($steps, ['single', 'shielded scope'], true) ? [] : ['together']), 'after it', 'cleaned up'];
        sort($expected);
        self::assertSame($expected, $called[1], $this->log());
    }

    private static function shield(WorkflowContext $context, string $steps, bool $inScope): void
    {
        $local = static fn (string $what): mixed => $context->localActivity('mark', ["shield: {$what}"]);
        $shielded = static fn (): mixed => $steps === 'shielded scope'
            ? $context->cancellationScope(static fn (): array => [$local('slow'), $local('after it')], shieldParent: true)
            : $context->cancellationShield(static fn (): array => match ($steps) {
                'single' => [$local('slow'), $local('after it')],
                'group' => [$context->all([static fn (): mixed => $local('slow'), static fn (): mixed => $local('together')]), $local('after it')],
                default => [$context->activity('mark', ['shield: slow']), $context->all([static fn (): mixed => $local('together'), static fn (): mixed => $local('after it')])],
            });
        try {
            $inScope ? $context->cancellationScope($shielded) : $shielded();
            $context->sleep(600);
        } catch (WorkflowCancelled $cancelled) {
            $local('cleaned up');
            throw $cancelled;
        }
    }

    private static function workflow(WorkflowContext $context, string $by, string $cleanup): void
    {
        $local = static fn (string $what): mixed => $context->localActivity('mark', ["{$cleanup}: {$what}"], ['retry_policy' => ['max_attempts' => 1]]);
        try {
            $context->cancellationScope(static function (CancellationScope $outer) use ($context, $by, $cleanup, $local): void {
                $inner = static function (CancellationScope $scope) use ($context, $by, $cleanup, $local, $outer): void {
                    $scope->cancel('not needed');
                    try {
                        $context->waitCondition(static fn (): bool => false, 'never');
                    } catch (WorkflowCancelled) {
                        $cleanUp = static function () use ($context, $by, $cleanup, $local, $outer): void {
                            if ($cleanup === 'still open' && $by === 'workflow') {
                                $outer->cancel('enough');
                            }
                            try {
                                match ($cleanup) {
                                    'a group' => $context->all([static fn (): mixed => $local('left'), static fn (): mixed => $local('right')]),
                                    'ordinary activity' => $context->activity('mark', ["{$cleanup}: ordinary"]),
                                    'activity in a shielded scope' => $context->activity('mark', ["{$cleanup}: one"]),
                                    'group in a shielded scope' => $context->all([$context->deferActivity('mark', ["{$cleanup}: left"]),
                                        $context->deferActivity('mark', ["{$cleanup}: right"])]),
                                    'child in a shielded scope' => $context->childWorkflow('kid', ["{$cleanup}: child"]),
                                    default => array_map($local, self::CLEANUPS[$cleanup]),
                                };
                            } catch (ActivityFailed) {
                            }
                        };
                        str_contains($cleanup, 'shielded scope') ? $context->cancellationScope($cleanUp, shieldParent: true) : $context->cancellationShield($cleanUp);
                    }
                };
                $cleanup === 'three scopes deep' ? $context->cancellationScope(static fn (): mixed => $context->cancellationScope($inner))
                    : $context->cancellationScope($inner);
                if ($by === 'workflow' && $cleanup !== 'still open') {
                    $outer->cancel('enough');
                }
                $context->sleep(600);
            });
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $local('outer cleaned up'));
        }
        $context->cancellationShield(static fn (): mixed => $local('last'));
        if ($by === 'run' && isset($cancelled)) {
            throw $cancelled;
        }
    }

    private function startWorker(int $cached): void
    {
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;
            $this->until(fn (): bool => str_contains($this->log(), 'worker.registered'));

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
                $this->id, logger: $logger, stickyCacheCapacity: $cached, activityProcesses: true, enablePreparedLocalActivities: true);
            $worker->registerWorkflow('nested', self::workflow(...));
            $worker->registerWorkflow('shield', self::shield(...));
            $worker->registerWorkflow('kid', static fn (WorkflowContext $context, string $what): mixed => $context->activity('mark', [$what]));
            $worker->registerActivity('mark', static function (ActivityContext $context, string $what) use ($file): void {
                file_put_contents($file, "{$what}\n", FILE_APPEND);
                if (str_ends_with($what, ': slow')) {
                    time_sleep_until(microtime(true) + 4);
                }
                if (str_ends_with($what, ': fails')) {
                    throw new \RuntimeException('It fails.');
                }
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** @return list<string> */
    private function events(Client $client, string $cleanup): array
    {
        $id = $this->workflowId($cleanup);

        return array_column(iterator_to_array($client->iterateWorkflowHistory($id, $client->describeWorkflow($id)->runId), false), 'event_type');
    }

    private function workflowId(string $cleanup): string
    {
        return $this->id.'-'.str_replace(' ', '-', $cleanup);
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds, int $seconds = 40): void
    {
        $deadline = microtime(true) + $seconds;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in {$seconds} seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
