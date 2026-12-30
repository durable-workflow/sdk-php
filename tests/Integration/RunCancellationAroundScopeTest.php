<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\AroundScopeWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** The run is cancelled while the workflow is in a scope, and the code around the scope cleans up without a shield (durable-workflow/.github#904). */
final class RunCancellationAroundScopeTest extends TestCase
{
    private const EXIT = 'cancellation_scope';

    private string $id;
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'around-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'around');
    }

    protected function tearDown(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string, string, list<string>}> the call that gets the run's cancellation, and what the workflow saw */
    public static function forms(): iterable
    {
        $cleaned = ['scope, run cancelled', 'released', 'told'];
        foreach (['timer', 'activity', 'child', 'condition', 'group', 'race', 'nested', 'wrapped', 'step before the exit'] as $form) {
            yield $form => [$form, self::EXIT, $cleaned];
        }
        yield 'cleanup in both scopes' => ['cleanup in both scopes', self::EXIT, ['inner cleaned up', 'outer cleaned up', ...$cleaned]];
        yield 'a shield in the scope' => ['a shield in the scope', self::EXIT, ['shielded step', ...$cleaned]];
        yield 'a child of an ended scope' => ['a child of an ended scope', self::EXIT, $cleaned];
        yield 'a step of an ended scope' => ['a step of an ended scope', self::EXIT, $cleaned];
        yield 'handled inside' => ['handled inside', 'activity', ['handled', 'run, run cancelled', 'released', 'told']];
        yield 'replaced inside' => ['replaced inside', 'activity', ['another error', 'run, run cancelled', 'released', 'told']];
        yield 'a shield around the scope' => ['a shield around the scope', 'activity', ['whole scope', 'run, run cancelled', 'released', 'told']];
        yield 'cancelled by the workflow first' => ['cancelled by the workflow first', 'activity',
            ['inside', 'scope, run not cancelled', 'run, run cancelled', 'released', 'told']];
    }

    /** @param list<string> $expected */
    #[DataProvider('forms')]
    public function testTheCleanupRunsWithoutAShield(string $form, string $call, array $expected): void
    {
        $client = $this->client();
        $this->startWorker();
        $client->startWorkflow('around', $this->id, $this->id, [$form]);
        $steps = ['group' => 2, 'race' => 2, 'a step of an ended scope' => 2, 'cancelled by the workflow first' => 2][$form] ?? 1;
        $this->until(fn (): bool => count(array_filter($this->types($client), static fn (string $type): bool => in_array($type,
            ['TimerScheduled', 'ActivityScheduled', 'ChildWorkflowScheduled', 'ConditionWaitOpened'], true))) >= $steps);
        time_sleep_until(microtime(true) + 1);
        $client->cancelWorkflow($this->id);

        $this->until(fn (): bool => $client->describeWorkflow($this->id)->status === 'cancelled');
        self::assertSame($expected, json_decode((string) preg_replace('/^.*report: ([^\n]*)\n.*$/s', '$1', $this->log()), true), $this->log());
        $delivered = array_values(array_filter($this->history($client), static fn (array $event): bool => $event['event_type'] === 'CooperativeCancellationDelivered'));
        self::assertSame([$call], array_column(array_column($delivered, 'payload'), 'call_kind'), 'The run\'s cancellation arrives once.');
        // This is how tests/fixtures/around-scope was recorded.
        if (is_string($record = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES'))) {
            file_put_contents($record.'/'.str_replace(' ', '-', $form).'.json', json_encode(
                $client->exportWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId)['history_events'], JSON_UNESCAPED_SLASHES)."\n");
        }
        self::assertStringNotContainsString($form === 'wrapped' ? 'history' : 'error worker.handler_failed', $this->log());
    }

    private function startWorker(): void
    {
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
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
            $worker->registerWorkflow('around', AroundScopeWorkflow::run(...));
            $worker->registerWorkflow('waits', static fn (WorkflowContext $context) => $context->sleep(600));
            $worker->registerActivity('after', static fn (ActivityContext $context, string $what): string => $what);
            $worker->registerActivity('report', static function (ActivityContext $context, array $seen) use ($file): void {
                file_put_contents($file, 'report: '.json_encode($seen)."\n", FILE_APPEND);
            });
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
    private function types(Client $client): array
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

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 25;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), 'It did not happen in 25 seconds: '.implode(' ', $this->types($this->client()))."\n".$this->log());
            usleep(200_000);
        }
    }
}
