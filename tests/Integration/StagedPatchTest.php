<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** A workflow asks for a patch that is staged on the task queue, and its worker doesn't list the patch (.github#989). */
final class StagedPatchTest extends TestCase
{
    // The Server judges a failure without a reason by its text, and would show this run as blocked.
    private const PATCH = 'determinism-of-rates';

    private Client $client;
    private string $url;
    private string $id;
    private string $log;
    private int $worker = 0;

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->url = $url;
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->id = 'staged-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'staged');
    }

    protected function tearDown(): void
    {
        $this->stopWorker(SIGKILL);
        if (isset($this->log)) {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{list<string>|null, string}> what the worker lists, and where the workflow asks */
    public static function workers(): iterable
    {
        foreach (['at the start', 'before a scope', 'after an activity'] as $place) {
            yield "an empty list, {$place}" => [[], $place];
            yield "another patch, {$place}" => [['another'], $place];
            yield "no list, {$place}" => [null, $place];
        }
    }

    /** @param list<string>|null $listed */
    #[DataProvider('workers')]
    public function testTheRunWaitsForAWorkerThatListsThePatch(?array $listed, string $place): void
    {
        self::assertSame(200, $this->change(''), 'The Server staged the patch.');
        $this->startWorker($listed);
        $run = $this->client->startWorkflow('staged', $this->id, $this->id, [$place]);
        $this->until(fn (): bool => substr_count($this->log(), 'worker.handler_failed') >= 2);
        $this->stopWorker(SIGTERM);

        self::assertStringContainsString('The patch "'.self::PATCH.'" is staged on the task queue, and the worker\'s supportedPatchIds doesn\'t list it.', $this->log());
        self::assertSame(409, $this->change('/activate'), 'The patch was not ready with this worker.');
        self::assertContains($this->client->describeWorkflow($this->id)->status, ['pending', 'running', 'waiting']);

        $this->startWorker([self::PATCH]);
        self::assertFalse($run->result(30), 'The patch is staged and not active.');
        self::assertSame(200, $this->change('/activate'));
        self::assertTrue($this->client->startWorkflow('staged', "{$this->id}-2", $this->id, [$place])->result(30), 'The patch is active.');
    }

    private function change(string $action): int
    {
        file_get_contents("{$this->url}/api/task-queues/{$this->id}/staged-workflow-patches{$action}", context: stream_context_create(['http' => [
            'method' => 'POST', 'ignore_errors' => true, 'content' => json_encode(['change_id' => self::PATCH]),
            'header' => ['Content-Type: application/json', 'Authorization: Bearer '.(getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client'),
                'X-Namespace: default', 'X-Durable-Workflow-Control-Plane-Version: 2'],
        ]]));

        return (int) explode(' ', $http_response_header[0])[1];
    }

    /** @param list<string>|null $listed */
    private function startWorker(?array $listed): void
    {
        file_put_contents($this->log, '');
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
            $this->until(fn (): bool => str_contains($this->log(), 'worker.registered'));

            return;
        }
        $logger = new class ($this->log) extends AbstractLogger {
            public function __construct(private readonly string $file)
            {
            }

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                file_put_contents($this->file, "{$level} {$message} ".(($context['exception'] ?? null)?->getMessage() ?? '')."\n", FILE_APPEND);
            }
        };
        try {
            $worker = new Worker(new Client($this->url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'),
                $this->id, logger: $logger, supportedPatchIds: $listed);
            $worker->registerWorkflow('staged', self::workflow(...));
            $worker->registerActivity('staged.step', static fn (ActivityContext $context): string => 'done');
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
    }

    private static function workflow(WorkflowContext $context, string $place): bool
    {
        if ($place === 'after an activity') {
            $context->activity('staged.step');
        }
        $patched = $context->patched(self::PATCH);
        if ($place === 'before a scope') {
            $context->cancellationScope(static fn (CancellationScope $scope): mixed => $context->activity('staged.step'));
        }

        return $patched;
    }

    private function stopWorker(int $signal): void
    {
        if ($this->worker > 0) {
            posix_kill($this->worker, $signal);
            pcntl_waitpid($this->worker, $status);
            $this->worker = 0;
        }
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 30;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in 30 seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
