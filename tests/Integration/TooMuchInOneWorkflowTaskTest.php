<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** Steps that are only too much together: the task fails, the run stays open, and no local activity runs twice (durable-workflow/.github#1061). */
final class TooMuchInOneWorkflowTaskTest extends TestCase
{
    /** How the message of each case starts. It names the size and the limit. */
    private const REFUSED = [
        'arguments' => '/^All steps of the workflow task together have 3[3-9]\d{6} bytes, and the limit is 33554432\./',
        'side effects' => '/would write (at least )?5\d{3} history events in one transaction \(limit 5000\)/',
        'side effects and activities' => '/would write (at least )?5\d{3} history events in one transaction \(limit 5000\)/',
        'side effects, then a local activity' => '/^The Server didn\'t record the steps so far\. The Server answered (history_transaction_limit|completion_budget)_exceeded/',
    ];

    private string $id;
    private string $directory = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        ini_set('memory_limit', '1G');
        $this->id = 'too-much-'.bin2hex(random_bytes(6));
        $this->directory = sys_get_temp_dir().'/'.$this->id;
        mkdir($this->directory);
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->directory !== '') {
            array_map(unlink(...), glob($this->directory.'/*') ?: []);
            rmdir($this->directory);
        }
    }

    public function testTheRunGoesOnWithCorrectedCode(): void
    {
        $this->startWorker(false);
        $runs = [];
        foreach (array_keys(self::REFUSED) as $number => $case) {
            $runs[$case] = $this->client()->startWorkflow('steps', "{$this->id}-{$number}", $this->id, [$case]);
        }
        $deadline = microtime(true) + 60;
        foreach (self::REFUSED as $case => $message) {
            do {
                usleep(200_000);
                $failures = $this->lines("failed {$case}");
            } while (count($failures) < 2 && microtime(true) < $deadline);
            self::assertGreaterThanOrEqual(2, count($failures), "{$case} is tried again.");
            self::assertMatchesRegularExpression($message, $failures[1]);
            self::assertFalse($runs[$case]->describe()->isTerminal, "{$case} doesn't end the run.");
            self::assertSame(['before'], $this->lines("ran {$case}"));
        }

        $this->stopWorker();
        $this->startWorker(true);
        foreach ($runs as $case => $run) {
            self::assertSame('done', $run->result(60));
            self::assertSame(['before', 'after'], $this->lines("ran {$case}"), "Each local activity of {$case} runs once.");
        }
    }

    private static function steps(WorkflowContext $context, string $case, bool $corrected): string
    {
        $context->localActivity('note', [$case, 'before']);
        if (!$corrected) {
            if ($case === 'arguments') {
                $context->all(array_map(static fn (int $number): mixed => $context->deferActivity('note', [$case, str_repeat('x', 1_400_000)]), range(1, 20)));
            }
            for ($number = 0; $number < ($case === 'side effects and activities' ? 4900 : 5100); ++$number) {
                $context->sideEffect(static fn (): int => $number);
            }
            if ($case === 'side effects and activities') {
                $context->all(array_map(static fn (int $number): mixed => $context->deferActivity('note', [$case, 'never']), range(1, 200)));
            }
            if ($case !== 'side effects, then a local activity') {
                return 'done';
            }
        }
        $context->localActivity('note', [$case, 'after']);

        return 'done';
    }

    /** @return list<string> */
    private function lines(string $file): array
    {
        return is_file("{$this->directory}/{$file}") ? file("{$this->directory}/{$file}", FILE_IGNORE_NEW_LINES) ?: [] : [];
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client',
            workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker');
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = null;
        }
    }

    private function startWorker(bool $corrected): void
    {
        $directory = $this->directory;
        $cases = array_keys(self::REFUSED);
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker($this->client(), $this->id, diagnosticListener: static function (string $event, array $details) use ($directory, $cases): void {
                if ($event === 'worker.handler_failed' && ($details['exception'] ?? null) instanceof \Throwable) {
                    $case = $cases[(int) substr((string) strrchr((string) ($details['workflow_id'] ?? ''), '-'), 1)];
                    file_put_contents("{$directory}/failed {$case}", strtr($details['exception']->getMessage(), "\n", ' ')."\n", FILE_APPEND);
                }
            });
            $worker->registerWorkflow('steps', static fn (WorkflowContext $context, string $case): string => self::steps($context, $case, $corrected));
            $worker->registerActivity('note', static function (ActivityContext $context, string $case, string $text) use ($directory): void {
                file_put_contents("{$directory}/ran {$case}", substr($text, 0, 20)."\n", FILE_APPEND);
            });
            $worker->run();
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
