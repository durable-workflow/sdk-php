<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** PHP ends a process that needs more than its memory_limit. The worker's last line still says in which task that was (#882). */
final class OutOfMemoryTest extends TestCase
{
    #[TestWith(['workflow', 'workflow "big"'])]
    #[TestWith(['activity', 'activity "big"'])]
    #[TestWith(['many', 'workflow "big"'])]
    public function testTheLastLogLineNamesTheRun(string $case, string $task): void
    {
        $process = proc_open([PHP_BINARY, '-d', 'memory_limit=32M', '-d', 'display_errors=0', '-d', 'log_errors=0',
            __DIR__.'/Support/out-of-memory-worker.php', $case], [2 => ['pipe', 'w']], $pipes);
        self::assertIsResource($process);
        $output = (string) stream_get_contents($pipes[2]);
        fclose($pipes[2]);

        self::assertSame(255, proc_close($process), $output);
        $lines = explode("\n", trim($output));
        self::assertStringContainsString("ERROR The worker ran out of memory in a task of {$task}. PHP's memory_limit of 32M is too small", end($lines));
        self::assertStringContainsString('[workflow order-1042, run run-1', end($lines));
    }
}
