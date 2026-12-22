<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\CooperativeWorkerTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

require_once __DIR__.'/PreparedLocalActivityWorkerTest.php';
require_once __DIR__.'/CooperativeRemoteActivityTest.php';

/** sdk-php#768: the bridges replace inherited connections in every kind of activity process. */
final class ActivityProcessHookTest extends TestCase
{
    #[DataProvider('kinds')]
    public function testItRunsOnceInTheActivitysOwnProcessBeforeTheHandler(string $kind, bool $cooperative, bool $expected): void
    {
        if (!CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Activity processes require Unix process control.');
        }
        $log = tempnam(sys_get_temp_dir(), 'dw-hook-');
        self::assertIsString($log);
        $note = static function (string $what) use ($log): void {
            file_put_contents($log, $what.' '.getmypid()."\n", FILE_APPEND);
        };
        $transport = match ($kind) {
            'remote' => new RemoteOwnerTransport(),
            'local' => new CooperativeWorkerTransport(),
            'prepared local' => new PreparedWorkerTransport(),
        };
        if ($transport instanceof CooperativeWorkerTransport) {
            $transport->requestVisible = false;
            $transport->history = [$transport->history[0]];
        }
        $owner = ['remote' => 'owner', 'local' => 'worker-1', 'prepared local' => 'original'][$kind];
        $worker = new Worker(new Client('https://server.example', transport: $transport, workerProtocolVersion: '1.20'), 'queue',
            workerId: $owner, clock: static fn (): float => $kind === 'local' ? 1790812800.0 : ($kind === 'remote' ? microtime(true) : 0.0),
            enableCooperativeCancellation: $cooperative, enablePreparedLocalActivities: $kind === 'prepared local');
        $worker->onActivityProcess(static fn () => $note('hook'));
        $handler = static function (ActivityContext $context) use ($note): string {
            $note('handler');

            return 'done';
        };
        if ($kind === 'remote') {
            $worker->registerActivity('remote', $handler);
        } else {
            $worker->registerActivity('effect', $handler);
            $worker->registerWorkflow($kind === 'local' ? 'cancel' : 'prepared',
                static fn (WorkflowContext $context): mixed => $context->localActivity('effect'));
        }
        try {
            $worker->tick(0);
            $lines = file($log, FILE_IGNORE_NEW_LINES);
        } finally {
            unlink($log);
        }

        self::assertIsArray($lines);
        $process = explode(' ', $lines[count($lines) - 1])[1] ?? '';
        self::assertSame($expected ? ["hook {$process}", "handler {$process}"] : ["handler {$process}"], $lines);
        self::assertSame($cooperative, $process !== (string) getmypid());
    }

    public static function kinds(): iterable
    {
        yield 'an activity' => ['remote', true, true];
        yield 'a local activity' => ['local', true, true];
        yield 'a prepared local activity' => ['prepared local', true, true];
        yield 'an activity in the worker itself' => ['remote', false, false];
        yield 'a local activity in the worker itself' => ['local', false, false];
    }
}
