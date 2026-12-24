<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A worker checks the Server's version once, when it starts. */
final class WorkerStartCheckTest extends TestCase
{
    /** @return iterable<string, array{array<string, mixed>, string}> */
    public static function refusedServers(): iterable
    {
        yield 'the previous release' => [['version' => '3.76.0'], 'is 3.76.0.'];
        yield 'a release whose number is longer' => [['version' => '3.9.12'], 'is 3.9.12.'];
        yield 'no version' => [[], "didn't say which version it is."];
        yield 'an unreadable version' => [['version' => 'main'], "didn't say which version it is."];
    }

    /** @param array<string, mixed> $info */
    #[DataProvider('refusedServers')]
    public function testAnOlderServerStopsTheWorkerBeforeItRegisters(array $info, string $found): void
    {
        [$worker, $transport] = $this->worker(static fn (): array => $info);
        try {
            $worker->run(0);
            self::fail('The worker started.');
        } catch (\RuntimeException $error) {
            self::assertSame("This SDK needs Durable Workflow Server 3.77.0 or later. The Server at http://localhost:8080 {$found}", $error->getMessage());
        }
        self::assertSame(['http://localhost:8080/api/cluster/info'], array_column($transport->requests, 'uri'), 'Asked once, and not tried again.');
    }

    #[TestWith(['3.77.0'])]
    #[TestWith(['3.100.2'])]
    #[TestWith(['4.0.0'])]
    #[TestWith(['0.0.0'])]
    public function testANewerServerAndOneBuiltFromSourceAreAccepted(string $version): void
    {
        [$worker, $transport] = $this->worker(static fn (): array => ['version' => $version]);
        $worker->run(0);

        self::assertContains('http://localhost:8080/api/worker/register', array_column($transport->requests, 'uri'));
    }

    public function testAWorkerThatIsStoppedWhileTheServerIsDownJustStops(): void
    {
        [$worker, $transport] = $this->worker(static fn (): array => throw new TransportException('Connection refused', 503, []));
        $worker->run(0);

        self::assertNotContains('http://localhost:8080/api/worker/register', array_column($transport->requests, 'uri'));
    }

    /** @return array{Worker, FakeTransport} */
    private function worker(\Closure $clusterInfo): array
    {
        $worker = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use ($clusterInfo, &$worker): array {
            if (str_ends_with($uri, '/cluster/info')) {
                return $clusterInfo();
            }
            if (str_ends_with($uri, '/register')) {
                $worker?->requestShutdown();
            }

            return ['registered' => true, 'task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(new Client('http://localhost:8080', transport: $transport), 'orders', workerId: 'worker-1',
            sleeper: static function () use (&$worker): void {
                $worker?->requestShutdown();
            });
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): string => 'done');

        return [$worker, $transport];
    }
}
