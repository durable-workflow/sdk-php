<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowLeaseHelper;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** The lease of a workflow task while a local activity keeps the worker busy. */
final class WorkflowLeaseHelperTest extends TestCase
{
    private const HOLD = "\$helper = new DurableWorkflow\\Worker\\WorkflowLeaseHelper(new DurableWorkflow\\Client(\$argv[2], token: 'secret'), intervalSeconds: 0.1);
        \$helper->hold('task', 'owner', 3); echo \"holding\\n\"; sleep(20);";

    /** @var resource|null */
    private $server = null;
    private string $directory;
    private string $uri;

    protected function setUp(): void
    {
        if (!function_exists('proc_open') || !function_exists('posix_kill') || !extension_loaded('curl')) {
            self::markTestSkipped('The helper is a process of its own that uses cURL.');
        }
        $this->directory = sys_get_temp_dir().'/dw-workflow-lease-'.bin2hex(random_bytes(8));
        mkdir($this->directory, 0700);
        file_put_contents($this->directory.'/log', '');
        file_put_contents($this->directory.'/status', '200');
        file_put_contents($this->directory.'/router.php', <<<'ROUTER'
            <?php
            file_put_contents(__DIR__.'/log', json_encode([$_SERVER['REQUEST_URI'], json_decode(file_get_contents('php://input'), true)])."\n", FILE_APPEND);
            http_response_code((int) file_get_contents(__DIR__.'/status'));
            header('Content-Type: application/json');
            echo '{"renewed":true,"worker_id":"owner","acknowledged":true}';
            ROUTER);
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($socket);
        $address = (string) stream_socket_get_name($socket, false);
        fclose($socket);
        $this->uri = 'http://'.$address;
        $null = ['file', '/dev/null', 'w'];
        $this->server = proc_open([PHP_BINARY, '-S', $address, $this->directory.'/router.php'], [['file', '/dev/null', 'r'], $null, $null], $pipes) ?: null;
        $this->waitFor(static fn (): bool => ($ready = @stream_socket_client('tcp://'.$address)) !== false && fclose($ready));
    }

    protected function tearDown(): void
    {
        if ($this->server !== null) {
            proc_terminate($this->server);
            proc_close($this->server);
            array_map(unlink(...), glob($this->directory.'/*') ?: []);
            rmdir($this->directory);
        }
    }

    public function testItRenewsTheLeaseUntilTheActivityEnds(): void
    {
        $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'), intervalSeconds: 0.1);
        $helper->hold('task', 'owner', 3);
        $this->waitFor(fn (): bool => count($this->renewals()) >= 3);
        $helper->release();
        usleep(300_000);
        $renewals = $this->renewals();
        self::assertSame(['lease_owner' => 'owner', 'workflow_task_attempt' => 3], $renewals[0][1]);

        usleep(500_000);
        self::assertCount(count($renewals), $this->renewals());
        $helper->hold('next', 'owner', 1);
        $this->waitFor(fn (): bool => str_contains($this->renewals()[count($renewals)][0] ?? '', '/next/'));
        $helper->stop();
    }

    /** A cancelled run leases its task for 10 seconds, whatever lease the task began with. */
    public function testItRenewsEarlyEnoughForTheLeaseOfACancelledRun(): void
    {
        $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'));
        $started = microtime(true);
        $helper->hold('task', 'owner', 3);
        $this->waitFor(fn (): bool => count($this->renewals()) >= 2);
        $helper->stop();

        self::assertLessThan(7.5, microtime(true) - $started);
    }

    /** One that ends at once has begun and ended before the helper looks. */
    #[TestWith([300_000, 0])]
    #[TestWith([0, 300_000])]
    public function testManyShortActivitiesOfOneTaskKeepTheLeaseToo(int $during, int $after): void
    {
        $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'), intervalSeconds: 1.0);
        for ($activity = 0; $activity < 10; ++$activity) {
            $helper->hold('task', 'owner', 3);
            usleep($during);
            $helper->release();
            usleep($after);
        }
        $helper->stop();
        self::assertGreaterThanOrEqual(2, count($this->renewals()));
    }

    /** Each of them starts the time for the lease anew. After 30 seconds without a word, the Server gives the worker's task to another one. */
    public function testTheServerHearsFromTheWorkerDuringManyPreparedActivities(): void
    {
        $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'));
        for ($attempt = 1; $attempt <= 12; ++$attempt) {
            $helper->hold('task', 'owner', 3, 'attempt-'.$attempt);
            usleep(1_000_000);
            $helper->release();
        }
        $helper->stop();
        self::assertSame([], $this->renewals());
        self::assertSame(2, substr_count((string) file_get_contents($this->directory.'/log'), 'worker\/heartbeat'));
    }

    public function testItGoesOnAfterAnOutageAndStopsWhenTheTaskWasGivenAway(): void
    {
        file_put_contents($this->directory.'/status', '503');
        $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'), intervalSeconds: 0.1);
        $helper->hold('task', 'owner', 3);
        $this->waitFor(fn (): bool => count($this->renewals()) >= 3);

        file_put_contents($this->directory.'/status', '409');
        usleep(2_500_000);
        $renewals = count($this->renewals());
        usleep(1_000_000);
        self::assertCount($renewals, $this->renewals());
        $helper->stop();
    }

    public function testItEndsWithAKilledWorker(): void
    {
        $worker = proc_open([PHP_BINARY, '-r', 'require $argv[1]; '.self::HOLD, dirname(__DIR__).'/vendor/autoload.php', $this->uri],
            [['file', '/dev/null', 'r'], ['pipe', 'w'], ['file', '/dev/null', 'w']], $pipes);
        self::assertIsResource($worker);
        self::assertSame("holding\n", fgets($pipes[1]));
        $this->waitFor(fn (): bool => $this->renewals() !== []);
        proc_terminate($worker, 9);
        proc_close($worker);
        usleep(1_200_000);
        $renewals = count($this->renewals());
        usleep(800_000);
        self::assertCount($renewals, $this->renewals());
    }

    /** A worker that was asked to stop in these few milliseconds gave up a local activity that the Server had already recorded as started. */
    public function testASignalDoesNotEndItsStart(): void
    {
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('Needs signals.');
        }
        $signals = 0;
        $asynchronous = pcntl_async_signals(true);
        pcntl_signal(SIGUSR1, static function () use (&$signals): void { ++$signals; });
        $worker = (int) getmypid();
        if (($sender = pcntl_fork()) === 0) {
            while (posix_kill($worker, SIGUSR1)) {
                usleep(2_000);
            }
            posix_kill((int) getmypid(), SIGKILL);
        }
        try {
            $helper = new WorkflowLeaseHelper(new Client($this->uri, token: 'secret'));
            $helper->ensureStarted();
            $helper->stop();
        } finally {
            posix_kill($sender, SIGKILL);
            pcntl_waitpid($sender, $status);
            pcntl_signal(SIGUSR1, SIG_DFL);
            pcntl_async_signals($asynchronous);
        }
        self::assertGreaterThan(0, $signals);
    }

    public function testAnActivityDoesNotStartWithoutIt(): void
    {
        file_put_contents($this->directory.'/bootstrap.php', '<?php exit(1);');
        $helper = new WorkflowLeaseHelper((new Client($this->uri, token: 'secret'))->withActivityLeaseBootstrap($this->directory.'/bootstrap.php'));

        $this->expectException(WorkflowClaimAborted::class);
        $this->expectExceptionMessage('The local activity was not started');
        $helper->hold('task', 'owner', 1);
    }

    /** @return list<array{string, array<string, mixed>}> */
    private function renewals(): array
    {
        $requests = array_map(static fn (string $line): array => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
            file($this->directory.'/log', FILE_IGNORE_NEW_LINES) ?: []);

        return array_values(array_filter($requests, static fn (array $request): bool => str_contains($request[0], '/workflow-tasks/')));
    }

    /** @param \Closure(): bool $done */
    private function waitFor(\Closure $done): void
    {
        for ($until = microtime(true) + 8; !$done(); usleep(20_000)) {
            self::assertLessThan($until, microtime(true), 'The helper process did not do it in time.');
        }
    }
}
