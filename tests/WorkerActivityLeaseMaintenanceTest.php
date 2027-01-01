<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Tests\Support\ActivityGrantScenario;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Worker;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Transport\Psr18Transport;
use GuzzleHttp\Client as GuzzleClient;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class WorkerActivityLeaseMaintenanceTest extends TestCase
{
    /** @var resource|null */
    private $server;
    /** @var resource|null */
    private $tlsServer = null;
    private string $directory;
    private string $uri;
    /** @var list<Worker> */
    private array $workers = [];

    protected function setUp(): void
    {
        if (!function_exists('proc_open') || !extension_loaded('curl')) {
            self::markTestSkipped('Real PHP activity supervision needs proc_open and cURL.');
        }
        $this->directory = sys_get_temp_dir().'/dw-lease-'.bin2hex(random_bytes(8));
        mkdir($this->directory, 0700);
        file_put_contents($this->directory.'/state.json', '{}');
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($socket);
        $address = stream_socket_get_name($socket, false);
        fclose($socket);
        $this->uri = 'http://'.$address;
        $this->server = proc_open([PHP_BINARY, '-S', $address, __DIR__.'/Support/activity-lease-http.php'],
            [0 => ['file', '/dev/null', 'r'], 1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']],
            $pipes, env_vars: ['LEASE_TEST_STATE' => $this->directory.'/state.json']);
        self::assertIsResource($this->server);
        $until = microtime(true) + 5;
        do {
            $ready = @stream_socket_client('tcp://'.$address, $errno, $message, 0.1);
            if (is_resource($ready)) {
                fclose($ready);
                return;
            }
            usleep(10000);
        } while (microtime(true) < $until);
        self::fail('The isolated HTTP fixture did not start.');
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            $worker->requestShutdown();
        }
        $this->workers = [];
        if (is_resource($this->tlsServer)) {
            proc_terminate($this->tlsServer);
            proc_close($this->tlsServer);
        }
        if (is_resource($this->server)) {
            proc_terminate($this->server);
            proc_close($this->server);
        }
        if (isset($this->directory)) {
            foreach (glob($this->directory.'/*') ?: [] as $path) {
                unlink($path);
            }
            rmdir($this->directory);
        }
    }

    public function testBlockingCallbackStaysInTheOriginalProcessAndOutlastsTheRuntimeLease(): void
    {
        $worker = $this->worker();
        (new \ReflectionProperty($worker, 'heartbeatIntervalSeconds'))->setValue($worker, 2);
        $captured = 0;
        $parent = getmypid();
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$captured, $parent): int {
            self::assertSame($parent, getmypid());
            usleep(4200000);
            return ++$captured;
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $captured, 'Inline captured state must remain visible.');
        $state = $this->state();
        self::assertCount(1, $state['outcomes'] ?? [], 'A blocking callback must have one retained completion.');
        self::assertGreaterThanOrEqual(3, $state['renewals'] ?? 0);
        self::assertSame(0, $state['heartbeats'] ?? 0, 'Runtime pings must not fabricate progress.');
        self::assertCount(1, $state['outcomes']);
        $presence = array_values(array_filter($state['requests'],
            static fn (array $request): bool => $request['path'] === '/api/worker/heartbeat'));
        self::assertNotEmpty($presence);
        self::assertSame(['workflow_available' => 0, 'activity_available' => 0, 'session_available' => 0],
            $presence[0]['body']['task_slots']);
        self::assertSame($parent, $presence[0]['body']['process_metrics']['process_id']);
        foreach ($state['requests'] as $request) {
            self::assertSame('Bearer fixture-worker', $request['authorization']);
            self::assertSame('tenant', $request['namespace']);
        }
        $renewals = $state['renewals'];
        usleep(150000);
        self::assertSame($renewals, $this->state()['renewals'], 'Joined maintenance must stop after execution.');
    }

    /**
     * server#1598: a provisional delivery gets lease maintenance only once admitted, from the
     * grant's lease and deadlines. Its heartbeat deadline is a full interval after admission,
     * which arrives later than the poll's `server_time`, so maintenance is anchored at admission.
     */
    public function testAnAdmittedProvisionalDeliveryIsMaintainedFromItsGrant(): void
    {
        $client = new Client($this->uri, namespace: 'tenant', controlToken: 'must-not-reach-maintenance',
            workerToken: 'fixture-worker');
        $tokens = (new \ReflectionProperty($client, 'activityDeliveryTokens'))->getValue($client);
        $tokens['owner'] = '0123456789abcdef0123456789abcdef';
        $worker = $this->worker(['provisional' => true, 'provisional_seconds' => 5, 'lease_seconds' => 6,
            'heartbeat_seconds' => 10, 'admit_delay_micros' => 600000], $client);
        $captured = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$captured): int {
            usleep(6500000);

            return ++$captured;
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $captured);
        $state = $this->state();
        self::assertSame(1, $state['admit_requests'] ?? 0);
        self::assertSame(0, $state['renewals_before_admission'], 'Nothing may maintain an unadmitted reservation.');
        self::assertGreaterThanOrEqual(2, $state['renewals'] ?? 0);
        self::assertCount(1, $state['outcomes'] ?? []);
        $admit = array_values(array_filter($state['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/admit')));
        self::assertSame(['activity_attempt_id' => 'attempt', 'lease_owner' => 'owner',
            'registration_token' => '0123456789abcdef0123456789abcdef'], $admit[0]['body']);
    }

    /** A prompt poll and admission are a fresh grant: the callback runs while renewals are unavailable. */
    public function testAPromptAdmissionNeedsNoConfirmingRenewal(): void
    {
        $client = new Client($this->uri, namespace: 'tenant', controlToken: 'must-not-reach-maintenance',
            workerToken: 'fixture-worker');
        $tokens = (new \ReflectionProperty($client, 'activityDeliveryTokens'))->getValue($client);
        $tokens['owner'] = '0123456789abcdef0123456789abcdef';
        $worker = $this->worker(['provisional' => true, 'provisional_seconds' => 5, 'lease_seconds' => 30,
            'renew_status' => 503], $client);
        $captured = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$captured): int {
            return ++$captured;
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $captured);
        $state = $this->state();
        self::assertSame(1, $state['admit_requests'] ?? 0);
        self::assertCount(1, $state['outcomes'] ?? []);
    }

    public function testOneHelperServesDistinctActivitiesWithoutPerActivityBootstrapOrRenewal(): void
    {
        $worker = $this->worker(['activity_count' => 3, 'lease_seconds' => 6]);
        $helpers = [];
        $worker->registerActivity('slow', function (ActivityContext $context) use ($worker, &$helpers): int {
            $helpers[] = $this->helperPid($worker);
            return count($helpers);
        });
        for ($activity = 0; $activity < 3; ++$activity) {
            self::assertTrue($worker->tick(0));
        }
        self::assertCount(1, array_unique($helpers));
        $state = $this->state();
        self::assertCount(3, $state['outcomes']);
        self::assertSame(['attempt', 'attempt-2', 'attempt-3'], array_column($state['outcomes'], 'activity_attempt_id'));
        self::assertSame(1, $state['renewals']);
        // Registration discovered activity_lease_renewal; renewals never read cluster info again.
        self::assertCount(1, array_filter($state['requests'],
            static fn (array $request): bool => $request['path'] === '/api/cluster/info'));
        self::assertSame([], array_filter($state['requests'],
            static fn (array $request): bool => $request['path'] === '/api/worker/heartbeat'));
    }

    public function testTransportDelayCannotMakeAnExpiredGrantLookFreshToAReusedHelper(): void
    {
        $observed = ActivityGrantScenario::run($this->uri, $this->directory.'/state.json');
        self::assertSame(1, $observed['callbacks'], 'A grant consumed by response transit cannot authorize another callback.');
        self::assertCount(1, $observed['commands']);
    }

    public function testPollTransitConsumesTheFreshGrantMargin(): void
    {
        $worker = $this->worker(['activity_count' => 2, 'lease_seconds' => 3.4,
            'delay_poll_delivery' => 2, 'poll_reply_delay_micros' => 600_000]);
        $worker->registerActivity('slow', static fn (ActivityContext $context): int => 1);
        self::assertTrue($worker->tick(0));
        self::assertTrue($worker->tick(0));
        self::assertCount(2, $this->state()['outcomes']);
        self::assertSame(2, $this->state()['renewals'], 'A short remaining grant needs confirmation after charging transit.');
    }

    public function testAHelperKilledBetweenActivitiesIsReplacedAndProvesItsClientAgain(): void
    {
        if (!function_exists('posix_kill')) {
            self::markTestSkipped('This helper-death control needs POSIX process observation.');
        }
        $worker = $this->worker(['activity_count' => 2, 'lease_seconds' => 6]);
        $worker->registerActivity('slow', static fn (ActivityContext $context): int => 1);
        self::assertTrue($worker->tick(0));
        $helper = $this->helperPid($worker);
        self::assertTrue(posix_kill($helper, 9));
        $handle = $this->helperHandle($worker);
        $until = microtime(true) + 2;
        while (proc_get_status($handle)['running'] && microtime(true) < $until) {
            usleep(1000);
        }
        self::assertFalse(proc_get_status($handle)['running']);
        self::assertTrue($worker->tick(0));
        self::assertNotSame($helper, $this->helperPid($worker));
        self::assertSame(2, $this->state()['renewals']);
        self::assertCount(2, $this->state()['outcomes']);
    }

    public function testWorkersWithTheSameClientDoNotShareAnIdleHelper(): void
    {
        $worker = $this->worker(['activity_count' => 2, 'lease_seconds' => 6]);
        $other = new Worker(new Client($this->uri, namespace: 'tenant', workerToken: 'fixture-worker'),
            'queue', workerId: 'owner');
        $this->workers[] = $other;
        foreach (['registered' => true, 'lastHeartbeatAt' => microtime(true), 'activityLeaseRenewalSupported' => true] as $name => $value) {
            (new \ReflectionProperty($other, $name))->setValue($other, $value);
        }
        foreach ([$worker, $other] as $current) {
            $current->registerActivity('slow', static fn (ActivityContext $context): int => 1);
            self::assertTrue($current->tick(0));
        }
        self::assertNotSame($this->helperPid($worker), $this->helperPid($other));
    }

    public function testShutdownClosesTheIdleHelper(): void
    {
        if (!function_exists('posix_kill')) {
            self::markTestSkipped('This shutdown control needs POSIX process observation.');
        }
        $worker = $this->worker();
        $worker->registerActivity('slow', static fn (ActivityContext $context): int => 1);
        self::assertTrue($worker->tick(0));
        $helper = $this->helperPid($worker);
        self::assertTrue(posix_kill($helper, 0));
        $worker->requestShutdown();
        self::assertFalse(posix_kill($helper, 0));
    }

    public function testForkedCallbackCannotUseOrTerminateItsParentsHelper(): void
    {
        if (!function_exists('pcntl_fork') || !function_exists('pcntl_waitpid')) {
            self::markTestSkipped('This callback isolation control needs pcntl.');
        }
        $worker = $this->worker(['activity_count' => 2, 'lease_seconds' => 6]);
        $result = $this->directory.'/fork-result';
        $worker->registerActivity('slow', static function (ActivityContext $context) use ($worker, $result): int {
            $supervisor = (new \ReflectionProperty($worker, 'activityLeaseProcess'))->getValue($worker);
            $child = pcntl_fork();
            if ($child === 0) {
                try {
                    $supervisor->check();
                    file_put_contents($result, 'incorrectly accepted');
                } catch (\DurableWorkflow\Worker\WorkflowClaimRevoked $error) {
                    file_put_contents($result, $error->reason);
                } finally {
                    $supervisor->stop();
                }
                exit(0);
            }
            self::assertGreaterThan(0, $child);
            pcntl_waitpid($child, $status);
            self::assertTrue(pcntl_wifexited($status));
            self::assertSame(0, pcntl_wexitstatus($status));
            self::assertSame('activity_supervisor_process_mismatch', file_get_contents($result));
            return 1;
        });
        self::assertTrue($worker->tick(0));
        $helper = $this->helperPid($worker);
        self::assertTrue($worker->tick(0));
        self::assertSame($helper, $this->helperPid($worker));
        self::assertCount(2, $this->state()['outcomes']);
    }

    public function testExpiredActivityAuthorityDoesNotCarryIntoTheNextClaim(): void
    {
        $worker = $this->worker(['activity_count' => 2, 'business_seconds' => 2]);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): int {
            if (++$calls === 1) {
                usleep(2300000);
            }
            return $calls;
        });
        self::assertTrue($worker->tick(0));
        self::assertSame([], $this->state()['outcomes'] ?? []);
        self::assertTrue($worker->tick(0));
        self::assertSame(2, $calls);
        self::assertCount(1, $this->state()['outcomes']);
        self::assertSame('attempt-2', $this->state()['outcomes'][0]['activity_attempt_id']);
    }

    public function testAnUnconfirmedFinishTerminatesTheHelper(): void
    {
        if (!function_exists('posix_kill') || !defined('SIGSTOP')) {
            self::markTestSkipped('This lost-finish control needs POSIX stop signals.');
        }
        $client = new Client($this->uri, namespace: 'tenant', workerToken: 'fixture-worker');
        $poll = $client->pollActivityTaskResponse('owner', 'queue', 0);
        $process = new \DurableWorkflow\Worker\ActivityLeaseProcess($client, $poll['task'], 'owner', 'queue',
            $poll['server_time'], hrtime(true) / 1e9, ['registered' => false, 'heartbeat_interval' => 10]);
        $property = new \ReflectionProperty($process, 'process');
        $helper = proc_get_status($property->getValue($process))['pid'];
        try {
            self::assertTrue(posix_kill($helper, SIGSTOP));
            $started = hrtime(true);
            $process->finish();
            self::assertLessThan(3, (hrtime(true) - $started) / 1e9);
            self::assertNull($property->getValue($process));
            self::assertFalse(posix_kill($helper, 0));
        } finally {
            $process->stop();
        }
    }

    /** @return resource */
    private function helperHandle(Worker $worker)
    {
        $helper = (new \ReflectionProperty($worker, 'activityLeaseProcess'))->getValue($worker)
            ?? (new \ReflectionProperty($worker, 'activityLeaseHelper'))->getValue($worker);
        return (new \ReflectionProperty($helper, 'process'))->getValue($helper);
    }

    private function helperPid(Worker $worker): int
    {
        return proc_get_status($this->helperHandle($worker))['pid'];
    }

    /** The wait of the poll isn't part of the activity's timeout (sdk-php#798). */
    public function testAnActivityKeepsItsWholeTimeoutAfterThePollWaited(): void
    {
        $worker = $this->worker(['lease_seconds' => 30, 'business_seconds' => 4.6, 'poll_wait_micros' => 1_400_000]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(3_900_000);

            return 'in time';
        });
        self::assertTrue($worker->tick(0));
        self::assertCount(1, $this->state()['outcomes'] ?? []);
    }

    #[DataProvider('lateOutcomes')]
    public function testExpiredBusinessAuthorityFencesBothReturnAndFailure(bool $throw): void
    {
        $worker = $this->worker(['business_seconds' => 2]);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use ($throw, &$calls): string {
            ++$calls;
            usleep(2300000);
            if ($throw) {
                throw new \RuntimeException('Application error after authority expired.');
            }
            return 'late';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $calls);
        self::assertSame([], $this->state()['outcomes'] ?? []);
        self::assertSame([], array_values(array_filter($this->state()['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/complete') || str_ends_with($request['path'], '/fail'))));
    }

    public static function lateOutcomes(): array
    {
        return [[false], [true]];
    }

    public function testRuntimePingsCannotReplaceRequiredApplicationHeartbeats(): void
    {
        $worker = $this->worker(['heartbeat_seconds' => 2]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(2300000);
            return 'late';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(0, $this->state()['heartbeats'] ?? 0);
        self::assertSame([], $this->state()['outcomes'] ?? []);
    }

    #[DataProvider('replyShapes')]
    public function testRealApplicationProgressIsRelayedWhileRuntimeMaintenanceContinues(bool $released): void
    {
        $worker = $this->worker(['heartbeat_seconds' => 3, 'released_shapes' => $released]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            for ($step = 0; $step < 4; ++$step) {
                usleep(800000);
                $context->heartbeat(['step' => $step]);
            }
            return 'done';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(4, $this->state()['heartbeats']);
        self::assertCount(1, $this->state()['outcomes']);
        self::assertGreaterThanOrEqual(1, $this->state()['renewals'] ?? 0);
    }

    public static function replyShapes(): array
    {
        return ['complete replies' => [false], 'released Server replies' => [true]];
    }

    public function testChangedAttemptProofFencesOutcomeAfterCallbackReturns(): void
    {
        $worker = $this->worker(['corrupt_after' => 2]);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;
            usleep(2300000);
            return 'must not publish';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $calls);
        self::assertGreaterThanOrEqual(2, $this->state()['renewals']);
        self::assertSame([], $this->state()['outcomes'] ?? []);
    }

    public function testCaughtHeartbeatHttpRefusalCannotRestoreCompletionAuthority(): void
    {
        $worker = $this->worker(['deny_heartbeat' => true]);
        $caught = false;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$caught): string {
            try {
                $context->heartbeat();
            } catch (\Throwable) {
                $caught = true;
            }
            return 'must not publish';
        });
        self::assertTrue($worker->tick(0));
        self::assertTrue($caught);
        self::assertSame([], $this->state()['outcomes'] ?? []);
        self::assertSame([], array_values(array_filter($this->state()['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/complete') || str_ends_with($request['path'], '/fail'))));
    }

    /** sdk-php#445: a renewal slower than the start deadline no longer drops a claim the Server holds. */
    public function testASlowInitialRenewalKeepsTheClaimUnderTheConservativePollGrant(): void
    {
        // The first renewal answers after 6 s: past the 3 s initial budget and
        // the parent's 5 s start deadline, well inside the 9 s Server lease.
        $worker = $this->worker(['lease_seconds' => 9, 'renew_delay_first' => 1, 'renew_delay_micros' => 6_000_000]);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;
            return 'kept';
        });
        $started = microtime(true);
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $calls, 'The callback runs under the original grant while renewal is retried.');
        $state = $this->state();
        self::assertCount(1, $state['outcomes']);
        self::assertSame('attempt', $state['outcomes'][0]['activity_attempt_id']);
        self::assertArrayHasKey('result', $state['outcomes'][0], 'The attempt completes; it is not released.');
        self::assertLessThan(9, microtime(true) - $started);
        self::assertCount(1, $this->paths($state, '/api/cluster/info'), 'Only the Worker\'s own discovery; renewals read none.');
    }

    public function testFlakyRenewalsAreRetriedWithBackoffUntilOneSucceeds(): void
    {
        // Jittered retries after three 503s wait at most 0.25 + 0.5 + 1 s.
        $worker = $this->worker(['lease_seconds' => 8, 'renew_unavailable_first' => 3]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(2_600_000);
            return 'kept';
        });
        self::assertTrue($worker->tick(0));
        $state = $this->state();
        self::assertGreaterThanOrEqual(4, $state['renew_attempts'], 'Three 503s, then a jittered retry that renews.');
        self::assertGreaterThanOrEqual(1, $state['renewals'] ?? 0);
        self::assertCount(1, $state['outcomes']);
        self::assertArrayHasKey('result', $state['outcomes'][0]);
    }

    /** The attempt's own lease decides, so an activity longer than one lease still reports (sdk-php#773). */
    public function testASupersededRegistrationDoesNotEndTheActivityLease(): void
    {
        $worker = $this->worker(['lease_seconds' => 4, 'registration_superseded' => true]);
        (new \ReflectionProperty($worker, 'heartbeatIntervalSeconds'))->setValue($worker, 2);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(6_000_000);
            return 'kept';
        });
        try {
            $worker->tick(0);
            self::fail('The Worker itself still stops, once the activity has reported.');
        } catch (ServerException $stopped) {
            self::assertSame('worker_registration_superseded', $stopped->reason);
        }
        $state = $this->state();
        self::assertCount(2, $this->paths($state, '/api/worker/heartbeat'), 'One from the lease helper, then the Worker\'s own.');
        self::assertGreaterThanOrEqual(2, $state['renewals'] ?? 0);
        self::assertCount(1, $state['outcomes']);
        self::assertArrayHasKey('result', $state['outcomes'][0]);
    }

    public function testAStoppedCallbackThatOutlivedMaintenanceIsReleasedBeforeTheGrantEnds(): void
    {
        // Renewal never recovers. Maintenance gives the claim up once only the
        // reserve is left (6.4 s of 8 s); the inline callback has returned, so
        // execution has stopped, and the release lands before the lease ends.
        $worker = $this->worker(['lease_seconds' => 8, 'renew_unavailable_first' => 1000]);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;
            usleep(7_000_000);
            return 'too late to publish';
        });
        $worker->tick(0);
        self::assertSame(1, $calls);
        $outcomes = $this->state()['outcomes'] ?? [];
        self::assertCount(1, $outcomes, 'Released through the Server, never dropped silently.');
        self::assertSame('worker_lost', $outcomes[0]['failure']['type']);
        self::assertSame(ActivityFailed::WORKER_LOST_CLASS, $outcomes[0]['failure']['class']);
        self::assertFalse($outcomes[0]['failure']['non_retryable']);
        self::assertStringContainsString('activity_maintenance_unavailable', $outcomes[0]['failure']['message']);
    }

    /** The lease of a refund ends with the cleanup time of its run, and an activity can have its own time limit. */
    #[TestWith([['lease_seconds' => 6, 'lease_ceiling' => true]])]
    #[TestWith([['lease_seconds' => 30, 'business_seconds' => 6]])]
    public function testAnActivityMayUseTheLastSecondOfItsTime(array $configuration): void
    {
        $worker = $this->worker($configuration);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(5_400_000);
            return 'refunded';
        });
        self::assertTrue($worker->tick(0));
        $state = $this->state();
        self::assertCount(1, $state['outcomes'] ?? []);
        self::assertArrayHasKey('result', $state['outcomes'][0]);
    }

    /**
     * A limit that ends before the lease leaves a renewal nothing to add, so the activity starts without one: with a limit of one
     * second none can go out, and it can be too slow or not get through.
     */
    #[TestWith([['business_seconds' => 1]])]
    #[TestWith([['heartbeat_seconds' => 1]])]
    #[TestWith([['business_seconds' => 2, 'delay_poll_delivery' => 1, 'poll_reply_delay_micros' => 1_100_000]])]
    #[TestWith([['business_seconds' => 2, 'renew_delay_first' => 1, 'renew_delay_micros' => 1_100_000]])]
    #[TestWith([['business_seconds' => 2, 'renew_unavailable_first' => 1000]])]
    #[TestWith([['heartbeat_seconds' => 2, 'renew_unavailable_first' => 1000]])]
    public function testAnActivityWithAShortLimitStartsWithoutARenewal(array $configuration): void
    {
        $worker = $this->worker(['lease_seconds' => 30] + $configuration);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;

            return 'in time';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(1, $calls);
        $state = $this->state();
        self::assertCount(1, $state['outcomes'] ?? []);
        self::assertArrayHasKey('result', $state['outcomes'][0]);
    }

    public function testASlowHelperDoesNotEndAnActivityWhoseLeaseLasts(): void
    {
        $worker = $this->worker(['lease_seconds' => 30]);
        $pause = null;
        $worker->registerActivity('slow', function (ActivityContext $context) use ($worker, &$pause): string {
            $helper = $this->helperPid($worker);
            posix_kill($helper, SIGSTOP);
            $pause = proc_open(['sh', '-c', 'sleep 7; kill -CONT '.$helper], [], $pipes);
            return 'kept';
        });
        self::assertTrue($worker->tick(0));
        proc_close($pause);
        $state = $this->state();
        self::assertCount(1, $state['outcomes'] ?? []);
        self::assertArrayHasKey('result', $state['outcomes'][0]);
    }

    public function testACallbackThatCannotStopBeforeTheDeadlineIsNeverReleased(): void
    {
        // The callback returns after the grant ends: the Server's lease expiry
        // settles the attempt, and no release can overlap another execution.
        // A grant of at least 3 s is kept through unavailable renewal.
        $worker = $this->worker(['lease_seconds' => 4, 'renew_unavailable_first' => 1000]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(4_400_000);
            return 'expired';
        });
        $worker->tick(0);
        $state = $this->state();
        self::assertSame([], $state['outcomes'] ?? []);
        self::assertSame([], $this->paths($state, '/api/worker/activity-tasks/task/fail'));
    }

    /** A Server refusal is the Server's decision: stop, and send nothing. */
    #[DataProvider('serverRefusals')]
    public function testAServerRefusalDuringRenewalIsLeftToTheServer(array $configuration, int $expectedCalls): void
    {
        // A 6 s lease leaves a slow CI runner time to start the helper; the
        // first steady renewal (the refused one) comes about 2 s in.
        $worker = $this->worker(['lease_seconds' => 6] + $configuration);
        $calls = 0;
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;
            usleep(2_800_000);
            return 'must not publish';
        });
        $worker->tick(0);
        self::assertSame($expectedCalls, $calls);
        $state = $this->state();
        self::assertSame([], $state['outcomes'] ?? []);
        self::assertSame([], $this->paths($state, '/api/worker/activity-tasks/task/fail'));
        self::assertSame([], $this->paths($state, '/api/worker/activity-tasks/task/complete'));
    }

    public static function serverRefusals(): iterable
    {
        yield 'run cancelled before the callback starts' => [['renew_status' => 409, 'renew_refuse_reason' => 'run_cancelled'], 0];
        yield 'run cancelled before an activity with a short limit starts' => [['business_seconds' => 2, 'renew_status' => 409, 'renew_refuse_reason' => 'run_cancelled'], 0];
        // The first renewal succeeds; the activity alone is then cancelled while its run stays open.
        yield 'activity cancelled while the callback runs' => [['renew_refuse_after' => 1, 'renew_refuse_reason' => 'activity_cancelled'], 1];
    }

    /** sdk-php#804: with wait_cancellation_completed, the Server holds the workflow until it knows that the activity ended. */
    #[TestWith([true, 1])]
    #[TestWith([false, 0])]
    public function testTheEndOfACancelledActivityIsReportedAfterItsLeaseWasRefused(bool $cancelled, int $reports): void
    {
        $worker = $this->worker(['lease_seconds' => 6, 'renew_refuse_after' => 1, 'renew_refuse_reason' => 'activity_cancelled',
            'cancel_requested' => $cancelled]);
        $worker->registerActivity('slow', static function (ActivityContext $context): string {
            usleep(2_800_000);

            return 'late';
        });
        $worker->tick(0);
        $state = $this->state();
        self::assertSame([], $state['outcomes'] ?? []);
        self::assertSame([], $this->paths($state, '/api/worker/activity-tasks/task/complete'));
        self::assertCount($reports, $this->paths($state, '/api/worker/activity-tasks/task/acknowledge-cancellation'));
        self::assertSame([], $this->paths($state, '/api/worker/activity-tasks/task/fail'));
    }

    /** The heartbeat is the first to learn of the cancellation, or the renewal of the lease already has. */
    #[TestWith([[], 0])]
    #[TestWith([['renew_refuse_after' => 1, 'renew_refuse_reason' => 'activity_cancelled'], 2_800_000])]
    public function testAHeartbeatTellsTheActivityThatItWasCancelled(array $configuration, int $wait): void
    {
        $seen = null;
        $events = [];
        $worker = $this->worker(['lease_seconds' => 6, 'cancel_requested' => true] + $configuration,
            listener: static function (string $event) use (&$events): void { $events[] = $event; });
        $worker->registerActivity('slow', static function (ActivityContext $context) use (&$seen, $wait): void {
            usleep($wait);
            try {
                $context->heartbeat();
            } catch (\Throwable $error) {
                $seen = $error::class;
                throw $error;
            }
        });
        $worker->tick(0);
        $state = $this->state();
        self::assertSame(ActivityCancelled::class, $seen);
        self::assertSame([], [...$this->paths($state, '/api/worker/activity-tasks/task/fail'),
            ...$this->paths($state, '/api/worker/activity-tasks/task/complete')]);
        self::assertCount(1, $this->paths($state, '/api/worker/activity-tasks/task/acknowledge-cancellation'));
        self::assertContains('worker.activity_cancelled', $events);
        self::assertNotContains('worker.claim_aborted', $events);
    }

    /** @return list<array<string, mixed>> */
    private function paths(array $state, string $path): array
    {
        return array_values(array_filter($state['requests'], static fn (array $request): bool => $request['path'] === $path));
    }

    public function testCustomHttpConfigurationMustNotSilentlyBecomeDefaultTransport(): void
    {
        $client = new Client($this->uri, transport: new Psr18Transport(new GuzzleClient(['verify' => '/private-ca.pem'])),
            namespace: 'tenant', workerToken: 'fixture-worker');
        $this->expectException(\InvalidArgumentException::class);
        $client->activityLeaseProcessConfiguration();
    }

    public function testMaintenanceStopsWhenTheOriginalOwnerIsKilled(): void
    {
        if (!function_exists('posix_kill')) {
            self::markTestSkipped('This owner-death control uses POSIX process observation.');
        }
        $autoload = dirname(__DIR__).'/vendor/autoload.php';
        $owner = proc_open([PHP_BINARY, __DIR__.'/Support/activity-lease-owner.php', $autoload, $this->uri],
            [0 => ['file', '/dev/null', 'r'], 1 => ['pipe', 'w'], 2 => ['file', '/dev/null', 'w']], $pipes);
        self::assertIsResource($owner);
        $helper = null;
        try {
            stream_set_timeout($pipes[1], 6);
            $ready = json_decode(fgets($pipes[1]) ?: '{}', true, 32, JSON_THROW_ON_ERROR);
            self::assertTrue($ready['ready'] ?? false);
            $helper = $ready['helper_pid'];
            self::assertTrue(posix_kill($helper, 0));
            proc_terminate($owner, 9);
            proc_close($owner);
            $owner = null;
            $until = microtime(true) + 3;
            while (posix_kill($helper, 0) && microtime(true) < $until) {
                usleep(10000);
            }
            self::assertFalse(posix_kill($helper, 0), 'Maintenance must not survive the original callback owner.');
            $count = $this->state()['renewals'];
            usleep(1100000);
            self::assertSame($count, $this->state()['renewals']);
            self::assertSame([], $this->state()['outcomes'] ?? []);
        } finally {
            if (is_resource($pipes[1])) {
                fclose($pipes[1]);
            }
            if (is_resource($owner)) {
                proc_terminate($owner, 9);
                proc_close($owner);
            }
            if (is_int($helper) && posix_kill($helper, 0)) {
                posix_kill($helper, 9);
            }
        }
    }

    public function testCustomBootstrapRecreatesItsHttpConfigurationInTheHelper(): void
    {
        $bootstrap = $this->directory.'/bootstrap.php';
        file_put_contents($bootstrap, '<?php return new \\DurableWorkflow\\Client('.var_export($this->uri, true).', '
            .'namespace: "tenant", workerToken: "fixture-worker", transport: new \\DurableWorkflow\\Transport\\Psr18Transport('
            .'new \\GuzzleHttp\\Client(["headers" => ["X-Maintenance-Bootstrap" => "retained"], "verify" => true])));');
        $client = (new Client($this->uri, namespace: 'tenant', workerToken: 'fixture-worker',
            transport: new Psr18Transport(new GuzzleClient(['verify' => true]))))->withActivityLeaseBootstrap($bootstrap);
        $worker = $this->worker(client: $client);
        $worker->registerActivity('slow', static fn (ActivityContext $context): int => 1);
        self::assertTrue($worker->tick(0));
        $renewals = array_values(array_filter($this->state()['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/renew-lease')));
        self::assertNotEmpty($renewals);
        self::assertSame('retained', $renewals[0]['bootstrap']);
        self::assertCount(1, $this->state()['outcomes']);
    }

    public function testPrivateCaAndRotatingAuthenticationSurviveTheIndependentBootstrap(): void
    {
        if (!extension_loaded('openssl')) {
            self::markTestSkipped('The actual private-CA control requires OpenSSL.');
        }
        $httpUri = $this->uri;
        $this->uri = $this->privateTlsEndpoint($httpUri);
        try {
            (new Client($this->uri, workerToken: 'fixture-worker'))->workerClusterInfo();
            self::fail('The generated private certificate must not be trusted by default.');
        } catch (\DurableWorkflow\Exception\ServerException $error) {
            self::assertInstanceOf(\DurableWorkflow\Exception\TransportException::class, $error->getPrevious());
            self::assertStringContainsString('certificate', strtolower($error->getMessage()));
        }
        self::assertSame([], $this->state()['requests'] ?? [], 'Untrusted TLS must not reach the HTTP fixture.');

        $token = $this->directory.'/worker-token';
        file_put_contents($token, 'fixture-worker');
        $bootstrap = $this->directory.'/tls-bootstrap.php';
        file_put_contents($bootstrap, '<?php return new \\DurableWorkflow\\Client('.var_export($this->uri, true).', '
            .'authentication: new class implements \\DurableWorkflow\\Auth\\Authentication {'
            .'public function headers(bool $workerRequest): array { return ["Authorization" => "Bearer ".trim(file_get_contents('
            .var_export($token, true).'))]; } }, namespace: "tenant", '
            .'transport: new \\DurableWorkflow\\Transport\\Psr18Transport(new \\GuzzleHttp\\Client(["verify" => '
            .var_export($this->directory.'/certificate.pem', true).'])));');
        $client = (require $bootstrap)->withActivityLeaseBootstrap($bootstrap);
        $worker = $this->worker(['authentication_file' => $token], $client);
        $worker->registerActivity('slow', static function (ActivityContext $context) use ($token): int {
            file_put_contents($token, 'rotated-fixture-worker');
            usleep(4200000);
            return 17;
        });
        self::assertTrue($worker->tick(0));
        self::assertCount(1, $this->state()['outcomes'] ?? []);
        $renewals = array_values(array_filter($this->state()['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/renew-lease')));
        self::assertGreaterThanOrEqual(3, count($renewals));
        self::assertSame('Bearer fixture-worker', $renewals[0]['authorization']);
        self::assertSame('Bearer rotated-fixture-worker', $renewals[count($renewals) - 1]['authorization']);
    }

    private function privateTlsEndpoint(string $upstream): string
    {
        $config = $this->directory.'/openssl.cnf';
        file_put_contents($config, "[req]\ndistinguished_name=dn\n[dn]\n[v3]\nsubjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:TRUE\nextendedKeyUsage=serverAuth\n");
        $key = openssl_pkey_new(['private_key_bits' => 2048]);
        self::assertNotFalse($key);
        $request = openssl_csr_new(['commonName' => '127.0.0.1'], $key, ['config' => $config, 'digest_alg' => 'sha256']);
        self::assertNotFalse($request);
        $certificate = openssl_csr_sign($request, null, $key, 1,
            ['config' => $config, 'x509_extensions' => 'v3', 'digest_alg' => 'sha256']);
        self::assertNotFalse($certificate);
        self::assertTrue(openssl_x509_export_to_file($certificate, $this->directory.'/certificate.pem'));
        self::assertTrue(openssl_pkey_export_to_file($key, $this->directory.'/key.pem'));
        $ready = $this->directory.'/tls-ready';
        $this->tlsServer = proc_open([PHP_BINARY, __DIR__.'/Support/activity-lease-tls.php',
            $this->directory.'/certificate.pem', $this->directory.'/key.pem',
            str_replace('http://', 'tcp://', $upstream), $ready],
            [0 => ['file', '/dev/null', 'r'], 1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']], $pipes);
        self::assertIsResource($this->tlsServer);
        $until = microtime(true) + 5;
        do {
            if (is_file($ready)) {
                return 'https://'.file_get_contents($ready);
            }
            usleep(10000);
        } while (microtime(true) < $until);
        self::fail('The isolated TLS fixture did not start.');
    }

    public function testCallbackCannotPublishThroughItsCapturedClonedClientAfterExpiry(): void
    {
        $client = new Client($this->uri, namespace: 'tenant', workerToken: 'fixture-worker');
        $worker = $this->worker(['business_seconds' => 2], $client);
        $refused = false;
        $worker->registerActivity('slow', static function (ActivityContext $context) use ($client, &$refused): string {
            usleep(2300000);
            try {
                $client->withNamespace('tenant')->completeActivityTask('task', 'attempt', 'owner', 'late');
            } catch (\DurableWorkflow\Worker\WorkflowClaimRevoked) {
                $refused = true;
            }
            return 'also late';
        });
        self::assertTrue($worker->tick(0));
        self::assertTrue($refused);
        self::assertSame([], $this->state()['outcomes'] ?? []);
        self::assertSame([], array_values(array_filter($this->state()['requests'],
            static fn (array $request): bool => str_ends_with($request['path'], '/complete'))));
    }

    private function worker(array $configuration = [], ?Client $client = null, ?\Closure $listener = null): Worker
    {
        file_put_contents($this->directory.'/state.json', json_encode($configuration, JSON_THROW_ON_ERROR));
        $worker = new Worker($client ?? new Client($this->uri, namespace: 'tenant',
            controlToken: 'must-not-reach-maintenance', workerToken: 'fixture-worker'), 'queue', workerId: 'owner', diagnosticListener: $listener);
        // tick() is the real polling/execution path; only registration setup is
        // supplied directly so this fixture remains independent of rollout APIs.
        (new \ReflectionProperty($worker, 'registered'))->setValue($worker, true);
        (new \ReflectionProperty($worker, 'lastHeartbeatAt'))->setValue($worker, microtime(true));
        (new \ReflectionMethod($worker, 'captureRegistrationFence'))->invoke($worker,
            Registration::accepted(['server_capabilities' => ['activity_lease_renewal' => true]]));
        $this->workers[] = $worker;

        return $worker;
    }

    private function state(): array
    {
        $file = fopen($this->directory.'/state.json', 'r');
        flock($file, LOCK_SH);
        $state = json_decode(stream_get_contents($file), true, 32, JSON_THROW_ON_ERROR);
        flock($file, LOCK_UN);
        fclose($file);

        return $state;
    }
}
