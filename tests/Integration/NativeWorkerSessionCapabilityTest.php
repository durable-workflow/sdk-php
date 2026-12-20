<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkerSessionOptions;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * Worker-session requirement capabilities against a real Server (sdk-php#755).
 *
 * DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL names a Native Server (3.70.1 or later). Native offers a
 * session's activity only to a worker whose registration capabilities cover every requirement, and
 * refuses to open the session on any other worker with `session_requirements_not_met`.
 *
 * Workers run in forked processes, one per role.
 */
final class NativeWorkerSessionCapabilityTest extends TestCase
{
    private const WORKFLOW = 'php.session-capability';
    private const ACTIVITY = 'php.session-capability.render';
    private const REQUIREMENTS = ['gpu:nvidia-l4', 'fs:documents'];

    /** @var list<int> */
    private array $workers = [];

    private string $url = '';

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    public function testASessionActivityWaitsForAWorkerThatListsEveryRequirement(): void
    {
        $client = $this->client();
        $queue = 'php-session-capability-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue, 'workflows');
        $this->spawn($client, $queue, 'plain', []);
        $this->spawn($client, $queue, 'partial', ['gpu:nvidia-l4']);

        $handle = $client->startWorkflow(self::WORKFLOW, $queue, $queue, [$queue.'-session'],
            executionTimeoutSeconds: 120, runTimeoutSeconds: 120);
        $this->waitFor($client, $queue, 'ActivityScheduled');
        sleep(6);
        $kinds = array_column($this->history($client, $queue), 'event_type');
        self::assertNotContains('ActivityStarted', $kinds, 'A worker without every requirement claimed the session activity.');

        $capable = $this->spawn($client, $queue, 'capable', ['fs:documents', 'extra:unused', 'gpu:nvidia-l4']);

        self::assertSame('rendered by '.$capable, $handle->result(timeoutSeconds: 60));
        $started = array_values(array_filter($this->history($client, $queue),
            static fn (array $event): bool => $event['event_type'] === 'ActivityStarted'));
        self::assertCount(1, $started);
    }

    /** Session creation must carry the worker's registration token, so the worker opens them itself. */
    public function testTheServerRefusesASessionOnAWorkerMissingARequirement(): void
    {
        $client = $this->client();
        $queue = 'php-session-capability-'.bin2hex(random_bytes(4));
        $results = (string) tempnam(sys_get_temp_dir(), 'dw-session-capability-');
        $this->spawn($client, $queue, 'partial', ['gpu:nvidia-l4'], limit: 1, sessions: [
            'both' => self::REQUIREMENTS, 'gpu' => ['gpu:nvidia-l4'], 'second' => ['gpu:nvidia-l4'],
        ], results: $results);
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $outcomes = json_decode((string) file_get_contents($results), true);
        } while (!is_array($outcomes) && microtime(true) < $deadline);
        @unlink($results);
        self::assertIsArray($outcomes);

        self::assertSame(['status' => 409, 'reason' => 'session_requirements_not_met',
            'missing_requirements' => ['fs:documents'], 'max_concurrent_worker_sessions' => null], $outcomes['both']);
        self::assertSame('opened', $outcomes['gpu']['reason'], json_encode($outcomes['gpu']) ?: '');
        self::assertSame(['status' => 409, 'reason' => 'worker_session_limit_exceeded',
            'missing_requirements' => null, 'max_concurrent_worker_sessions' => 1], $outcomes['second']);
    }

    public function testTheRegistrationCarriesTheCapabilitiesAndTheSessionLimit(): void
    {
        $client = $this->client();
        $queue = 'php-session-capability-'.bin2hex(random_bytes(4));
        $capable = $this->spawn($client, $queue, 'capable', self::REQUIREMENTS, limit: 3);
        $plain = $this->spawn($client, $queue, 'plain', []);

        $workers = [];
        foreach ($client->listWorkers($queue)['workers'] ?? [] as $worker) {
            $workers[$worker['worker_id']] = $worker;
        }
        self::assertSame(self::REQUIREMENTS, array_slice($workers[$capable]['capabilities'], -2));
        self::assertContains('worker_sessions', $workers[$capable]['capabilities']);
        self::assertSame(3, $workers[$capable]['max_concurrent_worker_sessions']);
        self::assertSame([], array_intersect(self::REQUIREMENTS, $workers[$plain]['capabilities']));
        self::assertSame(10, $workers[$plain]['max_concurrent_worker_sessions']);
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client, string $workflowId): array
    {
        $run = $client->workflowHandle($workflowId)->describe()->runId;

        return $client->workflowHistory($workflowId, $run, 500)['events'];
    }

    private function waitFor(Client $client, string $workflowId, string $kind): void
    {
        $deadline = microtime(true) + 30;
        do {
            usleep(200_000);
            $kinds = array_column($this->history($client, $workflowId), 'event_type');
        } while (!in_array($kind, $kinds, true) && microtime(true) < $deadline);
        self::assertContains($kind, $kinds);
    }

    private function client(): Client
    {
        $url = getenv('DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL');
        if (!is_string($url) || $url === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL to run this connected worker-session check.');
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected worker-session checks fork their workers.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private function connect(): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($this->url, token: is_string($token) && $token !== '' ? $token : 'test-token');
    }

    /**
     * Fork a worker, wait for its registration, and return its worker ID.
     *
     * @param list<string>|null $capabilities null registers the workflow worker
     * @param array<string, list<string>> $sessions sessions the worker opens once registered, by name
     */
    private function spawn(Client $client, string $queue, string $role, ?array $capabilities = null, ?int $limit = null,
        array $sessions = [], ?string $results = null): string
    {
        $workerId = $queue.'-'.$role;
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid === 0) {
            try {
                $worker = null;
                $opened = false;
                $worker = new Worker($this->connect(), $queue, workerId: $workerId,
                    sessionCapabilities: $capabilities ?? [], maxConcurrentWorkerSessions: $limit,
                    diagnosticListener: static function (string $event) use (&$worker, &$opened, $sessions, $results, $queue): void {
                        if ($event !== 'worker.registered' || $opened || $sessions === [] || !$worker instanceof Worker) {
                            return;
                        }
                        $opened = true;
                        $outcomes = [];
                        foreach ($sessions as $name => $requirements) {
                            try {
                                $answer = $worker->workerSession(new WorkerSessionOptions("{$queue}-{$name}", $queue, $requirements))->create();
                                $outcomes[$name] = ['status' => 200, 'reason' => 'opened', 'answer' => $answer];
                            } catch (ServerException $refused) {
                                $outcomes[$name] = ['status' => $refused->status, 'reason' => $refused->reason,
                                    'missing_requirements' => $refused->details['missing_requirements'] ?? null,
                                    'max_concurrent_worker_sessions' => $refused->details['max_concurrent_worker_sessions'] ?? null];
                            }
                        }
                        file_put_contents((string) $results, json_encode($outcomes, JSON_THROW_ON_ERROR));
                    });
                if ($capabilities === null) {
                    $worker->registerWorkflow(self::WORKFLOW, static fn (WorkflowContext $context, string $session): string => $context->activity(
                        self::ACTIVITY, [], ['start_to_close_timeout' => 30, 'worker_session' => (new WorkerSessionOptions(
                            $session, $queue, self::REQUIREMENTS, leaseSeconds: 30, ttlSeconds: 300))->toWire()]));
                } else {
                    $worker->registerActivity(self::ACTIVITY,
                        static fn (ActivityContext $context): string => 'rendered by '.$context->leaseOwner);
                }
                $worker->run(2);
            } finally {
                posix_kill(getmypid(), SIGKILL);
            }
        }
        $this->workers[] = $pid;
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $registered = in_array($workerId, array_column($client->listWorkers($queue)['workers'] ?? [], 'worker_id'), true);
        } while (!$registered && microtime(true) < $deadline);
        self::assertTrue($registered, "The {$role} worker did not register.");

        return $workerId;
    }
}
