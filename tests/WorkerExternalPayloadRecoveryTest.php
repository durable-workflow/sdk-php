<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\PollResponse;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use GuzzleHttp\Psr7\PumpStream;
use GuzzleHttp\Psr7\Response;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Promise\FulfilledPromise;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;

final class WorkerExternalPayloadRecoveryTest extends TestCase
{
    #[DataProvider('slowNonWorkflowPayloads')]
    public function testSlowNonWorkflowPayloadsMaintainPresenceWithoutInventingTaskHeartbeats(string $kind, string $outcome): void
    {
        $large = str_repeat('p', 32768);
        $blob = (new AvroPayloadCodec())->envelope([$large])['blob'];
        $now = $lastPresence = 0.0;
        $offset = $executions = $completions = $registrations = $presence = $fetches = $presenceFailures = 0;
        $polls = [];
        $worker = null;
        $client = self::client(static function (RequestInterface $request) use (
            $kind, $outcome, $blob, &$now, &$lastPresence, &$offset, &$completions,
            &$registrations, &$presence, &$fetches, &$presenceFailures, &$polls, &$worker,
        ): ResponseInterface {
            $path = $request->getUri()->getPath();
            if (str_ends_with($path, '/register')) {
                ++$registrations;
                return self::json(Registration::accepted(['heartbeat_interval_seconds' => 10]));
            }
            if (str_ends_with($path, '/worker/heartbeat')) {
                if ($now - $lastPresence >= 30 || ($outcome === 'fenced' && $now >= 40)) {
                    return new Response(409, [], '{"reason":"worker_registration_fenced","error":"Registration was fenced."}');
                }
                if ($outcome === 'retry' && $presenceFailures++ === 0) {
                    return new Response(503, [], '');
                }
                ++$presence;
                $lastPresence = $now;
                return self::json(['acknowledged' => true]);
            }
            self::assertFalse(str_ends_with($path, '/heartbeat'), 'Worker presence cannot manufacture query or activity progress.');
            if (str_contains($path, '/external-payloads/')) {
                ++$fetches;
                $offset = 0;
                return self::payload($blob, new PumpStream(static function (int $length) use (
                    $blob, $outcome, &$offset, &$now, &$worker,
                ): string|false {
                    if ($offset >= strlen($blob)) return false;
                    $chunk = substr($blob, $offset, min($length, 8192));
                    $offset += strlen($chunk);
                    $now += 20;
                    if ($outcome === 'shutdown') $worker->requestShutdown();
                    return $chunk;
                }));
            }
            if (str_ends_with($path, '/complete')) {
                $body = json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR);
                self::assertSame('worker-1', $body['lease_owner']);
                self::assertSame($kind === 'query' ? 1 : 'attempt-1', $body[$kind === 'query' ? 'query_task_attempt' : 'activity_attempt_id']);
                ++$completions;
                return self::json(['completed' => true]);
            }
            if (str_ends_with($path, '/poll')) {
                if ($completions > 0) return self::json(['task' => null, 'poll_status' => 'stopped']);
                if (!str_ends_with($path, "/{$kind}-tasks/poll")) return self::json(['task' => null, 'poll_status' => 'empty']);
                $polls[] = (string) $request->getBody();
                $task = self::task($blob);
                $task['query_task_id'] = 'task-1';
                $task['query_task_attempt'] = 1;
                return self::json(['task' => $task, 'poll_status' => 'leased']);
            }
            return self::json(Registration::ended($path));
        });
        $worker = new Worker($client, 'payload-workers', workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void { $now += $us / 1_000_000; });
        $handler = static function (string $argument) use ($large, &$executions): string {
            self::assertSame($large, $argument);
            ++$executions;
            return 'loaded';
        };
        $worker->registerActivity('payload.activity', static fn (ActivityContext $ctx, string $argument): string => $handler($argument))
            ->registerQuery('payload.workflow', 'payload.query', static fn (QueryContext $ctx, string $argument): string => $handler($argument));
        try {
            $worker->run(0);
            self::assertNotSame('fenced', $outcome, 'A fenced registration must remain a terminal refusal.');
        } catch (ServerException $error) {
            if ($outcome !== 'fenced') throw $error;
            self::assertSame(409, $error->status);
            self::assertSame('worker_registration_fenced', $error->reason);
        }
        self::assertSame(1, $registrations, 'Lost registration cannot be concealed by re-registration.');
        self::assertSame($outcome === 'retry' ? 2 : 1, $fetches);
        self::assertCount(1, array_unique($polls), 'Presence recovery preserves the original poll identity.');
        $completed = in_array($outcome, ['complete', 'retry'], true);
        self::assertSame($completed ? 1 : 0, $executions);
        self::assertSame($completed ? 1 : 0, $completions);
        if ($completed) {
            self::assertGreaterThan(60, $now);
            self::assertGreaterThanOrEqual(3, $presence);
        } else {
            self::assertLessThan(strlen($blob), $offset, 'Interrupted loading must stop reading before dispatch.');
        }
    }

    public static function slowNonWorkflowPayloads(): iterable
    {
        foreach (['query', 'activity'] as $kind) {
            foreach (['complete', 'fenced', 'shutdown', 'retry'] as $outcome) {
                yield "$kind $outcome" => [$kind, $outcome];
            }
        }
    }

    #[DataProvider('slowWorkflowPayloads')]
    public function testSlowWorkflowPayloadsRenewTheOriginalClaimAndStopIfItIsLost(string $phase, bool $loseClaim): void
    {
        $codec = new AvroPayloadCodec();
        $large = str_repeat('p', 32768);
        $blob = $codec->envelope([$large])['blob'];
        $arguments = ['codec' => 'avro', 'external_payload' => RuntimeExternalPayloadTest::reference($blob)];
        $now = 0.0;
        $leaseUntil = 30.0;
        $renewals = $executions = $completions = $failures = 0;
        $workerHeartbeats = $polls = 0;
        $handler = static function (RequestInterface $request) use (
            $phase, $loseClaim, $codec, $blob, $arguments, &$now, &$leaseUntil, &$renewals, &$completions, &$failures, &$workerHeartbeats, &$polls,
        ): ResponseInterface {
            $path = $request->getUri()->getPath();
            if (str_ends_with($path, '/register')) return self::json(Registration::accepted(['heartbeat_interval_seconds' => 10]));
            if (str_ends_with($path, '/worker/heartbeat')) {
                ++$workerHeartbeats;
                return self::json(['acknowledged' => true]);
            }
            if (str_ends_with($path, '/deregister')) return self::json(Registration::ended($path));
            if (str_ends_with($path, '/workflow-tasks/poll')) {
                if (++$polls > 1) return self::json(['task' => null, 'poll_status' => 'stopped']);
                $task = self::task($blob);
                $task['arguments'] = $phase === 'poll' ? $arguments : $codec->envelope(['portable']);
                $task['next_history_page_token'] = $phase === 'history' ? 'page-1' : null;
                return self::json(['task' => $task, 'poll_status' => 'leased']);
            }
            if (str_ends_with($path, '/task-1/history')) {
                return self::json(['history_events' => [['event_type' => 'WorkflowStarted', 'payload' => ['arguments' => $arguments]]]]);
            }
            if (str_ends_with($path, '/task-1/heartbeat')) {
                $body = json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR);
                self::assertSame('worker-1', $body['lease_owner']);
                self::assertSame(1, $body['workflow_task_attempt']);
                if ($now >= $leaseUntil || ($loseClaim && $now >= 40)) {
                    return new Response(409, [], json_encode(['task_id' => 'task-1', 'workflow_task_attempt' => 1,
                        'lease_owner' => 'worker-1', 'task_status' => 'leased', 'reason' => 'lease_expired'], JSON_THROW_ON_ERROR));
                }
                ++$renewals;
                $leaseUntil = $now + 30;
                return self::json(['renewed' => true, 'task_id' => 'task-1', 'lease_owner' => 'worker-1', 'workflow_task_attempt' => 1]);
            }
            if (str_contains($path, '/external-payloads/')) {
                $offset = 0;
                return self::payload($blob, new PumpStream(static function (int $length) use ($blob, &$offset, &$now): string|false {
                    if ($offset >= strlen($blob)) return false;
                    $chunk = substr($blob, $offset, min($length, 8192));
                    $offset += strlen($chunk);
                    $now += 20;
                    return $chunk;
                }));
            }
            if (str_ends_with($path, '/task-1/complete')) {
                self::assertLessThan($leaseUntil, $now);
                ++$completions;
                return self::json(['completed' => true]);
            }
            if (str_ends_with($path, '/task-1/fail')) {
                ++$failures;
                return self::json(['failed' => true]);
            }
            return self::json(['task' => null, 'poll_status' => 'empty']);
        };
        $http = new GuzzleClient(['handler' => static fn (RequestInterface $request, array $options): FulfilledPromise => new FulfilledPromise(
            str_ends_with($request->getUri()->getPath(), '/cluster/info') ? self::json(['version' => '3.83.0']) : $handler($request))]);
        $client = new Client('http://server.example', transport: new Psr18Transport($http));
        $diagnostics = [];
        $worker = new Worker($client, 'payload-workers', workerId: 'worker-1', clock: static function () use (&$now): float { return $now; },
            diagnosticListener: static function (string $event, array $context) use (&$diagnostics): void {
                if ($event === 'worker.claim_aborted') $diagnostics[] = $context;
            });
        $worker->registerWorkflow('payload.workflow', static function (WorkflowContext $ctx, string $argument) use ($phase, $large, &$executions): string {
            self::assertSame($phase === 'poll' ? $large : 'portable', $argument);
            ++$executions;
            return 'recovered';
        });
        $worker->run(0);
        self::assertSame($loseClaim ? 0 : 1, $executions);
        self::assertSame($loseClaim ? 0 : 1, $completions);
        self::assertSame(0, $failures, 'An interrupted transfer cannot publish a stale task failure.');
        self::assertGreaterThanOrEqual(2, $renewals);
        self::assertGreaterThanOrEqual(1, $workerHeartbeats, 'Registration health continues during the transfer.');
        if ($loseClaim && $phase === 'poll') {
            self::assertCount(1, $diagnostics);
            self::assertSame('task-1', $diagnostics[0]['task_id']);
            self::assertSame(1, $diagnostics[0]['workflow_task_attempt']);
            self::assertSame('lease_expired', $diagnostics[0]['cause_reason']);
        }
        if (!$loseClaim) self::assertGreaterThan(60, $now, 'The stream must cross the original lease.');
    }

    public static function slowWorkflowPayloads(): iterable
    {
        foreach (['poll', 'history'] as $phase) {
            yield "$phase renews through slow streaming" => [$phase, false];
            yield "$phase stops at lost authority" => [$phase, true];
        }
    }

    #[DataProvider('recoverablePolls')]
    public function testAdmittedTaskRecoversWithOriginalPollIdentityAndExecutesOnce(string $kind, string $failure, int $failures): void
    {
        $blob = (new AvroPayloadCodec())->envelope(['portable'])['blob'];
        $polls = [];
        $fetches = $registrations = $heartbeats = $executions = $completions = 0;
        $delays = [];
        $now = 0.0;
        $client = self::client(static function (RequestInterface $request) use (
            $kind, $failure, $failures, $blob, &$polls, &$fetches, &$registrations, &$heartbeats, &$completions,
        ): ResponseInterface {
            $path = $request->getUri()->getPath();
            if (str_ends_with($path, '/register')) {
                ++$registrations;
                return self::json(Registration::accepted(['heartbeat_interval_seconds' => 1]));
            }
            if (str_ends_with($path, '/heartbeat')) {
                if (str_ends_with($path, '/worker/heartbeat')) {
                    ++$heartbeats;
                    return self::json(['acknowledged' => true]);
                }
                return self::json(['renewed' => true, 'task_id' => 'task-1',
                    'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1']);
            }
            if (str_contains($path, '/external-payloads/')) {
                ++$fetches;
                self::assertSame('Bearer fixture-worker', $request->getHeaderLine('Authorization'));
                if ($fetches <= $failures) {
                    if ($failure === 'http-503') {
                        return new Response(503, [], '{"reason":"external_payload_unavailable","retryable":true}');
                    }
                    return self::payload($blob, new PumpStream(static function (): never {
                        throw new \RuntimeException('Injected payload stream read timeout.');
                    }));
                }
                return self::payload($blob, $blob);
            }
            if (str_ends_with($path, '/complete')) {
                $body = json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR);
                self::assertSame('worker-1', $body['lease_owner']);
                if ($kind === 'activity') {
                    self::assertSame('attempt-1', $body['activity_attempt_id']);
                }
                if ($kind === 'workflow') {
                    self::assertSame(1, $body['workflow_task_attempt']);
                    self::assertSame('complete_workflow', $body['commands'][0]['type']);
                }
                ++$completions;
                return self::json(['completed' => true]);
            }
            if (str_ends_with($path, '/poll')) {
                if ($completions > 0) {
                    return self::json(['task' => null, 'poll_status' => 'stopped']);
                }
                if (!str_ends_with($path, "/{$kind}-tasks/poll")) {
                    return self::json(['task' => null, 'poll_status' => 'empty']);
                }
                $polls[] = (string) $request->getBody();
                return self::json(['poll_status' => 'leased', 'task' => self::task($blob)]);
            }
            return self::json(Registration::ended($path));
        });
        $worker = new Worker($client, 'payload-workers', workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void {
                $now += $us / 1_000_000;
                self::assertLessThan(30, $now, 'Recovery must terminate.');
            }, transientPollRetryObserver: static function (string $phase, int $attempt, float $delay) use (&$delays): void {
                $delays[] = $delay;
            });
        $handler = static function (string $argument) use (&$executions): string {
            self::assertSame('portable', $argument);
            ++$executions;
            return 'recovered';
        };
        $worker->registerWorkflow('payload.workflow', static fn (WorkflowContext $context, string $argument): string => $handler($argument))
            ->registerActivity('payload.activity', static fn (ActivityContext $context, string $argument): string => $handler($argument))
            ->registerQuery('payload.workflow', 'payload.query', static fn (QueryContext $context, string $argument): string => $handler($argument));

        $worker->run(0);

        self::assertSame(1, $registrations);
        self::assertSame(1, $executions);
        self::assertSame(1, $completions);
        self::assertSame($failures + 1, $fetches);
        self::assertCount($failures + 1, $polls);
        self::assertCount(1, array_unique($polls), 'An admitted poll must retain its original request ID.');
        self::assertSame(array_slice([0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 5.0], 0, $failures), $delays);
        if ($failures === 7) {
            self::assertGreaterThanOrEqual(5, $heartbeats, 'Worker health must continue during payload recovery.');
        }
    }

    public static function recoverablePolls(): iterable
    {
        foreach (['workflow', 'activity', 'query'] as $kind) {
            foreach (['stream-timeout', 'http-503'] as $failure) {
                yield "$kind $failure" => [$kind, $failure, 2];
            }
        }
        yield 'worker heartbeats through long payload outage' => ['activity', 'stream-timeout', 7];
    }

    #[DataProvider('permanentFailures')]
    public function testPermanentPayloadFailuresDoNotRetry(int $status, string $reason): void
    {
        $blob = (new AvroPayloadCodec())->envelope(['portable'])['blob'];
        $fetches = $polls = 0;
        $worker = new Worker(self::client(static function (RequestInterface $request) use ($blob, $status, $reason, &$fetches, &$polls): ResponseInterface {
            if (str_contains($request->getUri()->getPath(), '/external-payloads/')) {
                ++$fetches;
                if ($reason === 'external_payload_integrity_mismatch') {
                    return self::payload($blob, str_repeat('x', strlen($blob)));
                }
                return new Response($status, [], json_encode(['reason' => $reason, 'retryable' => false], JSON_THROW_ON_ERROR));
            }
            ++$polls;
            return self::json(['task' => self::task($blob)]);
        }), 'payload-workers',
            refusedTokenTimeout: 0.0);
        try {
            $worker->tick(0);
            self::fail('Permanent payload failure must be surfaced.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame($reason, $exception->reason);
            self::assertSame(1, $polls);
            self::assertSame(1, $fetches);
        }
    }

    /** @return iterable<string, array{string, int, string, bool}> */
    public static function unreadableClaims(): iterable
    {
        foreach (['workflow', 'activity', 'query'] as $kind) {
            foreach (self::permanentFailures() as $name => [$status, $reason]) {
                yield "{$kind}, {$name}" => [$kind, $status, $reason, in_array($status, [401, 403], true)];
            }
        }
    }

    /** .github#881: the poll worked, so only the leased task fails. */
    #[DataProvider('unreadableClaims')]
    public function testARunningWorkerFailsOnlyTheTaskWhosePayloadCannotBeRead(string $kind, int $status, string $reason, bool $stops): void
    {
        $blob = (new AvroPayloadCodec())->envelope(['portable'])['blob'];
        $polls = 0;
        $failures = [];
        $worker = null;
        $worker = new Worker(self::client(static function (RequestInterface $request) use ($blob, $kind, $status, $reason, &$polls, &$failures, &$worker): ResponseInterface {
            $path = $request->getUri()->getPath();
            if (str_contains($path, '/external-payloads/')) {
                return $reason === 'external_payload_integrity_mismatch' ? self::payload($blob, str_repeat('x', strlen($blob)))
                    : new Response($status, [], json_encode(['reason' => $reason, 'retryable' => false], JSON_THROW_ON_ERROR));
            }
            if (str_ends_with($path, "/{$kind}-tasks/poll")) {
                if (++$polls > 1) {
                    $worker?->requestShutdown();
                }

                return self::json(['task' => $polls > 1 ? null : ['query_task_id' => 'task-1', 'query_task_attempt' => 1] + self::task($blob)]);
            }
            if (str_ends_with($path, '/workflow-tasks/task-1/heartbeat')) {
                return self::json(['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true]);
            }
            if (str_ends_with($path, '/fail')) {
                $failures[] = [$path, json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR)['failure']];
            }

            return self::json(str_ends_with($path, '/deregister') ? Registration::ended($path) : Registration::accepted(['task' => null, 'ok' => true]));
        }), 'payload-workers', workerId: 'worker-1',
            refusedTokenTimeout: 0.0);
        try {
            $worker->run(0);
            self::assertFalse($stops, 'Refused credentials still end run().');
        } catch (ExternalPayloadException $exception) {
            self::assertTrue($stops, $exception->getMessage());
            self::assertSame([], $failures);

            return;
        }
        self::assertSame(2, $polls);
        self::assertCount(1, $failures);
        self::assertStringEndsWith("/{$kind}-tasks/task-1/fail", $failures[0][0]);
        if ($kind === 'workflow') {
            self::assertSame('workflow_task_refused', $failures[0][1]['reason']);
            self::assertStringContainsString($reason, $failures[0][1]['message']);
        } elseif ($kind === 'activity') {
            self::assertNotTrue($failures[0][1]['non_retryable'] ?? null, 'The payload can be restored before the next attempt.');
        }
    }

    public static function permanentFailures(): iterable
    {
        yield 'authentication' => [401, 'external_payload_unauthorized'];
        yield 'authorization' => [403, 'external_payload_unauthorized'];
        yield 'missing reference' => [404, 'external_payload_not_found'];
        yield 'expired reference' => [410, 'external_payload_expired'];
        yield 'oversized payload' => [413, 'external_payload_oversized'];
        yield 'unsupported payload' => [415, 'external_payload_unsupported'];
        yield 'wrong bytes' => [200, 'external_payload_integrity_mismatch'];
        yield 'explicit permanent refusal' => [503, 'external_payload_unavailable'];
    }

    public function testShutdownInterruptsPayloadRecoveryWithoutAnotherPoll(): void
    {
        $blob = (new AvroPayloadCodec())->envelope(['portable'])['blob'];
        $polls = $fetches = 0;
        $worker = null;
        $worker = new Worker(self::client(static function (RequestInterface $request) use ($blob, &$polls, &$fetches): ResponseInterface {
            if (str_contains($request->getUri()->getPath(), '/external-payloads/')) {
                ++$fetches;
                return new Response(503, [], '{"reason":"external_payload_unavailable"}');
            }
            ++$polls;
            return self::json(['task' => self::task($blob)]);
        }), 'payload-workers', sleeper: static function () use (&$worker): void { $worker->requestShutdown(); });

        self::assertFalse($worker->tick(0));
        self::assertSame(1, $polls);
        self::assertSame(1, $fetches);
    }

    public function testOrdinaryServerFailureCannotMasqueradeAsPayloadAvailability(): void
    {
        self::assertFalse(PollResponse::isTransientFailure(new ServerException('Refused.', 503, 'external_payload_unavailable')));
    }

    private static function task(string $blob): array
    {
        $arguments = ['codec' => 'avro', 'external_payload' => RuntimeExternalPayloadTest::reference($blob)];
        return ['task_id' => 'task-1', 'lease_owner' => 'worker-1', 'workflow_task_attempt' => 1,
            'activity_attempt_id' => 'attempt-1', 'workflow_id' => 'workflow-1', 'run_id' => 'run-1',
            'workflow_type' => 'payload.workflow', 'activity_type' => 'payload.activity', 'query_name' => 'payload.query',
            'payload_codec' => 'avro', 'arguments' => $arguments, 'query_arguments' => $arguments,
            'history_events' => []];
    }

    private static function client(Closure $handler): Client
    {
        $http = new class($handler) implements ClientInterface {
            public function __construct(private readonly Closure $handler) {}
            public function sendRequest(RequestInterface $request): ResponseInterface
            {
                if (str_ends_with($request->getUri()->getPath(), '/cluster/info')) {
                    return new Response(200, [], '{"version":"3.83.0"}');
                }
                $response = ($this->handler)($request);
                if (str_ends_with($request->getUri()->getPath(), '/query-tasks/poll')) {
                    $answer = json_decode((string) $response->getBody(), true);
                    if (is_array($answer['task'] ?? null)) {
                        $answer['task'] += ['query_task_id' => 'task-1'] + FakeTransport::queryClaim('payload-workers', 'worker-1');
                        return $response->withBody(\GuzzleHttp\Psr7\Utils::streamFor(json_encode($answer, JSON_THROW_ON_ERROR)));
                    }
                }
                return $response;
            }
        };
        return new Client('https://server.example', transport: new Psr18Transport($http), workerToken: 'fixture-worker');
    }

    private static function payload(string $blob, mixed $body): ResponseInterface
    {
        return new Response(200, ['Content-Type' => 'application/octet-stream',
            'X-Durable-Workflow-Payload-Codec' => 'avro',
            'X-Durable-Workflow-Payload-Size' => (string) strlen($blob),
            'X-Durable-Workflow-Payload-SHA256' => hash('sha256', $blob)], $body);
    }

    private static function json(array $body): ResponseInterface
    {
        return new Response(200, [], json_encode($body, JSON_THROW_ON_ERROR));
    }
}
