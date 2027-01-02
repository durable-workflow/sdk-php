<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroJsonCodec;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Transport\AvroJsonPayloads;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityDelivery;
use DurableWorkflow\Worker\ActivityLeaseAuthority;
use DurableWorkflow\Worker\WorkflowClaimRevoked;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Provisional activity delivery (`activity_delivery_release_v1`) and Avro JSON
 * activity arguments v2 (server#1598, sdk-php#698), against a fake Native.
 *
 * A Worker with activities lists the flag; an acknowledged registration's
 * polls arrive as reservations (`admission_required: true`), which the Worker
 * admits before invoking the activity, releases while draining, and abandons
 * without running when admission is refused or the reservation has expired.
 */
final class ActivityDeliveryTest extends TestCase
{
    private const TOKEN = '0123456789abcdef0123456789abcdef';
    private const DELIVERY = [ActivityDelivery::CAPABILITY => ['supported' => true, 'version' => 1, 'receipt_retention_seconds' => 600]];
    private const ARGUMENTS = [
        AvroJsonPayloads::ACTIVITY_ARGUMENTS => ['supported' => true, 'version' => 2],
    ];

    /** @var list<array{method: string, path: string, body: ?array<string, mixed>}> */
    private array $requests = [];
    /** @var array<string, mixed> worker `server_capabilities` in discovery and the receipt */
    private array $capabilities = self::DELIVERY + self::ARGUMENTS;
    /** @var array<string, mixed>|null the registration receipt's own, when it differs */
    private ?array $receiptCapabilities = null;
    /** @var array<string, mixed> extra or replaced registration receipt members */
    private array $receipt = [];
    /** @var list<array<string, mixed>|\Closure(): array<string, mixed>> activity poll answers, then `stopped` */
    private array $activityPolls = [];
    /** @var list<array<string, mixed>|\Throwable|\Closure(): \Throwable> admit answers, then a valid grant */
    private array $admits = [];
    private ?Worker $worker = null;
    private bool $stopOnPoll = false;

    private static function now(float $offset = 0.0): string
    {
        $micros = (int) round((microtime(true) + $offset) * 1e6);

        return gmdate('Y-m-d\TH:i:s', intdiv($micros, 1_000_000)).sprintf('.%06dZ', $micros % 1_000_000);
    }

    /** @param array<string, mixed> $arguments */
    private static function reservation(array $task = [], mixed $arguments = null): array
    {
        return ['poll_status' => 'leased', 'server_time' => self::now(), 'task' => $task + [
            'task_id' => 'at-1', 'activity_attempt_id' => '01JTESTATTEMPT000000000001', 'activity_execution_id' => 'ae-1',
            'workflow_id' => 'wf', 'run_id' => 'run-1', 'lease_owner' => 'worker-1', 'task_queue' => 'q',
            'namespace' => 'default', 'activity_type' => 'echo', 'attempt_number' => 1, 'payload_codec' => 'avro',
            'admission_required' => true, 'lease_expires_at' => self::now(30), 'deadlines' => [],
            'arguments' => $arguments ?? (new AvroPayloadCodec())->envelope([['b' => 1, 'a' => 2]]),
        ]];
    }

    private function client(bool $avroJson = false): Client
    {
        $transport = new FakeTransport(handler: function (string $method, string $uri, array $headers, ?array $body): ?array {
            $path = substr($uri, strlen('https://server.example/api'));
            $wire = $body === null ? null : json_decode(JsonDocument::encode($body), true, 512, JSON_THROW_ON_ERROR);
            $this->requests[] = ['method' => $method, 'path' => $path, 'body' => $wire];
            if ($method === 'GET' && $path === '/cluster/info') {
                return ['version' => '3.85.0', 'capabilities' => [], 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $this->capabilities]];
            }
            if ($path === '/worker/register') {
                return $this->receipt + ['registered' => true, 'worker_id' => $wire['worker_id'], 'namespace' => 'default',
                    'task_queue' => $wire['task_queue'], 'registration_token' => self::TOKEN,
                    'server_capabilities' => ['worker_deregistration_fencing' => [
                        'schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
                        'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600,
                    ]] + ($this->receiptCapabilities ?? $this->capabilities)];
            }
            if (preg_match('~\A/worker/registrations/([^/]+)/deregister\z~', $path, $match) === 1) {
                return ['worker_id' => $match[1], 'registration_token' => $wire['registration_token'] ?? null,
                    'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
            }
            if ($path === '/worker/activity-tasks/poll') {
                if ($this->stopOnPoll) {
                    $this->worker?->requestShutdown();
                }

                $answer = array_shift($this->activityPolls);
                if ($answer instanceof \Closure) {
                    return $answer();
                }

                return $answer ?? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
            if (in_array($path, ['/worker/workflow-tasks/poll', '/worker/query-tasks/poll'], true)) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if ($path === '/worker/activity-tasks/at-1/admit') {
                $answer = array_shift($this->admits);
                if ($answer instanceof \Closure) {
                    $answer = $answer();
                }
                if ($answer instanceof \Throwable) {
                    throw $answer;
                }

                return $answer ?? ['task_id' => 'at-1', 'activity_attempt_id' => $wire['activity_attempt_id'],
                    'lease_owner' => $wire['lease_owner'], 'attempt_number' => 1, 'outcome' => 'admitted',
                    'lease_expires_at' => self::now(300), 'deadlines' => ['start_to_close' => self::now(60)]];
            }
            if ($path === '/worker/activity-tasks/at-1/release') {
                return ['task_id' => 'at-1', 'activity_attempt_id' => $wire['activity_attempt_id'],
                    'lease_owner' => $wire['lease_owner'], 'outcome' => 'released'];
            }

            return ['ok' => true];
        });

        return new Client('https://server.example', transport: $transport, avroJson: $avroJson);
    }

    /** @return list<array{method: string, path: string, body: ?array<string, mixed>}> */
    private function sent(string $path): array
    {
        return array_values(array_filter($this->requests, static fn (array $request): bool => $request['path'] === $path));
    }

    /** @return list<string> */
    private function paths(): array
    {
        return array_column($this->requests, 'path');
    }

    /** @param list<string>|null $seen */
    private function runWorker(Client $client, ?array &$seen = null): Worker
    {
        $worker = new Worker($client, 'q', workerId: 'worker-1');
        $this->worker = $worker;
        $worker->registerActivity('echo', static function (ActivityContext $context, array $value) use (&$seen): array {
            $seen = array_keys($value);

            return $value;
        });
        $worker->run(0);

        return $worker;
    }

    public function testAWorkerWithActivitiesListsTheFlagAndAWorkflowOnlyWorkerDoesNot(): void
    {
        $this->runWorker($this->client());
        self::assertContains(ActivityDelivery::CAPABILITY, $this->sent('/worker/register')[0]['body']['capabilities']);

        $this->requests = [];
        $worker = new Worker($this->client(), 'q', workerId: 'worker-2');
        $worker->registerWorkflow('wf', static fn (WorkflowContext $context): int => 1);
        $worker->run(0);
        self::assertNotContains(ActivityDelivery::CAPABILITY, $this->sent('/worker/register')[0]['body']['capabilities']);
    }

    public function testAReservationIsAdmittedBeforeTheActivityRunsAndCompletesUnderTheAdmittedAttempt(): void
    {
        $this->activityPolls = [self::reservation()];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertSame(['b', 'a'], $seen);
        $admit = $this->sent('/worker/activity-tasks/at-1/admit');
        self::assertCount(1, $admit);
        self::assertSame(['activity_attempt_id' => '01JTESTATTEMPT000000000001', 'lease_owner' => 'worker-1',
            'registration_token' => self::TOKEN], $admit[0]['body']);
        $paths = $this->paths();
        self::assertLessThan(array_search('/worker/activity-tasks/at-1/complete', $paths, true),
            array_search('/worker/activity-tasks/at-1/admit', $paths, true));
        $complete = $this->sent('/worker/activity-tasks/at-1/complete')[0]['body'];
        self::assertSame('01JTESTATTEMPT000000000001', $complete['activity_attempt_id']);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/release'));
    }

    #[\PHPUnit\Framework\Attributes\TestWith([1])]
    #[\PHPUnit\Framework\Attributes\TestWith([6])]
    public function testAnAmbiguousAdmitIsRetriedWithTheSameFence(int $lost): void
    {
        $this->activityPolls = [self::reservation()];
        $this->admits = array_fill(0, $lost, new TransportException('reset', transientConnectionFailure: true));
        $seen = null;
        $this->runWorker($this->client(), $seen);

        $admits = $this->sent('/worker/activity-tasks/at-1/admit');
        self::assertCount($lost + 1, $admits);
        self::assertCount(1, array_unique(array_map(static fn (array $admit): string => json_encode($admit['body'], JSON_THROW_ON_ERROR), $admits)));
        self::assertSame(['b', 'a'], $seen);
    }

    public function testAStoppingWorkerAsksForAnAnswerOnlyAFewTimes(): void
    {
        $this->activityPolls = [self::reservation()];
        $lost = new TransportException('reset', transientConnectionFailure: true);
        $this->admits = [function () use ($lost): \Throwable {
            $this->worker?->requestShutdown();

            return $lost;
        }, ...array_fill(0, 20, $lost)];
        $this->runWorker($this->client());

        self::assertCount(5, $this->sent('/worker/activity-tasks/at-1/admit'));
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/complete'));
    }

    /** @return iterable<string, array{?\Throwable, int}> */
    public static function laterAnswers(): iterable
    {
        yield 'the Server had started the attempt' => [null, 1];
        yield 'the Server never got the request' => [new TransportException('refused', 409, ['reason' => 'stale_activity_delivery']), 0];
    }

    #[DataProvider('laterAnswers')]
    public function testAnAdmissionWithoutAnAnswerIsRepeatedAfterTheReservation(?\Throwable $second, int $runs): void
    {
        $this->activityPolls = [static fn (): array => self::reservation(['lease_expires_at' => self::now(0.3)])];
        $this->admits = [static function (): \Throwable {
            usleep(400_000);

            return new TransportException('timed out', transientConnectionFailure: true);
        }, ...($second === null ? [] : [$second])];
        $this->runWorker($this->client());

        self::assertCount(2, $this->sent('/worker/activity-tasks/at-1/admit'));
        self::assertCount($runs, $this->sent('/worker/activity-tasks/at-1/complete'));
    }

    /** @return iterable<string, array{string}> */
    public static function refusals(): iterable
    {
        yield 'stale delivery' => ['stale_activity_delivery'];
        yield 'cancelled' => ['activity_delivery_cancelled'];
        yield 'deadline expired' => ['activity_deadline_expired'];
    }

    #[DataProvider('refusals')]
    public function testARefusedAdmissionAbandonsTheDeliveryWithoutRunningIt(string $reason): void
    {
        $this->activityPolls = [self::reservation()];
        $this->admits = [new TransportException('refused', 409, ['reason' => $reason])];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertNull($seen);
        self::assertCount(1, $this->sent('/worker/activity-tasks/at-1/admit'));
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/complete'));
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/fail'));
    }

    public function testAnExpiredReservationIsNeitherAdmittedNorRun(): void
    {
        $poll = self::reservation();
        $poll['task']['lease_expires_at'] = self::now(0.000001 - 5);
        $poll['server_time'] = self::now(-5);
        $this->activityPolls = [$poll];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertNull($seen);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/admit'));
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/complete'));
    }

    public function testAReservationShorterThanItsPollIsAdmittedAndRun(): void
    {
        $this->activityPolls = [static function (): array {
            usleep(2_500_000);

            return self::reservation(['lease_expires_at' => self::now(2)]);
        }];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertSame(['b', 'a'], $seen);
        self::assertCount(1, $this->sent('/worker/activity-tasks/at-1/complete'));
    }

    public function testAReservationOfASecondIsAdmittedAndRun(): void
    {
        // The Server reserves an activity for a third of the time that a cleanup has left.
        $this->activityPolls = [static fn (): array => self::reservation(['lease_expires_at' => self::now(0.9)])];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertSame(['b', 'a'], $seen);
        self::assertCount(1, $this->sent('/worker/activity-tasks/at-1/admit'));
        self::assertCount(1, $this->sent('/worker/activity-tasks/at-1/complete'));
    }

    public function testADrainingWorkerReleasesTheReservationInsteadOfRunningIt(): void
    {
        $this->activityPolls = [self::reservation()];
        $this->stopOnPoll = true;
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertNull($seen);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/admit'));
        $release = $this->sent('/worker/activity-tasks/at-1/release');
        self::assertCount(1, $release);
        self::assertSame(['activity_attempt_id' => '01JTESTATTEMPT000000000001', 'lease_owner' => 'worker-1',
            'registration_token' => self::TOKEN], $release[0]['body']);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/fail'));
    }

    public function testAnInvalidGrantSkipsTheAttemptAndKeepsTheWorkerRunning(): void
    {
        $this->activityPolls = [self::reservation()];
        $this->admits = [['task_id' => 'at-1', 'activity_attempt_id' => '01JTESTATTEMPT000000000001',
            'lease_owner' => 'worker-1', 'attempt_number' => 2, 'outcome' => 'admitted',
            'lease_expires_at' => self::now(300), 'deadlines' => []]];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertNull($seen, 'An invalid grant must not be run.');
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/fail'));
    }

    public function testAReservationWithoutAnAcknowledgedRegistrationIsNotRun(): void
    {
        $this->receiptCapabilities = [];
        $this->activityPolls = [self::reservation()];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertNull($seen);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/admit'));
    }

    public function testAnOrdinaryClaimStillRunsWithoutAdmission(): void
    {
        $poll = self::reservation();
        unset($poll['task']['admission_required']);
        $this->activityPolls = [$poll];
        $seen = null;
        $this->runWorker($this->client(), $seen);

        self::assertSame(['b', 'a'], $seen);
        self::assertSame([], $this->sent('/worker/activity-tasks/at-1/admit'));
    }

    /** @return iterable<string, array{string, array<string, mixed>}> */
    public static function invalidReceipts(): iterable
    {
        yield 'another worker' => ['another worker', ['worker_id' => 'worker-9']];
        yield 'another namespace' => ['another namespace', ['namespace' => 'other']];
        yield 'another queue' => ['another queue', ['task_queue' => 'other']];
        yield 'no token' => ['no token', ['registration_token' => null]];
        yield 'malformed token' => ['malformed token', ['registration_token' => 'ABC']];
        yield 'not registered' => ['not registered', ['registered' => false]];
    }

    /** @param array<string, mixed> $receipt */
    #[DataProvider('invalidReceipts')]
    public function testAnAdvertisedReceiptThatIsNotThisRegistrationIsRefused(string $case, array $receipt): void
    {
        $this->receipt = $receipt;
        $client = $this->client();
        try {
            $client->registerWorker('worker-1', 'q', [], ['echo'], capabilities: [ActivityDelivery::CAPABILITY]);
            self::fail($case.' must be refused.');
        } catch (ServerException $error) {
            self::assertSame('invalid_activity_delivery_registration', $error->reason, $case);
        }
        self::assertNull($client->activityDeliveryRegistrationToken('worker-1'));
    }

    /** @return iterable<string, array{mixed}> */
    public static function unadvertised(): iterable
    {
        yield 'absent' => [[]];
        yield 'unsupported' => [[ActivityDelivery::CAPABILITY => ['supported' => false, 'version' => 1]]];
        yield 'unknown version' => [[ActivityDelivery::CAPABILITY => ['supported' => true, 'version' => 2]]];
        yield 'boolean' => [[ActivityDelivery::CAPABILITY => true]];
    }

    #[DataProvider('unadvertised')]
    public function testOnlyAnExactVersion1DescriptorAcknowledgesTheFlag(array $capabilities): void
    {
        $this->receiptCapabilities = $capabilities;
        $client = $this->client();
        $client->registerWorker('worker-1', 'q', [], ['echo'], capabilities: [ActivityDelivery::CAPABILITY]);
        self::assertNull($client->activityDeliveryRegistrationToken('worker-1'));
    }

    public function testTheTokenIsKeptOnlyWhileTheRegistrationLasts(): void
    {
        $client = $this->client();
        $client->registerWorker('worker-1', 'q', [], ['echo']);
        self::assertNull($client->activityDeliveryRegistrationToken('worker-1'), 'A low-level caller opts in by listing the flag.');
        $client->registerWorker('worker-1', 'q', [], ['echo'], capabilities: [ActivityDelivery::CAPABILITY]);
        self::assertSame(self::TOKEN, $client->activityDeliveryRegistrationToken('worker-1'));
        $client->deregisterWorkerRegistration('worker-1', self::TOKEN);
        self::assertNull($client->activityDeliveryRegistrationToken('worker-1'));
    }

    public function testLowLevelAdmitAndReleaseCheckTheirReceipts(): void
    {
        $client = $this->client();
        $client->registerWorker('worker-1', 'q', [], ['echo'], capabilities: [ActivityDelivery::CAPABILITY]);
        $grant = $client->admitActivityTask('at-1', '01JTESTATTEMPT000000000001', 'worker-1');
        self::assertSame('admitted', $grant['outcome']);
        self::assertSame('released', $client->releaseActivityTask('at-1', '01JTESTATTEMPT000000000001', 'worker-1')['outcome']);

        $this->admits = [['task_id' => 'at-1', 'activity_attempt_id' => 'another', 'lease_owner' => 'worker-1', 'outcome' => 'admitted']];
        try {
            $client->admitActivityTask('at-1', '01JTESTATTEMPT000000000001', 'worker-1');
            self::fail('A receipt for another attempt must be refused.');
        } catch (ServerException $error) {
            self::assertSame('invalid_activity_delivery_receipt', $error->reason);
        }

        $this->expectException(\InvalidArgumentException::class);
        $client->admitActivityTask('at-1', '01JTESTATTEMPT000000000001', 'worker-9');
    }

    /** @return iterable<string, array{string, bool, bool}> case => [case, lists v2, sends the token] */
    public static function argumentCases(): iterable
    {
        yield 'advertised and confirmed' => ['advertised and confirmed', true, true];
        yield 'not opted in' => ['not opted in', false, false];
        yield 'v2 advertised as version 1' => ['v2 advertised as version 1', false, false];
        yield 'no provisional delivery advertised' => ['no provisional delivery advertised', false, false];
        yield 'receipt withdraws arguments' => ['receipt withdraws arguments', true, false];
        yield 'receipt withdraws provisional delivery' => ['receipt withdraws provisional delivery', true, false];
        yield 'receipt does not list v2' => ['receipt does not list v2', true, false];
    }

    #[DataProvider('argumentCases')]
    public function testAvroJsonArgumentsNeedTheOptInV2AndAConfirmedProvisionalRegistration(string $case, bool $listed, bool $token): void
    {
        $this->capabilities = match ($case) {
            'v2 advertised as version 1' => self::DELIVERY + [AvroJsonPayloads::ACTIVITY_ARGUMENTS => ['supported' => true, 'version' => 1]],
            'no provisional delivery advertised' => self::ARGUMENTS,
            default => self::DELIVERY + self::ARGUMENTS,
        };
        $this->receiptCapabilities = match ($case) {
            'receipt withdraws arguments' => self::DELIVERY,
            'receipt withdraws provisional delivery' => self::ARGUMENTS,
            default => null,
        };
        if ($case === 'receipt does not list v2') {
            $this->receipt = ['capabilities' => [ActivityDelivery::CAPABILITY]];
        }
        $client = $this->client($case !== 'not opted in');
        $client->registerWorker('worker-1', 'q', [], ['echo'], capabilities: [ActivityDelivery::CAPABILITY]);
        $capabilities = $this->sent('/worker/register')[0]['body']['capabilities'];
        self::assertSame($listed, in_array(AvroJsonPayloads::ACTIVITY_ARGUMENTS, $capabilities, true));
        $client->pollActivityTaskResponse('worker-1', 'q', 0);
        $client->pollActivityTaskResponse('worker-2', 'q', 0);
        self::assertSame($token ? self::TOKEN : null, $this->sent('/worker/activity-tasks/poll')[0]['body']['registration_token'] ?? null);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/activity-tasks/poll')[1]['body']);
        // The arguments token never reaches workflow-task polls, which have their own W2 registration.
        $client->pollWorkflowTaskResponse('worker-1', 'q', 0);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/workflow-tasks/poll')[0]['body']);
    }

    public function testArgumentsNeedProvisionalDeliveryInTheRegistration(): void
    {
        $client = $this->client(true);
        $client->registerWorker('worker-1', 'q', [], ['echo']);
        self::assertNotContains(AvroJsonPayloads::ACTIVITY_ARGUMENTS, $this->sent('/worker/register')[0]['body']['capabilities']);
    }

    public function testAnAvroJsonArgumentReachesTheActivityInMemberOrderAndAsTheStoredBinary(): void
    {
        $codec = new AvroPayloadCodec();
        $blob = $codec->encode([['b' => 1, 'a' => 2]]);
        $this->activityPolls = [self::reservation(arguments: ['codec' => 'avro-json', 'value' => AvroJsonCodec::blobToDatum($blob)])];
        $seen = null;
        $this->runWorker($this->client(true), $seen);

        $capabilities = $this->sent('/worker/register')[0]['body']['capabilities'];
        self::assertContains(AvroJsonPayloads::ACTIVITY_ARGUMENTS, $capabilities);
        self::assertContains(ActivityDelivery::CAPABILITY, $capabilities);
        self::assertSame(self::TOKEN, $this->sent('/worker/activity-tasks/poll')[0]['body']['registration_token'] ?? null);
        self::assertSame(['b', 'a'], $seen);
        $this->assertSame(['b', 'a'], array_keys($codec->decode($blob)[0]));
    }

    public function testTheAnchorAdvancesThePollTimeByTheLocalWaitAfterItsReply(): void
    {
        self::assertSame('2026-12-09T02:15:42.250000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.000000Z', 10.0, 10.25, ['deadlines' => []], []));
        self::assertSame('2026-12-09T02:15:43.000000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.999999Z', 5.0, 5.000001, [], []));
        self::assertNull(ActivityDelivery::admissionAnchor(null, 1.0, 2.0, [], []));
        self::assertNull(ActivityDelivery::admissionAnchor('2026-12-09T02:15:42Z', 1.0, 2.0, [], []));
        self::assertNull(ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.000000Z', 2.0, 1.0, [], []));
    }

    /** The Server that admits can be ahead of the one that answered the poll, or behind it. */
    public function testADeadlineOfTheGrantNamesTheAdmissionExactly(): void
    {
        $grant = ['deadlines' => ['heartbeat' => '2026-12-09T02:15:57.000000Z']];
        $task = ['retry_policy' => ['heartbeat_timeout' => 10]];
        self::assertSame('2026-12-09T02:15:47.000000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.000000Z', 10.0, 10.5, $grant, $task));
        self::assertSame('2026-12-09T02:15:47.000000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:49.000000Z', 10.0, 10.5, $grant, $task));
        self::assertSame('2026-12-09T02:15:47.000000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:49.000000Z', 10.0, 10.5,
                ['deadlines' => ['start_to_close' => '2026-12-09T02:15:48.000000Z']], ['retry_policy' => ['start_to_close_timeout' => 1]]));
        self::assertSame('2026-12-09T02:15:42.500000Z',
            ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.000000Z', 10.0, 10.5, $grant, []));
        self::assertNull(ActivityDelivery::admissionAnchor('2026-12-09T02:15:42.000000Z', 10.0, 10.5,
            ['deadlines' => ['heartbeat' => 'soon']], $task));
    }

    public function testTheReservationDeadlineCountsFromTheAnswer(): void
    {
        self::assertEqualsWithDelta(108.0, ActivityDelivery::reservationDeadline(
            '2026-12-09T02:15:42.000000Z', '2026-12-09T02:15:50.000000Z', 100.0), 1e-6);
        self::assertNull(ActivityDelivery::reservationDeadline('2026-12-09T02:15:42.000000Z', '2026-12-09T02:15:42.000000Z', 1.0));
        self::assertNull(ActivityDelivery::reservationDeadline('bad', '2026-12-09T02:15:42.000000Z', 1.0));
    }

    /**
     * The grant's heartbeat deadline is a full interval after admission. Anchored at the
     * poll's time it would look longer than the policy allows; anchored at the admission
     * bound, lease maintenance accepts it.
     */
    public function testLeaseMaintenanceAcceptsTheGrantOnlyAnchoredAtAdmission(): void
    {
        $task = self::reservation()['task'];
        $task['retry_policy'] = ['heartbeat_timeout' => 10];
        $task['lease_expires_at'] = '2026-12-09T02:20:42.500000Z';
        $task['deadlines'] = ['heartbeat' => '2026-12-09T02:15:52.500000Z'];
        $poll = '2026-12-09T02:15:42.000000Z';
        $clock = static fn (): float => 1000.0;
        try {
            new ActivityLeaseAuthority($task, 'default', 'worker-1', 'q', $poll, 1000.0, $clock);
            self::fail('A grant anchored at the poll must be refused.');
        } catch (WorkflowClaimRevoked $error) {
            self::assertSame('invalid_activity_claim', $error->reason);
        }
        $anchor = ActivityDelivery::admissionAnchor($poll, 999.4, 1000.0, ['deadlines' => $task['deadlines']], $task);
        self::assertSame('2026-12-09T02:15:42.500000Z', $anchor);
        $authority = new ActivityLeaseAuthority($task, 'default', 'worker-1', 'q', $anchor, 1000.0, $clock);
        self::assertGreaterThan(0, $authority->remaining());
    }
}
