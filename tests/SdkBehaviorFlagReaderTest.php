<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\UnsupportedSdkBehaviorFlag;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\SdkBehaviorFlags;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use UnexpectedValueException;

/** Worker protocol 1.24 SDK behaviour-flag reader (sdk-php#683). */
final class SdkBehaviorFlagReaderTest extends TestCase
{
    private const HEADER = 'X-Durable-Workflow-Protocol-Version';
    private const TOKEN = 'abcdef0123456789abcdef0123456789';
    private const DESCRIPTOR = ['supported' => true, 'minimum_protocol_version' => '1.24'];
    private const TRACKED = [
        'workflow_task_turns' => self::DESCRIPTOR,
        'staged_workflow_patches' => self::DESCRIPTOR,
    ];
    private const READER = ['sdk_behavior_flags_reader' => self::DESCRIPTOR];
    private const FLAG = 'php.fixture-future-order';
    private const TIMER = ['sequence' => 1, 'timer_id' => 'timer-1', 'delay_seconds' => 1];

    protected function tearDown(): void
    {
        SdkBehaviorFlags::forgetKnownFlagsForTesting();
    }

    // Registration

    public function testReaderIsOfferedWithTheTrackedTurnProfileAndAcknowledged(): void
    {
        $transport = new FakeTransport([self::discovery(self::TRACKED + self::READER), self::registration()]);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);

        $manifest = $transport->requests[1]['body']['capability_manifest'];
        self::assertSame(self::DESCRIPTOR, $manifest['sdk_behavior_flags_reader']);
        self::assertSame(self::DESCRIPTOR, $manifest['workflow_task_turns']);
        self::assertSame(self::DESCRIPTOR, $manifest['staged_workflow_patches']);
        self::assertTrue($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
        self::assertTrue($client->sdkBehaviorFlagReaderNegotiated('worker', 'queue'));
        self::assertFalse($client->sdkBehaviorFlagReaderNegotiated('worker', 'other-queue'));
    }

    /** @return iterable<string, array{array<string, mixed>, list<string>|null}> */
    public static function registrationsWithoutTheReader(): iterable
    {
        yield 'no supported patch IDs, so no tracked turns' => [self::TRACKED + self::READER, null];
        yield 'server without staged patches' => [['workflow_task_turns' => self::DESCRIPTOR] + self::READER, []];
        yield 'server without the reader' => [self::TRACKED, []];
        yield 'reader at another protocol' => [self::TRACKED + ['sdk_behavior_flags_reader' => [
            'supported' => true, 'minimum_protocol_version' => '1.25']], []];
        yield 'reader unsupported' => [self::TRACKED + ['sdk_behavior_flags_reader' => [
            'supported' => false, 'minimum_protocol_version' => '1.24']], []];
    }

    /**
     * @param array<string, mixed> $discovered
     * @param list<string>|null $patchIds
     */
    #[DataProvider('registrationsWithoutTheReader')]
    public function testReaderIsNotOfferedWithoutTheTrackedTurnProfileOrDiscovery(array $discovered, ?array $patchIds): void
    {
        $registration = self::registration();
        $registration['server_capabilities'] = array_intersect_key($discovered, self::TRACKED) === self::TRACKED
            ? self::TRACKED : [];
        if ($registration['server_capabilities'] === []) {
            $registration['protocol_version'] = '1.20';
        }
        $responses = $patchIds === null ? [$registration] : [self::discovery($discovered), $registration];
        $transport = new FakeTransport($responses);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: $patchIds);

        $manifest = end($transport->requests)['body']['capability_manifest'];
        self::assertArrayNotHasKey('sdk_behavior_flags_reader', $manifest);
        self::assertFalse($client->sdkBehaviorFlagReaderNegotiated('worker', 'queue'));
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function acknowledgementsWithoutTheReader(): iterable
    {
        yield 'reader omitted' => [['server_capabilities' => self::TRACKED]];
        yield 'reader refused' => [['server_capabilities' => self::TRACKED + ['sdk_behavior_flags_reader' => [
            'supported' => false, 'minimum_protocol_version' => '1.24']]]];
        yield 'tracked profile refused' => [['server_capabilities' => self::READER]];
        yield 'legacy protocol' => [['protocol_version' => '1.20']];
    }

    /** @param array<string, mixed> $override */
    #[DataProvider('acknowledgementsWithoutTheReader')]
    public function testAnOfferedReaderThatIsNotAcknowledgedFailsRegistration(array $override): void
    {
        $transport = new FakeTransport([self::discovery(self::TRACKED + self::READER), array_replace(self::registration(), $override)]);
        $client = new Client('https://runtime.test', transport: $transport);

        try {
            $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);
            self::fail('An unacknowledged reader offer must fail registration.');
        } catch (ServerException $error) {
            self::assertSame('sdk_behavior_flags_reader_registration_mismatch', $error->reason);
        }
        self::assertFalse($client->sdkBehaviorFlagReaderNegotiated('worker', 'queue'));
        self::assertFalse($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
    }

    public function testAReplacementRegistrationNegotiatesTheReaderAgain(): void
    {
        $transport = new FakeTransport([
            self::discovery(self::TRACKED + self::READER), self::registration(),
            self::discovery(self::TRACKED), array_replace(self::registration(), ['server_capabilities' => self::TRACKED]),
        ]);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);
        self::assertTrue($client->sdkBehaviorFlagReaderNegotiated('worker', 'queue'));
        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);
        self::assertFalse($client->sdkBehaviorFlagReaderNegotiated('worker', 'queue'));
        self::assertTrue($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
    }

    // Activation validation

    /** @return iterable<string, array{list<array<string, mixed>>, list<array<string, mixed>>}> */
    public static function invalidActivations(): iterable
    {
        $turns = [self::turn(1, 1, 3), self::turn(2, 4, 5)];
        $with = static fn (array $payload, int $sequence = 2): array => self::history(
            array_replace(self::activation(1, 2, [self::FLAG]), ['sequence' => $sequence, 'payload' => $payload]),
        );
        $valid = ['schema_version' => 1, 'turn_sequence' => 1, 'effective_history_sequence' => 2,
            'added_sdk_behavior_flags' => [self::FLAG]];
        yield 'no recorded turns' => [self::history(self::activation(1, 2, [self::FLAG])), []];
        yield 'unknown schema version' => [$with(['schema_version' => 2] + $valid), $turns];
        yield 'missing schema version' => [$with(array_diff_key($valid, ['schema_version' => true])), $turns];
        yield 'turn zero' => [$with(['turn_sequence' => 0] + $valid), $turns];
        yield 'turn beyond the snapshot' => [$with(['turn_sequence' => 3] + $valid), $turns];
        yield 'string turn' => [$with(['turn_sequence' => '1'] + $valid), $turns];
        yield 'cut is not the event sequence' => [$with(['effective_history_sequence' => 3] + $valid), $turns];
        yield 'empty additions' => [$with(['added_sdk_behavior_flags' => []] + $valid), $turns];
        yield 'additions are an object' => [$with(['added_sdk_behavior_flags' => ['id' => self::FLAG]] + $valid), $turns];
        yield 'blank ID' => [$with(['added_sdk_behavior_flags' => ['']] + $valid), $turns];
        yield 'padded ID' => [$with(['added_sdk_behavior_flags' => [' php.padded']] + $valid), $turns];
        yield 'non-string ID' => [$with(['added_sdk_behavior_flags' => [7]] + $valid), $turns];
        yield 'repeated ID in one activation' => [$with(['added_sdk_behavior_flags' => [self::FLAG, self::FLAG]] + $valid), $turns];
        yield 'activation emitted by the open turn' => [
            $with(['turn_sequence' => 2, 'effective_history_sequence' => 2] + $valid),
            [self::turn(1, 1, 1), self::turn(2, 1, null)],
        ];
        yield 'activation at the emitting turn start' => [$with($valid), [self::turn(1, 2, 3), self::turn(2, 4, 5)]];
        yield 'activation after the emitting turn' => [$with($valid), [self::turn(1, 0, 1), self::turn(2, 1, 5)]];
        yield 'successor starts before the cut' => [
            $with(['turn_sequence' => 1] + $valid),
            [self::turn(1, 1, 3), self::turn(2, 1, 5)],
        ];
        yield 'out of order event sequence' => [$with($valid, 7), $turns];
        $twice = self::history(self::activation(1, 2, [self::FLAG]), self::activation(1, 3, [self::FLAG]));
        yield 'ID activated twice in one run' => [$twice, [self::turn(1, 1, 4), self::turn(2, 5, 5)]];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<array<string, mixed>> $turns
     */
    #[DataProvider('invalidActivations')]
    public function testInvalidActivationsAreHistoryValidityFaults(array $history, array $turns): void
    {
        $this->expectException(UnexpectedValueException::class);
        SdkBehaviorFlags::read($history, $turns); // @phpstan-ignore argument.type
    }

    public function testValidActivationsApplyOnlyToTurnsAfterTheirEmittingTurn(): void
    {
        $history = self::history(
            self::activation(1, 2, ['php.a', 'php.b']),
            ['sequence' => 3, 'event_type' => 'TimerScheduled', 'payload' => self::TIMER],
            ['sequence' => 4, 'event_type' => 'TimerFired', 'payload' => self::TIMER],
            self::activation(2, 5, ['php.c']),
        );
        $flags = SdkBehaviorFlags::read($history, [self::turn(1, 1, 3), self::turn(2, 4, 5), self::turn(3, 5, null)]);

        self::assertNotNull($flags);
        self::assertSame([], $flags->effectiveAt(1));
        self::assertSame(['php.a', 'php.b'], $flags->effectiveAt(2));
        self::assertSame(['php.a', 'php.b', 'php.c'], $flags->effectiveAt(3));
        self::assertNull(SdkBehaviorFlags::read(self::history(), []));
    }

    // Live workflow claims

    public function testAnUnknownEffectiveFlagIsReleasedBeforeAnyWorkflowCode(): void
    {
        $run = self::runWorker(self::flaggedClaim(), release: static fn (array $body): array => self::receipt());

        self::assertSame(0, $run['callbacks']);
        self::assertCount(1, $run['releases']);
        $release = $run['releases'][0];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/fail', $release['uri']);
        self::assertSame('1.24', $release['headers'][self::HEADER]);
        self::assertSame([
            'lease_owner' => 'worker',
            'workflow_task_attempt' => 3,
            'registration_token' => self::TOKEN,
            'sdk_behavior_flag_incompatibility' => ['flag_id' => self::FLAG, 'turn_sequence' => 2],
        ], $release['body']);
        self::assertSame([], $run['completions']);
        self::assertContains('worker.sdk_behavior_flag_released', array_column($run['diagnostics'], 0));
        self::assertNotContains('worker.sdk_behavior_flag_release_unconfirmed', array_column($run['diagnostics'], 0));
    }

    /** @return iterable<string, array{\Closure(array<string, mixed>): mixed}> */
    public static function unconfirmedReleases(): iterable
    {
        foreach ([
            'other task' => ['task_id' => 'other'],
            'other run' => ['run_id' => 'other-run'],
            'other attempt' => ['workflow_task_attempt' => 2],
            'not released' => ['outcome' => 'failed'],
            'not recorded' => ['recorded' => false],
            'patch reason' => ['reason' => 'unsupported_workflow_patch'],
        ] as $name => $change) {
            yield "receipt with {$name}" => [static fn (array $body): array => array_replace(self::receipt(), $change)];
        }
        yield 'receipt missing the run' => [static fn (array $body): array => array_diff_key(self::receipt(), ['run_id' => true])];
        yield 'conflict' => [static fn (array $body): ServerException => new ServerException(
            'stale', 409, 'stale_sdk_behavior_flag_release', ['task_id' => 'claim'])];
        yield 'transport failure' => [static fn (array $body): TransportException => new TransportException('reset')];
    }

    /** @param \Closure(array<string, mixed>): mixed $release */
    #[DataProvider('unconfirmedReleases')]
    public function testAnUnconfirmedOrInvalidReleaseIsNotAnOrdinaryTaskFailure(\Closure $release): void
    {
        $run = self::runWorker(self::flaggedClaim(), release: $release);

        self::assertSame(0, $run['callbacks']);
        self::assertCount(1, $run['releases']);
        self::assertSame([], $run['failures'], 'An unconfirmed release must not report a task failure.');
        self::assertSame([], $run['completions']);
        self::assertContains('worker.sdk_behavior_flag_release_unconfirmed', array_column($run['diagnostics'], 0));
    }

    public function testTheClientChecksEveryReleaseReceiptField(): void
    {
        foreach (['task_id' => 'x', 'run_id' => 'x', 'workflow_task_attempt' => 9, 'outcome' => 'x', 'recorded' => false,
            'reason' => 'x'] as $field => $value) {
            $transport = new FakeTransport([self::discovery(self::TRACKED + self::READER), self::registration(),
                array_replace(self::receipt(), [$field => $value])]);
            $client = new Client('https://runtime.test', transport: $transport);
            $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);
            try {
                $client->releaseUnsupportedSdkBehaviorFlag('claim', 'run', 'worker', 3, self::TOKEN, self::FLAG, 2);
                self::fail("A receipt with a wrong {$field} must be refused.");
            } catch (ServerException $error) {
                self::assertSame('invalid_sdk_behavior_flag_release_receipt', $error->reason);
            }
        }
        $client = new Client('https://runtime.test', transport: new FakeTransport());
        $this->expectException(\InvalidArgumentException::class);
        $client->releaseUnsupportedSdkBehaviorFlag('claim', 'run', 'worker', 3, self::TOKEN, self::FLAG, 2);
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function mismatchedEffectiveSets(): iterable
    {
        yield 'claim omits the effective flag' => [array_replace(self::flaggedClaim(), ['effective_sdk_behavior_flags' => []])];
        yield 'claim names another flag' => [array_replace(self::flaggedClaim(), ['effective_sdk_behavior_flags' => ['php.other']])];
        $ordinary = self::ordinaryClaim();
        yield 'claim names a flag the history never activated' => [
            array_replace($ordinary, ['effective_sdk_behavior_flags' => [self::FLAG]]),
        ];
        yield 'claim repeats a flag' => [array_replace(self::flaggedClaim(), ['effective_sdk_behavior_flags' => [self::FLAG, self::FLAG]])];
        $emitter = self::flaggedClaim();
        $emitter['workflow_task_turns'][1] = $emitter['workflow_task_turn'] = self::turn(2, 2, null);
        yield 'turn starts inside the emitting turn' => [$emitter];
    }

    /** @param array<string, mixed> $claim */
    #[DataProvider('mismatchedEffectiveSets')]
    public function testTheEffectiveSetMustMatchTheClaim(array $claim): void
    {
        SdkBehaviorFlags::registerKnownFlagForTesting(self::FLAG);
        $run = self::runWorker($claim, release: static function (array $body): never { self::fail('A mismatch is not a release.'); });

        self::assertSame(0, $run['callbacks']);
        self::assertSame([], $run['releases']);
        self::assertSame([], $run['completions']);
        // The SDK handles invalid tracked history by abandoning the claim.
        self::assertCount(1, $run['failures']);
        self::assertSame(Worker\WorkflowClaimAborted::class, $run['failures'][0]['failure']['type']);
    }

    public function testAKnownFlagReplaysAndCompletesTheLiveTurn(): void
    {
        SdkBehaviorFlags::registerKnownFlagForTesting(self::FLAG);
        $run = self::runWorker(self::flaggedClaim(), release: static function (array $body): never { self::fail('A known flag is not released.'); });

        self::assertSame(1, $run['callbacks']);
        self::assertSame([], $run['releases']);
        self::assertSame(['complete_workflow'], array_column($run['completions'][0], 'type'));
        self::assertSame([false, true], (new AvroPayloadCodec())->decodeEnvelope($run['completions'][0][0]['result']));
    }

    public function testOrdinaryHistoryStillCompletesOnAReader(): void
    {
        $run = self::runWorker(self::ordinaryClaim(), release: static function (array $body): never { self::fail('Nothing to release.'); });

        self::assertSame(1, $run['callbacks']);
        self::assertSame(['complete_workflow'], array_column($run['completions'][0], 'type'));
    }

    public function testAnActivationWithoutALiveTurnIsNotReplayed(): void
    {
        $claim = self::flaggedClaim();
        unset($claim['workflow_task_turn'], $claim['workflow_task_turns'], $claim['workflow_task_turn_inputs'],
            $claim['workflow_task_pending_input'], $claim['effective_sdk_behavior_flags']);
        $run = self::runWorker($claim, release: static function (array $body): never { self::fail('Not a reader claim.'); });

        self::assertSame(0, $run['callbacks']);
        self::assertSame([], $run['completions']);
        self::assertSame(Worker\WorkflowClaimAborted::class, $run['failures'][0]['failure']['type']);
    }

    // Replay

    public function testATestRegisteredKnownFlagAppliesOnlyToTurnsAfterItsActivation(): void
    {
        SdkBehaviorFlags::registerKnownFlagForTesting(self::FLAG);
        $replayer = new Replayer(new AvroPayloadCodec());
        $observed = [];
        $workflow = static function (WorkflowContext $context) use ($replayer, &$observed): string {
            $observed[] = $replayer->sdkBehaviorFlag(self::FLAG);
            $context->sleep(1);
            $observed[] = $replayer->sdkBehaviorFlag(self::FLAG);
            $context->sleep(1);
            $observed[] = $replayer->sdkBehaviorFlag(self::FLAG);

            return 'done';
        };
        $second = ['sequence' => 2, 'timer_id' => 'timer-2', 'delay_seconds' => 1];
        // Turn 2 records the activation, so only turn 3 runs with the flag.
        $history = self::history(
            ['sequence' => 2, 'event_type' => 'TimerScheduled', 'payload' => self::TIMER],
            ['sequence' => 3, 'event_type' => 'TimerFired', 'payload' => self::TIMER],
            self::activation(2, 4, [self::FLAG]),
            ['sequence' => 5, 'event_type' => 'TimerScheduled', 'payload' => $second],
            ['sequence' => 6, 'event_type' => 'TimerFired', 'payload' => $second],
            ['sequence' => 7, 'event_type' => 'WorkflowCompleted', 'payload' => []],
        );
        $task = [
            'workflow_task_turns' => [self::turn(1, 1, 2), self::turn(2, 3, 5), self::turn(3, 6, 7)],
            'workflow_task_turn_inputs' => [['history_sequence' => 3, 'turn_sequence' => 2], ['history_sequence' => 6, 'turn_sequence' => 3]],
        ];

        $commands = $replayer->replay($workflow, $history, [], 'queue', $task)->commands;

        self::assertSame([false, false, true], $observed);
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertFalse($replayer->sdkBehaviorFlag('php.never-activated'));

        // The same history without the activation replays the same commands, all without the flag.
        $observed = [];
        $ordinary = array_values(array_filter($history, static fn (array $event): bool => !SdkBehaviorFlags::isActivation($event)));
        foreach ($ordinary as $index => $event) {
            $ordinary[$index]['sequence'] = $index + 1;
        }
        $plain = $replayer->replay($workflow, $ordinary, [], 'queue', [
            'workflow_task_turns' => [self::turn(1, 1, 2), self::turn(2, 3, 4), self::turn(3, 5, 6)],
            'workflow_task_turn_inputs' => [['history_sequence' => 3, 'turn_sequence' => 2], ['history_sequence' => 5, 'turn_sequence' => 3]],
        ])->commands;
        self::assertSame([false, false, false], $observed);
        self::assertSame($commands, $plain);
    }

    public function testOfflineReplayRaisesTheTypedErrorBeforeWorkflowCode(): void
    {
        $calls = 0;
        $workflow = self::timerWorkflow($calls);
        try {
            (new Replayer(new AvroPayloadCodec()))->replay($workflow, self::completedFlaggedHistory(), [], 'queue', self::completedTurns());
            self::fail('An unknown effective flag must stop offline replay.');
        } catch (UnsupportedSdkBehaviorFlag $error) {
            self::assertSame(self::FLAG, $error->flagId);
            self::assertSame(2, $error->turnSequence);
            self::assertSame('unsupported_sdk_behavior_flag', $error->reason);
            self::assertStringContainsString(self::FLAG, $error->getMessage());
        }
        self::assertSame(0, $calls);
    }

    public function testAnEmitterOnlyPrefixReplaysWithoutTheFlag(): void
    {
        $calls = 0;
        $prefix = array_slice(self::completedFlaggedHistory(), 0, 3);
        $replay = (new Replayer(new AvroPayloadCodec()))->replay(self::timerWorkflow($calls), $prefix, [], 'queue', [
            'workflow_task_turns' => [self::turn(1, 1, 3)], 'workflow_task_turn_inputs' => [],
        ]);

        self::assertSame(1, $calls);
        self::assertNull($replay->terminalFailure);
    }

    public function testAnActivationWithoutRecordedTurnsIsAHistoryValidityFault(): void
    {
        $calls = 0;
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(self::timerWorkflow($calls), self::completedFlaggedHistory(), [], 'queue');
            self::fail('An unbound activation must not replay.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('sdk_behavior_flag_history_invalid', $error->reason);
        }
        self::assertSame(0, $calls);
    }

    public function testInvalidActivationEvidenceFailsOfflineReplayAsHistoryInvalid(): void
    {
        $calls = 0;
        $history = self::completedFlaggedHistory();
        $history[1]['payload']['effective_history_sequence'] = 3;
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(self::timerWorkflow($calls), $history, [], 'queue', self::completedTurns());
            self::fail('An inconsistent boundary must not replay.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('sdk_behavior_flag_history_invalid', $error->reason);
        }
        self::assertSame(0, $calls);
    }

    // Query and update validation

    /** @return iterable<string, array{string}> */
    public static function observationKinds(): iterable
    {
        yield 'query' => ['query'];
        yield 'update validation' => ['update_validation'];
    }

    #[DataProvider('observationKinds')]
    public function testObservationsRefuseAnUnknownEffectiveFlagBeforeHandlers(string $kind): void
    {
        $run = self::runObservation($kind, self::completedFlaggedHistory(), self::completedTurns());

        self::assertSame(0, $run['callbacks']);
        self::assertCount(1, $run['refusals']);
        $failure = $run['refusals'][0]['body']['failure'];
        self::assertSame('unsupported_sdk_behavior_flag', $failure['reason']);
        self::assertStringContainsString(self::FLAG, $failure['message']);
    }

    #[DataProvider('observationKinds')]
    public function testObservationsOfAnEmitterOnlyPrefixRunTheirHandlers(string $kind): void
    {
        $run = self::runObservation($kind, array_slice(self::completedFlaggedHistory(), 0, 3), [
            'workflow_task_turns' => [self::turn(1, 1, 3)], 'workflow_task_turn_inputs' => [],
        ]);

        self::assertSame(1, $run['callbacks']);
        self::assertSame([], $run['refusals']);
    }

    #[DataProvider('observationKinds')]
    public function testObservationsWithAKnownFlagRunTheirHandlers(string $kind): void
    {
        SdkBehaviorFlags::registerKnownFlagForTesting(self::FLAG);
        $run = self::runObservation($kind, self::completedFlaggedHistory(), self::completedTurns());

        self::assertSame(1, $run['callbacks']);
        self::assertSame([], $run['refusals']);
    }

    // Support

    /**
     * @param \Closure(array<string, mixed>): mixed $release
     * @param array<string, mixed> $claim
     * @return array{callbacks: int, releases: list<array<string, mixed>>, failures: list<array<string, mixed>>,
     *     completions: list<list<array<string, mixed>>>, diagnostics: list<array{string, array<string, mixed>}>}
     */
    private static function runWorker(array $claim, \Closure $release): array
    {
        $result = ['callbacks' => 0, 'releases' => [], 'failures' => [], 'completions' => [], 'diagnostics' => []];
        $worker = null;
        $polled = false;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($claim, $release, &$result, &$worker, &$polled): mixed {
                if (str_ends_with($uri, '/cluster/info')) {
                    return self::discovery(self::TRACKED + self::READER);
                }
                if (str_ends_with($uri, '/register')) {
                    self::assertSame(self::DESCRIPTOR, $body['capability_manifest']['sdk_behavior_flags_reader'] ?? null);

                    return self::registration();
                }
                if (str_ends_with($uri, '/workflow-tasks/poll')) {
                    self::assertSame('1.24', $headers[self::HEADER]);
                    if ($polled) {
                        $worker?->requestShutdown();

                        return ['task' => null, 'poll_status' => 'empty'];
                    }
                    $polled = true;

                    return ['task' => $claim, 'poll_status' => 'leased'];
                }
                if (str_ends_with($uri, '/poll')) {
                    return ['task' => null, 'poll_status' => 'empty'];
                }
                if (str_ends_with($uri, '/workflow-tasks/claim/heartbeat')) {
                    return ['renewed' => true] + $claim;
                }
                if (str_ends_with($uri, '/workflow-tasks/claim/fail')) {
                    if (array_key_exists('sdk_behavior_flag_incompatibility', $body ?? [])) {
                        $result['releases'][] = ['uri' => $uri, 'headers' => $headers, 'body' => $body];
                        $worker?->requestShutdown();

                        return $release($body ?? []);
                    }
                    $result['failures'][] = $body;
                    $worker?->requestShutdown();

                    return ['task_id' => 'claim', 'workflow_task_attempt' => 3, 'recorded' => true];
                }
                if (str_ends_with($uri, '/workflow-tasks/claim/complete')) {
                    $result['completions'][] = $body['commands'] ?? [];
                    $worker?->requestShutdown();

                    return ['completed' => true, 'task_id' => 'claim'];
                }
                if (str_ends_with($uri, '/deregister')) {
                    return ['worker_id' => 'worker', 'registration_token' => self::TOKEN,
                        'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
                }

                throw new \RuntimeException("Unexpected request {$method} {$uri}.");
            });
        $worker = new Worker(new Client('https://runtime.test', transport: $transport), 'queue', workerId: 'worker',
            diagnosticListener: static function (string $event, array $context) use (&$result): void {
                $result['diagnostics'][] = [$event, $context];
            }, supportedPatchIds: []);
        $worker->registerWorkflow('flow', static function (WorkflowContext $context) use (&$result): array {
            ++$result['callbacks'];
            $before = $context->isReplaying();
            $context->sleep(1);

            return [!$before, true];
        });

        $worker->run(0);

        return $result;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $turns
     * @return array{callbacks: int, refusals: list<array<string, mixed>>}
     */
    private static function runObservation(string $kind, array $history, array $turns): array
    {
        $result = ['callbacks' => 0, 'refusals' => []];
        [$idField, $attemptField] = $kind === 'query'
            ? ['query_task_id', 'query_task_attempt'] : ['update_validation_task_id', 'update_validation_attempt'];
        $task = [
            $idField => 'observe', $attemptField => 1, 'task_kind' => $kind, 'lease_owner' => 'worker',
            'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_type' => 'flow', 'query_name' => 'status',
            'update_name' => 'advance', 'payload_codec' => 'avro', 'last_history_sequence' => count($history),
            'history_events' => $history,
        ] + $turns;
        $worker = null;
        $delivered = false;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($kind, $task, &$result, &$worker, &$delivered): mixed {
                if (str_ends_with($uri, '/cluster/info')) {
                    return self::discovery(self::TRACKED + self::READER + [
                        'update_validation_tasks' => true,
                        'synchronous_update_validation' => [
                            'supported' => true, 'acceptance_boundary' => 'validator_approved',
                            'worker_capability' => 'update_validation_tasks', 'workflow_contract_field' => 'update_validators',
                            'task_poll' => ['strategy' => 'multiplexed', 'endpoint' => '/worker/workflow-tasks/poll',
                                'request_field' => 'task_kinds', 'task_kinds' => ['workflow', 'update_validation'],
                                'response_discriminator' => 'task.task_kind'],
                        ],
                    ]);
                }
                if (str_ends_with($uri, '/register')) {
                    return self::registration();
                }
                if (str_ends_with($uri, '/poll')) {
                    $path = $kind === 'query' ? '/query-tasks/poll' : '/workflow-tasks/poll';
                    if (str_ends_with($uri, $path) && !$delivered) {
                        $delivered = true;

                        return ['task' => $task, 'poll_status' => 'leased'];
                    }
                    if ($delivered) {
                        $worker?->requestShutdown();
                    }

                    return ['task' => null, 'poll_status' => 'empty'];
                }
                if (str_ends_with($uri, '/query-tasks/observe/fail') || str_ends_with($uri, '/update-validation-tasks/observe/reject')) {
                    $result['refusals'][] = ['uri' => $uri, 'body' => $body];
                    $worker?->requestShutdown();

                    return $kind === 'query' ? ['query_task_id' => 'observe', 'outcome' => 'failed']
                        : ['update_validation_task_id' => 'observe', 'update_validation_attempt' => 1, 'outcome' => 'failed'];
                }
                if (str_ends_with($uri, '/query-tasks/observe/complete') || str_ends_with($uri, '/update-validation-tasks/observe/approve')) {
                    $worker?->requestShutdown();

                    return $kind === 'query' ? ['query_task_id' => 'observe', 'outcome' => 'completed']
                        : ['update_validation_task_id' => 'observe', 'update_validation_attempt' => 1, 'outcome' => 'approved'];
                }
                if (str_ends_with($uri, '/deregister')) {
                    return ['worker_id' => 'worker', 'registration_token' => self::TOKEN,
                        'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
                }

                throw new \RuntimeException("Unexpected request {$method} {$uri}.");
            });
        $worker = new Worker(new Client('https://runtime.test', transport: $transport), 'queue',
            workerId: 'worker', supportedPatchIds: []);
        $worker->registerWorkflow('flow', static fn (WorkflowContext $context): string => 'done');
        $worker->registerQuery('flow', 'status', static function (QueryContext $context) use (&$result): string {
            ++$result['callbacks'];

            return 'ok';
        });
        $worker->registerUpdate('flow', 'advance', static fn (QueryContext $context): string => 'ok');
        $worker->registerUpdateValidator('flow', 'advance', static function (QueryContext $context) use (&$result): bool {
            ++$result['callbacks'];

            return true;
        });

        $worker->run(0);

        return $result;
    }

    /** @param int $calls */
    private static function timerWorkflow(int &$calls): \Closure
    {
        return static function (WorkflowContext $context) use (&$calls): string {
            ++$calls;
            $context->sleep(1);

            return 'done';
        };
    }

    /** @return array<string, mixed> */
    private static function flaggedClaim(): array
    {
        return [
            'task_id' => 'claim', 'workflow_task_attempt' => 3, 'lease_owner' => 'worker', 'workflow_id' => 'workflow',
            'run_id' => 'run', 'workflow_type' => 'flow', 'payload_codec' => 'avro', 'last_history_sequence' => 4,
            'history_events' => array_slice(self::completedFlaggedHistory(), 0, 4),
            'workflow_task_turn' => self::turn(2, 4, null),
            'workflow_task_turns' => [self::turn(1, 1, 3), self::turn(2, 4, null)],
            'workflow_task_turn_inputs' => [],
            'workflow_task_pending_input' => ['history_sequence' => 4, 'turn_sequence' => 2],
            'effective_sdk_behavior_flags' => [self::FLAG],
        ];
    }

    /** @return array<string, mixed> */
    private static function ordinaryClaim(): array
    {
        return array_replace(self::flaggedClaim(), [
            'last_history_sequence' => 3,
            'history_events' => self::history(
                ['sequence' => 2, 'event_type' => 'TimerScheduled', 'payload' => self::TIMER],
                ['sequence' => 3, 'event_type' => 'TimerFired', 'payload' => self::TIMER],
            ),
            'workflow_task_turn' => self::turn(2, 3, null),
            'workflow_task_turns' => [self::turn(1, 1, 2), self::turn(2, 3, null)],
            'workflow_task_pending_input' => ['history_sequence' => 3, 'turn_sequence' => 2],
            'effective_sdk_behavior_flags' => [],
        ]);
    }

    /** @return list<array<string, mixed>> */
    private static function completedFlaggedHistory(): array
    {
        return self::history(
            self::activation(1, 2, [self::FLAG]),
            ['sequence' => 3, 'event_type' => 'TimerScheduled', 'payload' => self::TIMER],
            ['sequence' => 4, 'event_type' => 'TimerFired', 'payload' => self::TIMER],
            ['sequence' => 5, 'event_type' => 'WorkflowCompleted', 'payload' => []],
        );
    }

    /** @return array<string, mixed> */
    private static function completedTurns(): array
    {
        return [
            'workflow_task_turns' => [self::turn(1, 1, 3), self::turn(2, 4, 5)],
            'workflow_task_turn_inputs' => [['history_sequence' => 4, 'turn_sequence' => 2]],
        ];
    }

    /**
     * @param array<string, mixed> ...$events
     * @return list<array<string, mixed>>
     */
    private static function history(array ...$events): array
    {
        return [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []], ...array_values($events)];
    }

    /**
     * @param list<string> $flags
     * @return array<string, mixed>
     */
    private static function activation(int $turn, int $sequence, array $flags): array
    {
        return ['sequence' => $sequence, 'event_type' => 'SdkBehaviorFlagsActivated', 'payload' => [
            'schema_version' => 1, 'turn_sequence' => $turn, 'effective_history_sequence' => $sequence,
            'added_sdk_behavior_flags' => $flags,
        ]];
    }

    /** @return array{turn_sequence: int, history_start_sequence: int, history_end_sequence: ?int} */
    private static function turn(int $sequence, int $start, ?int $end): array
    {
        return ['turn_sequence' => $sequence, 'history_start_sequence' => $start, 'history_end_sequence' => $end];
    }

    /** @return array<string, mixed> */
    private static function receipt(): array
    {
        return ['task_id' => 'claim', 'run_id' => 'run', 'workflow_task_attempt' => 3, 'outcome' => 'released',
            'recorded' => true, 'reason' => 'unsupported_sdk_behavior_flag'];
    }

    /**
     * @param array<string, mixed> $capabilities
     * @return array<string, mixed>
     */
    private static function discovery(array $capabilities): array
    {
        return ['version' => '3.77.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
    }

    /** @return array<string, mixed> */
    private static function registration(): array
    {
        return [
            'registered' => true, 'worker_id' => 'worker', 'namespace' => 'default', 'task_queue' => 'queue',
            'registration_token' => self::TOKEN, 'protocol_version' => '1.24',
            'server_capabilities' => self::TRACKED + self::READER + ['worker_deregistration_fencing' => [
                'schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
                'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600,
            ]],
        ];
    }
}
