<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowEntryArgumentsMismatch;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\AppliedMessages;
use DurableWorkflow\Worker\ArgumentCheck;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\DurableOperationHandle;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowClaimDeferred;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

final class ReplayRegressionFixture
{
    private const FIXTURE_SCHEMA = 'durable-workflow.replay-regression/v1';
    private const BOUNDED_LOCAL_FAILURE = 'golden.bounded-local-failure';

    private static int $sideEffectCalls = 0;

    /**
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function executeStagedPatchRelease(array $fixture, array $history): array
    {
        $marker = $history[1]['payload'];
        $change = $marker['change_id'];
        $version = $marker['version'];
        $transport = new class($history, $change, $version) implements Transport {
            /** @param list<array<string, mixed>> $history */
            public function __construct(
                private readonly array $history,
                private readonly string $change,
                private readonly int $version,
            ) {
            }

            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                $descriptor = ['supported' => true, 'minimum_protocol_version' => '1.24'];
                $capabilities = ['workflow_task_turns' => $descriptor, 'staged_workflow_patches' => $descriptor];
                $protocol = $headers['X-Durable-Workflow-Protocol-Version'] ?? null;
                if (str_ends_with($uri, '/cluster/info')) {
                    return ['version' => '3.82.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
                }
                if (str_ends_with($uri, '/worker/register')) {
                    return ['registered' => true, 'worker_id' => 'worker', 'task_queue' => 'queue', 'namespace' => 'default',
                        'registration_token' => str_repeat('3', 32), 'protocol_version' => '1.24',
                        'server_capabilities' => ($body['supported_patch_ids'] ?? null) === [$this->change] ? $capabilities : []];
                }
                if (str_ends_with($uri, '/workflow-tasks/poll') && $protocol === '1.24') {
                    $cut = count($this->history);
                    $opened = ['turn_sequence' => 2, 'history_start_sequence' => $cut, 'history_end_sequence' => null];
                    return ['task' => [
                        'task_id' => 'staged', 'lease_owner' => 'worker', 'workflow_task_attempt' => 2,
                        'last_history_sequence' => $cut, 'history_events' => $this->history, 'workflow_task_turn' => $opened,
                        'workflow_task_turns' => [
                            ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => $cut], $opened,
                        ],
                        'workflow_task_turn_inputs' => [],
                    ]];
                }
                if (str_ends_with($uri, '/workflow-tasks/staged/fail') && $protocol === '1.24'
                    && ($body['registration_token'] ?? null) === str_repeat('3', 32)
                    && ($body['lease_owner'] ?? null) === 'worker' && ($body['workflow_task_attempt'] ?? null) === 2
                    && ($body['failure']['change_id'] ?? null) === $this->change
                    && ($body['failure']['recorded_version'] ?? null) === $this->version
                    && ($body['failure']['reason'] ?? null) === 'unsupported_workflow_patch') {
                    return ['task_id' => 'staged', 'workflow_task_attempt' => 2, 'outcome' => 'released',
                        'recorded' => true, 'reason' => $body['failure']['reason']];
                }

                throw new RuntimeException('The staged patch claim or release used the wrong protocol or identity.');
            }
        };
        $client = new Client('https://replay.invalid', transport: $transport);
        // Pass the trailing capability positionally so older source takes the same public entry point.
        $registered = $client->registerWorker('worker', 'queue', [$fixture['workflow']['type']], [], [], 1, 1,
            null, null, null, 10, null, [$change]);
        $claim = $client->pollWorkflowTaskResponse('worker', 'queue', 0)['task'];
        $read = $client->trackedWorkflowTaskHistory($claim);
        $recorded = $read->events[1]['payload'];
        $released = $client->releaseUnsupportedWorkflowPatch($read->taskId, $claim['lease_owner'], $read->attempt,
            $registered['registration_token'], $recorded['change_id'], $recorded['version']);
        $outcome = ['type' => 'claim_deferred', 'reason' => $released['reason']];
        if ($fixture['expected'] !== $outcome) {
            throw new RuntimeException('The staged patch claim did not report the expected recoverable outcome.');
        }

        return [$outcome];
    }

    /**
     * Replay a live-recorded Native portable export of the `sdkq.flags.timer`
     * run (turn 1 sleeps one second, turn 2 returns "done") on a flag reader.
     * The ordinary state replays with no flag at any turn. In the flagged state
     * the unknown flag stops replay before workflow code, a prefix through the
     * emitting turn replays without it, and a known flag applies to turn 2 only.
     *
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeSdkBehaviorFlags(array $fixture, string $identity, mixed $export, bool $flagged): array
    {
        if (!is_array($export)) {
            throw new RuntimeException("{$identity}.workflow.input[0] must be a portable history export.");
        }
        $flag = 'php.fixture-future-order';
        $codec = new AvroPayloadCodec();
        $replayer = new Replayer($codec);
        $calls = 0;
        $observed = [];
        $workflow = static function (WorkflowContext $context) use ($replayer, $flag, &$calls, &$observed): string {
            ++$calls;
            $observed[] = $replayer->sdkBehaviorFlag($flag);
            $context->sleep(1);
            $observed[] = $replayer->sdkBehaviorFlag($flag);

            return 'done';
        };
        $json = json_encode($export, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION);
        $decode = static fn (array $commands): array => array_map(
            static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
        $outcome = [];
        if ($flagged) {
            try {
                $replayer->replayPortableHistory($workflow, $json, 'regression-corpus');
                throw new RuntimeException("{$identity} replayed an unknown effective SDK behaviour flag.");
            } catch (\DurableWorkflow\Exception\UnsupportedSdkBehaviorFlag $error) {
                $outcome = ['type' => $error->reason, 'flag_id' => $error->flagId, 'turn_sequence' => $error->turnSequence,
                    'workflow_callbacks' => $calls];
            }
            $body = $export['replay_body'];
            $emitter = $body['workflow_task_turns'][0];
            $calls = 0;
            $observed = [];
            $prefix = $replayer->replay($workflow, array_slice($body['history_events'], 0, $emitter['history_end_sequence']), [],
                'regression-corpus', ['workflow_type' => $body['workflow']['workflow_type'],
                    'workflow_task_turns' => [$emitter], 'workflow_task_turn_inputs' => []]);
            $outcome['emitter_prefix'] = ['commands' => $decode($prefix->commands), 'flag_at_turns' => $observed,
                'workflow_callbacks' => $calls];
            \DurableWorkflow\Worker\SdkBehaviorFlags::registerKnownFlagForTesting($flag);
        }
        try {
            $calls = 0;
            $observed = [];
            $commands = $decode($replayer->replayPortableHistory($workflow, $json, 'regression-corpus')->commands);
        } finally {
            \DurableWorkflow\Worker\SdkBehaviorFlags::forgetKnownFlagsForTesting();
        }
        if (!$flagged) {
            if ($observed !== [false, false]) {
                throw new RuntimeException("{$identity} saw an SDK behaviour flag in ordinary history.");
            }
            self::assertMatches($fixture['command_sequence'], $commands, "{$identity}.command_sequence");
            self::assertMatches($fixture['expected'], $commands[0] ?? [], "{$identity}.expected");

            return $commands;
        }
        if ($commands !== [['type' => 'complete_workflow', 'result' => 'done']]) {
            throw new RuntimeException("{$identity} did not complete with the flag registered as known.");
        }
        // The refusal is this fixture's outcome; the known-flag replay is part of its evidence.
        $outcome += ['known_flag_at_turns' => $observed];
        self::assertMatches($fixture['command_sequence'], [$outcome], "{$identity}.command_sequence");
        self::assertMatches($fixture['expected'], $outcome, "{$identity}.expected");

        return [$outcome];
    }

    /** @return list<array<string, mixed>> */
    public static function executeFile(string $path): array
    {
        $fixture = json_decode(
            (string) file_get_contents($path),
            true,
            flags: JSON_THROW_ON_ERROR,
        );
        if (!is_array($fixture)) {
            throw new RuntimeException("Replay fixture {$path} must be a JSON object.");
        }

        return self::execute($fixture);
    }

    /**
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    public static function execute(array $fixture): array
    {
        $identity = is_string($fixture['id'] ?? null) ? $fixture['id'] : '<unnamed>';
        if (($fixture['fixture_schema'] ?? null) !== self::FIXTURE_SCHEMA) {
            throw new RuntimeException("{$identity}.fixture_schema is unsupported.");
        }

        $bindings = $fixture['bindings'] ?? null;
        if (!is_array($bindings) || !in_array('php', $bindings, true)) {
            throw new RuntimeException("{$identity}.bindings must include php.");
        }

        $workflow = $fixture['workflow'] ?? null;
        if (!is_array($workflow)) {
            throw new RuntimeException("{$identity}.workflow must be an object.");
        }
        $workflowType = $workflow['type'] ?? null;
        if (!is_string($workflowType) || $workflowType === '') {
            throw new RuntimeException("{$identity}.workflow.type must be a non-empty string.");
        }
        $input = $workflow['input'] ?? [];
        if (!is_array($input) || !array_is_list($input)) {
            throw new RuntimeException("{$identity}.workflow.input must be a list.");
        }
        if ($workflowType === 'golden.entry-avro-maps') {
            $input = array_map((new AvroPayloadCodec())->decode(...), $input);
        }

        if ($workflowType === 'golden.portable-tracked-activity-causes') {
            $codec = new AvroPayloadCodec();
            $handler = static function (WorkflowContext $context, string $name) use ($codec): array {
                try {
                    $context->activity('settle', [$name]);
                    throw new RuntimeException('Expected a recorded activity failure.');
                } catch (ActivityFailed $failure) {
                    return [
                        'name' => $name,
                        'type' => $failure->failureType,
                        'message' => $failure->getMessage(),
                        'retry_stopped' => $failure->nonRetryable,
                        'detail' => $codec->decodeEnvelope($failure->failure['exception']['details']),
                        'causes' => array_map(
                            static fn (ActivityFailureCause $cause): array => [$cause->failureType, $cause->message],
                            $failure->causes(),
                        ),
                    ];
                }
            };
            $replay = (new Replayer($codec))->replayPortableHistory($handler,
                json_encode($input[0], JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION),
                'regression-corpus', 'published-sdk-replay-fixture');
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $replay->commands);
            self::assertMatches($fixture['command_sequence'], $commands, "{$identity}.command_sequence");
            self::assertMatches($fixture['expected'], $commands[0] ?? [], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.sdk-behavior-flags-ordinary' || $workflowType === 'golden.sdk-behavior-flags-flagged') {
            return self::executeSdkBehaviorFlags($fixture, $identity, $input[0] ?? null,
                $workflowType === 'golden.sdk-behavior-flags-flagged');
        }

        $history = $fixture['history'] ?? [];
        if (!is_array($history) || !array_is_list($history)) {
            throw new RuntimeException("{$identity}.history must be a list.");
        }
        if (array_key_exists('history', $fixture) && $history === []) {
            throw new RuntimeException("{$identity}.history must not be empty.");
        }

        if (in_array($workflowType, [NativeCancellationScopeScenario::PARENT, NativeCancellationScopeScenario::UPDATED], true)) {
            $commands = NativeCancellationScopeScenario::replay($history, $input,
                ['workflow_type' => $workflowType, ...(is_array($workflow['task'] ?? null) ? $workflow['task'] : [])]);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === AheadOfTheTaskScenario::WORKFLOW) {
            $commands = AheadOfTheTaskScenario::replay($history, $input, ['workflow_type' => $workflowType, ...$workflow['task']]);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }
        if ($workflowType === CancelledScopeStepScenario::WORKFLOW) {
            $commands = CancelledScopeStepScenario::replay(CancelledScopeStepScenario::saga(...), $history, $input, ['workflow_type' => $workflowType, ...$workflow['task']])->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => array_map(static fn (array $command): array =>
                array_intersect_key($command, ['type' => 1, 'activity_type' => 1, 'cancellation_scope_id' => 1]), $commands)], "{$identity}.expected");

            return $commands;
        }
        if ($workflowType === NativeShieldedScopeScenario::WORKFLOW) {
            $commands = NativeShieldedScopeScenario::replay($history, $input, ['workflow_type' => $workflowType, ...$workflow['task']]);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }
        if ($workflowType === NativeScopeLeaveScenario::WORKFLOW) {
            $commands = NativeScopeLeaveScenario::replay($history, $input, ['workflow_type' => $workflowType, ...$workflow['task']]);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === NativeCancellationScopeWaitScenario::WORKFLOW) {
            $commands = NativeCancellationScopeWaitScenario::replay($history, $input,
                ['workflow_type' => $workflowType, ...(is_array($workflow['task'] ?? null) ? $workflow['task'] : [])]);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if (in_array($workflowType, [NativeHistoryBudgetScenario::BUDGET, NativeHistoryBudgetScenario::CLEANUP,
            NativeHistoryBudgetScenario::PARENT], true)) {
            $task = ['workflow_type' => $workflowType, ...(is_array($workflow['task'] ?? null) ? $workflow['task'] : [])];
            $commands = NativeHistoryBudgetScenario::replay($workflowType, $history, $input, $task);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === NativeScopedAbandonScenario::WORKFLOW || $workflowType === NativeSelectionPairScenario::WORKFLOW) {
            $task = ['workflow_type' => $workflowType, ...(is_array($workflow['task'] ?? null) ? $workflow['task'] : [])];
            $commands = $workflowType === NativeScopedAbandonScenario::WORKFLOW
                ? NativeScopedAbandonScenario::replay($history, $input, $task)
                : NativeSelectionPairScenario::replay($history, $input, $task);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

       if ($workflowType === 'golden.step-cancellation') {
            // The input names the workflow (sdk-php#779).
            $commands = NativeCancellationScopeScenario::replayWith(StepCancellationWorkflows::all()[$input[0]],
                $history, [], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.limited-condition-race') {
            // sdk-php#879: Server 3.76 ended this race's wait at each signal. Such a run stops.
            $observed = self::commandsOrRefusal(static fn (): array => (new Replayer(new AvroPayloadCodec()))->replay(
                static fn (WorkflowContext $context): string => $context->select([
                    'late' => $context->deferTimer(40),
                    'approved' => $context->deferCondition(static fn (): bool => in_array(['yes'], $context->signals('go'), true), 'approved', 8),
                ])->key, $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']])->commands);
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.late-scope-delivery') {
            // server#2054: the cancellation arrives after the date of the request.
            $commands = NativeCancellationScopeScenario::replayWith(static function (WorkflowContext $context): float {
                try {
                    $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                        $scope->cancel('give up', 5);
                        $context->waitCondition(static fn (): bool => false, 'never');
                    });
                } catch (WorkflowCancelled $cancelled) {
                    return round($cancelled->context->remaining(), 6);
                }

                return -1.0;
            }, $history, [], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.local-activity-in-a-scopes-cleanup') {
            $observed = self::commandsOrRefusal(static fn (): array => (new Replayer(new AvroPayloadCodec()))->replay(
                static function (WorkflowContext $context): string {
                    return $context->cancellationScope(static function (CancellationScope $scope) use ($context): string {
                        $scope->cancel('give up', 5);
                        try {
                            $context->sleep(3600);
                        } catch (WorkflowCancelled) {
                            return $context->cancellationShield(static fn (): string => $context->localActivity('refund'));
                        }

                        return 'not cancelled';
                    });
                }, $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']],
                localActivityExecutor: static fn (): array => ['outcome' => 'completed', 'result' => 'refunded', 'attempts' => []])->commands);
            foreach ($observed['command_sequence'] ?? [] as $index => $command) {
                $observed['command_sequence'][$index]['result'] = (new AvroPayloadCodec())->decodeEnvelope($command['result']);
            }
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.scope-cancelled-after-one-inside-it') {
            // sdk-php#912: each scope keeps the cancellation that reached it first.
            $commands = NativeCancellationScopeScenario::replayWith(static function (WorkflowContext $context): string {
                $names = [];
                $seen = [];
                $see = static function (string $where, WorkflowCancelled $cancelled) use (&$names, &$seen): void {
                    $seen[] = $where.': '.($names[$cancelled->context?->scopeId] ?? 'unknown');
                };
                try {
                    $context->cancellationScope(static function (CancellationScope $outer) use ($context, $see, &$names): void {
                        $names[$outer->id] = 'outer';
                        try {
                            $context->cancellationScope(static function (CancellationScope $inner) use ($context, &$names): void {
                                $names[$inner->id] = 'inner';
                                $inner->cancel('inner');
                                $context->sleep(600);
                            });
                        } catch (WorkflowCancelled $cancelled) {
                            $see('inner', $cancelled);
                        }
                        $context->sleep(600);
                    });
                } catch (WorkflowCancelled $cancelled) {
                    $see('outer', $cancelled);
                }

                return implode(', ', $seen);
            }, $history, [], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.cleanup-around-a-scope') {
            // .github#904: the run's cancellation arrives with the scope's, so the cleanup's steps run.
            try {
                $commands = NativeCancellationScopeScenario::replayWith(AroundScopeWorkflow::run(...), $history, $workflow['input'], $workflow['task']);
            } catch (WorkflowCancelled) {
                $commands = [['type' => 'fail_workflow', 'cancelled' => true]];
            }
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.cancelled-after-an-awaited-step') {
            // .github#1036: the await() ended before, so the cancellation belongs to the timer after it.
            try {
                $commands = NativeCancellationScopeScenario::replayWith(WentOnWorkflow::run(...), $history, $workflow['input'], $workflow['task']);
            } catch (WorkflowCancelled) {
                $commands = [['type' => 'fail_workflow', 'cancelled' => true]];
            }
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.cancellation-point') {
            // Server #2300: the worker says where the workflow waits, and which scope would get a cancellation of the run first.
            $result = (new Replayer(new AvroPayloadCodec()))->replay(BusyWorkerWorkflow::run(...), $history, $workflow['input'], 'regression-corpus', $workflow['task']);
            self::assertMatches($fixture['expected'], ['cancellation_point' => $result->cancellationPoint], "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.local-activity-places') {
            // sdk-php#951: local activities in a group in a scope, after one that ran at once.
            $codec = new AvroPayloadCodec();
            $result = (new Replayer($codec))->replay(LocalActivityPlacesWorkflow::run(...), $history, $workflow['input'], 'regression-corpus', $workflow['task'],
                localActivityExecutor: static fn (): mixed => throw new RuntimeException('Every local activity is recorded.'), argumentCheck: ArgumentCheck::test([]));
            $commands = array_map(static fn (array $command): array => ['type' => $command['type'],
                'result' => $codec->decodeEnvelope($command['result'])], $result->commands);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.losing-condition') {
            // sdk-php#946: the race's scope is cancelled, so the await() after it gets the cancellation.
            $commands = NativeCancellationScopeScenario::replayWith(LosingConditionWorkflow::run(...), $history, $workflow['input'], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.stood-still') {
            // The shield is around the cancelled scope, so it doesn't keep the cancellation from the step in it.
            try {
                $commands = NativeCancellationScopeScenario::replayWith(StoodStillWorkflow::run(...), $history, $workflow['input'], $workflow['task']);
            } catch (WorkflowCancelled) {
                $commands = [['type' => 'fail_workflow', 'cancelled' => true]];
            }
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.steps-before-an-error') {
            // sdk-php#933: the memo goes out before the failure.
            $commands = NativeCancellationScopeScenario::replayWith(static function (WorkflowContext $context, string $step): void {
                $context->upsertMemo(['last' => $step]);
                throw new \RuntimeException('the end');
            }, $history, $workflow['input'], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.child-of-an-ended-scope') {
            // sdk-php#920: the delivery stops the child, and the workflow gets no exception.
            $commands = NativeCancellationScopeScenario::replayWith(static function (WorkflowContext $context): string {
                $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                    $context->startChildWorkflow('kid', [], ['cancellation_policy' => 'try_cancel']);
                    $context->sleep(1);
                    $scope->cancel('stop');
                });
                $context->sleep(6);

                return 'end';
            }, $history, [], $workflow['task']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.children-without-a-policy') {
            // .github#1002: the open children keep the abandon that was recorded, and the next one is cancelled with the workflow.
            $commands = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): string {
                $context->startChildWorkflow('kid', [60]);
                try {
                    $context->all([$context->deferChildWorkflow('kid', [60]), $context->deferChildWorkflow('kid', [0])], 'cancel_remaining');
                } catch (ChildWorkflowFailed) {
                }

                return $context->childWorkflow('kid', [1]);
            }, $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']])->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.search-attribute-texts') {
            // Recorded with Server 3.77.1, which records texts as they were sent.
            $commands = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): string {
                $context->upsertSearchAttributes(['Empty' => '', 'Padded' => '  x  ', 'Spaces' => '   ']);
                $context->sleep(1);

                return 'done';
            }, $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']])->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.recorded-waits') {
            // Recorded with Server 3.77.0: one condition that the worker found true, and one that a cancellation ended.
            $commands = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): array {
                $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], 'approved', 600);
                $approved = $context->replayNow()->format('Y-m-d\TH:i:s.uP');
                $context->activity('golden.activity-one', [$approved]);
                try {
                    $context->waitCondition(static fn (): bool => $context->signals('ship') !== [], 'shipped');
                } catch (WorkflowCancelled $cancelled) {
                    $context->activity('golden.activity-two', ['undo']);

                    return ['approved' => $approved, 'stopped' => $cancelled->getMessage()];
                }

                return ['approved' => $approved, 'stopped' => null];
            }, $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']])->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.first-step-selection') {
            $commands = (new Replayer(new AvroPayloadCodec()))->replay(
                static fn (WorkflowContext $context): string => $context->select(['timeout' => $context->deferTimer(5),
                    'signal' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'signal')])->key,
                $history, [], 'regression-corpus', ['workflow_type' => $workflowType, ...$workflow['task']],
            )->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }
        if ($workflowType === 'golden.forgotten-step') {
            $codec = new AvroPayloadCodec();
            $commands = [];
            try {
                $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), (new Replayer($codec))->replay(
                    static function (WorkflowContext $context, string $order): string {
                        $context->activity('reserve', [$order]);
                        $context->deferActivity('charge', [$order]);

                        return 'done';
                    }, $history, $workflow['input'], 'golden', ['workflow_type' => $workflowType, ...$workflow['task']])->commands);
                $observed = ['command_sequence' => $commands];
            } catch (\DurableWorkflow\Exception\StepNeverStarted $forgotten) {
                $observed = ['type' => 'replay_error', 'reason' => $forgotten->reason];
            }
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.awaited-lost-condition') {
            // sdk-php#879: PHP SDK 3.69 recorded a version marker of its own. Such a run stops.
            $observed = self::commandsOrRefusal(static fn (): array => (new Replayer(new AvroPayloadCodec()))->replay(
                static function (WorkflowContext $context): bool {
                    $race = $context->select(['timer' => $context->deferTimer(1),
                        'two' => $context->deferCondition(static fn (): bool => count($context->signals('go')) >= 2, 'two', 6)]);
                    $context->waitCondition(static fn (): bool => count($context->signals('go')) >= 3, 'three');
                    $held = $race->handles['two']->await();
                    $context->sleep(8);

                    return $context->activity('golden.activity-one', [$held]);
                }, $history, [], 'golden', ['workflow_type' => $workflowType, ...$workflow['task']])->commands);
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.staged-patch-claim-release') {
            return self::executeStagedPatchRelease($fixture, $history);
        }

        if ($workflowType === 'golden.tracked-query-input-turns') {
            return self::executeTrackedQuery($fixture, $history);
        }

        if ($workflowType === 'golden.staged-patch-historical-tail') {
            return self::executeStagedPatchHistoricalTail($fixture, $history, $input[0]);
        }

        if ($workflowType === 'golden.staged-patch-unnegotiated-server') {
            return self::executeStagedPatchUnnegotiatedServer($fixture, $history, $input[0]);
        }

        if ($workflowType === 'golden.local-activities-at-a-stop') {
            return self::executeLocalActivitiesAtAStop($fixture, $history, $input);
        }

        if ($workflowType === 'golden.tracked-scope-opening') {
            return self::executeTrackedScopeOpening($fixture, $history);
        }

        if ($workflowType === 'golden.activity-that-has-not-stopped') {
            $commands = self::waitForAStoppingActivity($fixture, $history);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $workflowType.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.update-before-a-prepared-delivery') {
            $commands = self::answerAnUpdateAfterADelivery($fixture, $history);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $workflowType.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.undeclared-signal') {
            // .github#986: the recorded wait goes on. The new one is refused, because the Server may refuse the next signal.
            $workflowCode = static function (WorkflowContext $context): void {
                $context->waitCondition(static fn (): bool => count($context->signals('go')) >= 1, 'first');
                $context->waitCondition(static fn (): bool => count($context->signals('go')) >= 2, 'second');
            };
            try {
                $observed = ['command_sequence' => (new Replayer(new AvroPayloadCodec()))->replay($workflowCode, $history, [], 'regression-corpus',
                    ['workflow_type' => $workflowType], declaredSignals: [])->commands];
            } catch (WorkflowClaimAborted $refused) {
                $observed = ['type' => 'claim_aborted', 'message' => $refused->getMessage()];
            }
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.staged-patch-not-listed') {
            // .github#989: the claim names the staged patch, and the worker lists the IDs in $input[1].
            try {
                $observed = ['command_sequence' => (new Replayer(new AvroPayloadCodec()))->replay(
                    static fn (WorkflowContext $context): string => $context->patched($input[0]) ? 'active' : 'legacy',
                    $history, [], 'regression-corpus', $workflow['task'], stagedPatchIds: $input[1])->commands];
            } catch (WorkflowClaimAborted $refused) {
                $observed = ['type' => 'claim_aborted', 'message' => $refused->getMessage()];
            }
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.staged-patch-mixed-queue') {
            $codec = new AvroPayloadCodec();
            $replayer = new Replayer($codec);
            $arguments = [
                static fn (WorkflowContext $context): string => $context->patched($input[0]) ? 'active' : 'legacy',
                $history, [], 'regression-corpus',
            ];
            $parameters = (new \ReflectionMethod($replayer, 'replay'))->getParameters();
            foreach ($parameters as $parameter) {
                if ($parameter->getName() === 'stagedPatchIds') {
                    $arguments['stagedPatchIds'] = [$input[0]];
                    break;
                }
            }
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec),
                $replayer->replay(...$arguments)->commands);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.protected-side-effect') {
            if (! class_exists(PayloadProtection::class)) {
                throw new RuntimeException('The PHP replayer cannot open ProtectedValue v1.');
            }
            [$namespace, $keyId, $keyHex] = $input;
            $key = hex2bin($keyHex);
            if ($key === false) {
                throw new RuntimeException("{$identity} has an invalid fixture key.");
            }

            $codec = new AvroPayloadCodec();
            $replayer = new Replayer($codec, new PayloadProtection([$keyId => $key]), $namespace);
            $replay = $replayer->replay(
                static fn (WorkflowContext $context): mixed => $context->sideEffect(
                    static function (): never {
                        throw new RuntimeException('Replayed a recorded side effect.');
                    },
                ),
                $history,
                [],
                'regression-corpus',
            );
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $replay->commands);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.selection-child-group-await') {
            $replayer = new Replayer(new AvroPayloadCodec());
            $replay = $replayer->replay(self::workflow($workflowType), $history, $input, 'regression-corpus');
            if ($replay->commands !== []) {
                throw new RuntimeException("{$identity} must park without authoring commands.");
            }
            self::assertMatches(
                $fixture['expected'],
                ['selection_child_await' => $replay->selectionChildAwait ?? null],
                "{$identity}.expected",
            );

            return [];
        }

        if ($workflowType === 'golden.sticky-suffix') {
            $observed = StickySuffixScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0]
                + ['authoritative_fetches' => $observed['authoritative_fetches']], $identity.'.expected');

            return $observed['commands'];
        }

        if (in_array($workflowType, ['golden.local-activity-exact-retry-type','golden.local-activity-argument-mismatch',
            'golden.local-activity-default-start-to-close'], true)) {
            $commands = self::executeLocalActivityFailure($workflowType);
            self::assertMatches($fixture['command_sequence'], $commands, "{$identity}.command_sequence");
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], "{$identity}.expected");

            return $commands;
        }

        if ($workflowType === 'golden.protected-activity-result-kind-mismatch') {
            $request = self::protectedActivityResultFailure($workflowType, $input, $history);
            if (($request['failure']['codec_error'] ?? null) !== HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH) {
                throw new RuntimeException("{$identity} must report the protected activity result's codec error.");
            }
            unset($request['failure']['codec_error']);
            if ($request !== ($fixture['expected']['task_failure'] ?? null)) {
                throw new RuntimeException("{$identity}.expected.task_failure does not match the fenced report.");
            }

            return [];
        }

        if ($workflowType === 'golden.update-committed-history') {
            $observed = self::committedUpdateReplay($workflowType, $input, $history);
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return [];
        }

        if ($workflowType === 'golden.child-result-kind-mismatch') {
            $replayer = new Replayer(new AvroPayloadCodec());
            $workflow = static fn (ActivityResultKind $kind): \Closure => static function (WorkflowContext $context) use ($kind): mixed {
                return $context->startChildWorkflow('child')->await($kind);
            };
            $failure = null;
            try {
                $replayer->replay($workflow(ActivityResultKind::Long), $history, [], 'regression-corpus');
            } catch (HistoryPayloadTypeMismatch $error) {
                $failure = ['type' => $error::class, 'reason' => $error::REASON, 'sequence' => $error->sequence,
                    'codec_error' => $error->codecError];
            }
            $commands = $replayer->replay($workflow(ActivityResultKind::Map), $history, [], 'regression-corpus')->commands;
            self::assertMatches($fixture['expected'], ['task_failure' => $failure, 'command_sequence' => $commands], $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.activity-result-kind-mismatch') {
            $replayer = new Replayer(new AvroPayloadCodec());
            $workflow = static fn (ActivityResultKind $kind): \Closure => static function (WorkflowContext $context) use ($kind): mixed {
                try {
                    return $context->activity('echo', resultKind: $kind);
                } catch (\Throwable) {
                    return 'caught in workflow';
                }
            };
            $failure = null;
            try {
                $replayer->replay($workflow(ActivityResultKind::Long), $history, [], 'regression-corpus');
            } catch (ActivityResultTypeMismatch $error) {
                $failure = ['type' => $error::class, 'reason' => $error::REASON, 'sequence' => $error->sequence];
            }
            $commands = $replayer->replay($workflow(ActivityResultKind::Map), $history, [], 'regression-corpus')->commands;
            self::assertMatches($fixture['expected'], ['task_failure' => $failure, 'command_sequence' => $commands], $identity.'.expected');

            return $commands;
        }

        if (in_array($workflowType, ['golden.local-activity-failure-details', 'golden.local-activity-nested-failure'], true)) {
            $observed = match ($workflowType) {
                'golden.local-activity-nested-failure' => LocalActivityFailureDetailsScenario::runFailure(new RuntimeException(
                    'Failed to post invoice',
                    previous: ActivityFailure::nonRetryable($input[0], $input[1]),
                )),
                default => LocalActivityFailureDetailsScenario::run(['text' => $input[0]]),
            };
            $commands = $observed['commands'];
            $cold = $observed['cold_commands'];
            $codec = new AvroPayloadCodec();
            $commands[1]['result'] = $codec->decodeEnvelope($commands[1]['result']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $identity.'.expected');
            self::assertMatches(['complete_workflow'], array_column($cold, 'type'), $identity.'.cold_commands');
            self::assertMatches($commands[1]['result'], $codec->decodeEnvelope($cold[0]['result']), $identity.'.cold_result');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.query-without-its-claim') {
            $observed = QueryWithoutItsClaimScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed, $identity.'.command_sequence');

            return $observed;
        }

        if ($workflowType === 'golden.continuation-empty-tail') {
            $observed = ContinuationEmptyTailScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0] + ['authoritative_fetches' => $observed['authoritative_fetches'],
                'tail_requests' => $observed['tail_requests']], $identity.'.expected');

            return $observed['commands'];
        }

        if (in_array($workflowType, ['golden.activity-continuation-v2', 'golden.activity-continuation-side-effect'], true)) {
            $observed = ActivityContinuationV2Scenario::run(withSideEffect: $workflowType === 'golden.activity-continuation-side-effect');
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            $commands = $observed['commands'];
            unset($observed['commands']);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands] + ($commands[0] ?? []) + $observed, $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.local-activity-backoff-repeat') {
            return self::executeLocalBackoffRepeat($identity, $history, $fixture);
        }

        if ($workflowType === 'golden.worker-interceptor') {
            $observed = WorkerInterceptorScenario::run($history, $input);
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.activity-causes-reader-required') {
            $observed = ActivityCauseReaderRequiredScenario::run();
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return [];
        }

        if ($workflowType === 'golden.grouped-condition') {
            $observed = GroupedConditionRefusalScenario::run();
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return [];
        }

        if (in_array($workflowType, ['golden.workflow-completion-rejection', 'golden.workflow-completion-refusal'], true)) {
            $observed = WorkflowCompletionRejectionScenario::run(history: $history);
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.workflow-fresh-grant') {
            return self::executeFreshWorkflowPoll($identity, $input, $history, $fixture);
        }

        if ($workflowType === 'golden.update-validation') {
            return self::executeUpdateValidation($identity, $input, $history, $fixture);
        }

        if ($workflowType === 'golden.workflow-logger' || $workflowType === 'golden.workflow-logger-selection-cancel') {
            $boundaries = $fixture['workflow_task_history_lengths'] ?? null;
            if (!is_array($boundaries) || !array_is_list($boundaries)) {
                throw new RuntimeException("{$identity}.workflow_task_history_lengths must be a list.");
            }
            $observed = WorkflowLoggerScenario::run($history, $boundaries, $input,
                $workflowType === 'golden.workflow-logger-selection-cancel' ? 'selection-cancel' : 'activities');
            self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

            return [];
        }

        if ($workflowType === 'golden.completion-too-large' || $workflowType === 'golden.completion-history-limit') {
            return self::executeCompletionTooLarge($identity, $input, $fixture, $workflowType);
        }

        if ($workflowType === 'golden.timeout-cleanup-marker') {
            // Server #1201: the portable fail_workflow marker for the escaped exception.
            $codec = new AvroPayloadCodec();
            $commands = [];
            try {
                $replay = (new \DurableWorkflow\Worker\Replayer($codec))->replay(self::workflow($workflowType), $history, $input,
                    'regression-corpus', ['workflow_type' => $workflowType, 'workflow_id' => 'regression-workflow', 'run_id' => 'regression-inline']);
                $failure = $replay->terminalFailure;
                $commands = $replay->commands;
            } catch (\DurableWorkflow\Exception\WorkflowCancelled $escaped) {
                // The Replayer lets an escaped interruption out instead of reporting it.
                $failure = $escaped;
            }
            $marker = $failure === null ? null
                : \DurableWorkflow\Worker\TimeoutCleanup::failureMarker($failure, 'regression-inline');
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands,
                'exception_type' => $failure === null ? null : $failure::class,
                'failure_marker' => $marker['interruption'] ?? null], $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.context-conditions') {
            // sdk-php#795: replay every prefix of the history, as a Worker does one task
            // after the other, and count the runs that stay in memory afterwards.
            $codec = new AvroPayloadCodec();
            $replayer = new \DurableWorkflow\Worker\Replayer($codec);
            $contexts = [];
            $handler = static function (WorkflowContext $context) use (&$contexts, $workflowType): array {
                $contexts[] = \WeakReference::create($context);

                return self::workflow($workflowType)($context);
            };
            $commands = [];
            for ($length = 1; $length <= count($history); ++$length) {
                $commands = $replayer->replay($handler, array_slice($history, 0, $length), $input, 'regression-corpus',
                    ['workflow_type' => $workflowType, 'workflow_id' => 'context-workflow', 'run_id' => 'context-run'])->commands;
            }
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
            gc_collect_cycles();
            $retained = count(array_filter($contexts, static fn (\WeakReference $context): bool => $context->get() !== null));
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands, 'retained_runs' => $retained], $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.local-activity-before-cancellation') {
            // sdk-php#805: the local activity's outcome stands after the request, because the task's completion
            // recorded it, but the workflow already waits for the timer. The delivery belongs to the timer.
            $codec = new AvroPayloadCodec();
            $replay = (new \DurableWorkflow\Worker\Replayer($codec))->replay(self::workflow($workflowType), $history, $input, 'regression-corpus',
                ['workflow_type' => $workflowType, 'workflow_id' => 'local-workflow', 'run_id' => 'regression-inline'],
                static fn (): array => throw new RuntimeException('The recorded local activity ran again.'));
            $commands = $replay->cancellationDelivery === null ? $replay->commands : [[
                'type' => 'deliver_cancellation', 'sequence' => $replay->cancellationDelivery->sequence, 'call_kind' => $replay->cancellationDelivery->callKind]];
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.shielded-condition-wait') {
            // sdk-php#815: the cancellation woke the workflow, and the wait in its shield is still open. The
            // Server refuses to open it again once the run's cancellation is requested.
            $commands = (new \DurableWorkflow\Worker\Replayer(new AvroPayloadCodec()))->replay(self::workflow($workflowType), $history, $input,
                'regression-corpus', ['workflow_type' => $workflowType, 'workflow_id' => 'shield-workflow', 'run_id' => 'regression-inline',
                    'resume_source_kind' => 'cancellation_request'])->commands;
            self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.activity-continuation-untimed-result') {
            // Server #1078: replay directly so the fixture can assert that the replayer
            // reports a business-time read it could not answer at an untimed result.
            $codec = new AvroPayloadCodec();
            $replayer = new \DurableWorkflow\Worker\Replayer($codec);
            $replay = $replayer->replay(self::workflow($workflowType), $history, $input, 'regression-corpus',
                ['workflow_type' => $workflowType, 'workflow_id' => 'continuation-workflow', 'run_id' => 'continuation-run']);
            $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $replay->commands);
            $observed = ['command_sequence' => $commands,
                'unavailable_business_time_read' => $replayer->lastReplayReadUnavailableTime()];
            if (count($commands) === 1) {
                $observed = array_merge($observed, $commands[0]);
            }
            self::assertMatches($fixture['expected'], $observed, $identity.'.expected');

            return $commands;
        }

        if ($workflowType === 'golden.workflow-completion-poll') {
            $observed = WorkflowCompletionPollScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0] + $observed, $identity.'.expected');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.carried-workflow-poll') {
            $observed = CarriedWorkflowScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0] + $observed, $identity.'.expected');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.carried-activity-poll') {
            $observed = CarriedActivityScenario::run();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0] + $observed, $identity.'.expected');

            return $observed['commands'];
        }

        if (in_array($workflowType, ['golden.activity-slow-renewal', 'golden.activity-renewal-refused'], true)) {
            $refused = $workflowType === 'golden.activity-renewal-refused';
            $observed = ActivityGrantScenario::runWithRouter(
                static fn (string $uri, string $state): array => ActivityGrantScenario::runRenewalFault($uri, $state, $refused),
                __DIR__.'/activity-lease-http.php');
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], ($observed['commands'][0] ?? [])
                + ['activity_callback_count' => $observed['callbacks']], $identity.'.expected');

            return $observed['commands'];
        }

        if ($workflowType === 'golden.activity-poll-transit') {
            $observed = ActivityGrantScenario::runIsolated();
            self::assertMatches($fixture['command_sequence'], $observed['commands'], $identity.'.command_sequence');
            self::assertMatches($fixture['expected'], $observed['commands'][0]
                + ['activity_callback_count' => $observed['callbacks']], $identity.'.expected');

            return $observed['commands'];
        }

        $workflowTasks = $fixture['workflow_tasks'] ?? null;
        if ($workflowTasks !== null) {
            if (!is_array($workflowTasks) || !array_is_list($workflowTasks) || $workflowTasks === []) {
                throw new RuntimeException("{$identity}.workflow_tasks must be a non-empty list.");
            }

            if ($workflowType === 'golden.local-activity-context') {
                return self::executeLocalActivityContext($identity, $input, $history, $workflowTasks, $fixture);
            }

            return self::executeWorkflowTasks(
                $identity,
                $workflowType,
                $input,
                $history,
                $workflowTasks,
                $fixture,
            );
        }

        $codec = new AvroPayloadCodec();
        $scopedCleanup = $workflowType === 'golden.prepared-local-scoped-cleanup';
        $task = self::taskAttributes($workflowType);
        if ($scopedCleanup) {
            foreach ($history as $event) {
                if (($event['event_type'] ?? $event['type'] ?? null) === 'WorkflowStarted') {
                    $task = ['workflow_id' => $event['payload']['workflow_instance_id'],
                        'run_id' => $event['payload']['workflow_run_id']];
                    break;
                }
            }
        }
        $localActivityInvocations = 0;
        $localActivityExecutor = in_array($workflowType, [
            self::BOUNDED_LOCAL_FAILURE, 'golden.local-activity-terminal-failure', 'golden.local-activity-recovered', 'golden.prepared-local-cleanup',
            'golden.local-activity-backoff-legacy',
            'golden.prepared-local-group', 'golden.prepared-local-scoped-cleanup',
        ], true)
            ? static function () use (&$localActivityInvocations, $workflowType): array {
                ++$localActivityInvocations;
                if ($workflowType === self::BOUNDED_LOCAL_FAILURE) {
                    $message = str_repeat('雪', 1024 * 1024);
                    return ['outcome' => 'failed', 'message' => $message, 'exception_type' => RuntimeException::class,
                        'non_retryable' => false, 'attempts' => [['attempt_number' => 1, 'outcome' => 'failed',
                            'message' => $message, 'exception_type' => RuntimeException::class, 'non_retryable' => false, 'heartbeats' => []]]];
                }

                return [
                    'outcome' => 'completed',
                    'result' => 'cold replay repeated the local side effect',
                    'attempts' => [['attempt_number' => 1, 'outcome' => 'completed']],
                ];
            }
            : null;
        self::$sideEffectCalls = 0;
        try {
            $replayer = new Replayer($codec);
            if (in_array($workflowType, ['golden.parallel-failure-policy', 'golden.explicit-parallel-failure-clock'], true)) {
            }
            $execute = static fn () => $replayer->replay(
                self::workflow($workflowType),
                $history,
                $input,
                'regression-corpus',
                $task,
                $localActivityExecutor,
            );
            $leaveTask = $workflowType === 'golden.telemetry-context'
                ? (new \DurableWorkflow\Telemetry\ExecutionTelemetry())->enterTask('workflow', $task, 'default', 'regression-corpus')
                : static function (): void {
                };
            try {
                $result = $execute();
            } finally {
                $leaveTask();
            }
            gc_collect_cycles();
            $commands = array_map(
                static fn (array $command): array => self::decodeEnvelopes($command, $codec),
                $result->commands,
            );
            if (in_array($workflowType, ['golden.prepared-local-cleanup', 'golden.prepared-local-scoped-cleanup'], true)) {
                $call = $result->preparedLocalActivity;
                if ($call === null) {
                    throw new RuntimeException('Canonical cleanup did not suspend at prepared admission.');
                }
                $commands[] = ['type' => 'prepare_local_activity', 'sequence' => $call->sequence,
                    'recover' => $call->recover, 'local_activity' => self::decodeEnvelopes($call->descriptor($codec), $codec),
                    'cancellation_cleanup' => $call->cleanupSnapshot()];
            }
            if ($workflowType === 'golden.prepared-local-group') {
                $group = $result->preparedLocalActivityGroup;
                if ($group === null) { throw new RuntimeException('Canonical group did not suspend at prepared admission.'); }
                $commands[] = ['type' => 'prepare_local_activity_group', 'base_sequence' => $group->baseSequence,
                    'size' => $group->size, 'committed' => $group->committed,
                    'local_activities' => array_map(static fn ($call): array => [
                        'sequence' => $call->sequence, 'recover' => $call->recover,
                        'local_activity' => self::decodeEnvelopes($call->descriptor($codec), $codec),
                    ], $group->calls)];
            }
        } catch (WorkflowCancelled $exception) {
            $commands = [[
                'type' => 'fail_workflow',
                'message' => $exception->getMessage(),
                'exception_type' => $exception::class,
            ]];
        } catch (ActivityFailed $exception) {
            $commands = [[
                'type' => 'fail_workflow',
                'message' => $exception->getMessage(),
                'exception_type' => $exception::class,
            ]];
        } catch (WorkflowClaimDeferred $exception) {
            // A left (deferred) claim writes no command and is not failed; record its stable reason prefix.
            $message = $exception->getMessage();
            $commands = [[
                'type' => 'claim_deferred',
                'reason' => str_contains($message, ': ') ? strstr($message, ': ', true) : $message,
            ]];
        } catch (WorkflowClaimAborted $exception) {
            // An abandoned claim writes no command; record its stable reason prefix.
            $message = $exception->getMessage();
            $commands = [[
                'type' => 'claim_aborted',
                'reason' => str_contains($message, ': ') ? strstr($message, ': ', true) : $message,
            ]];
        } catch (NonDeterministicWorkflow|WorkflowEntryArgumentsMismatch $exception) {
            $source = $exception instanceof NonDeterministicWorkflow ? $exception->workflowSource() : null;
            $commands = [[
                'type' => 'replay_error',
                'message' => $exception->getMessage(),
                'reason' => $exception->reason,
                'sequence' => $exception instanceof NonDeterministicWorkflow ? $exception->sequence : null,
                ...($source === null ? [] : ['workflow_source' => $source]),
            ]];
        } catch (\Throwable $exception) {
            $commands = [[
                'type' => 'fail_workflow',
                'message' => $exception->getMessage(),
                'exception_type' => $exception::class,
            ]];
        }
        if ($workflowType === self::BOUNDED_LOCAL_FAILURE) {
            if ($localActivityInvocations !== 1) {
                throw new RuntimeException("{$identity} must execute its fresh local failure exactly once.");
            }
        } elseif ($localActivityInvocations !== 0) {
            throw new RuntimeException("{$identity} repeated a recorded local activity during cold replay.");
        }
        if (self::$sideEffectCalls !== 0) {
            throw new RuntimeException("{$identity} repeated a recorded side effect during cold replay.");
        }
        $declaredCommands = $fixture['command_sequence'] ?? null;
        if ($declaredCommands !== null) {
            self::assertMatches(
                $declaredCommands,
                $commands,
                "{$identity}.command_sequence",
            );
        }

        $expected = $fixture['expected'] ?? null;
        if (!is_array($expected) || $expected === []) {
            throw new RuntimeException("{$identity}.expected must be a non-empty object.");
        }
        $observed = ['command_sequence' => $commands];
        if (count($commands) === 1) {
            $observed = array_merge($observed, $commands[0]);
        }
        self::assertMatches($expected, $observed, "{$identity}.expected");

        return $commands;
    }

    /**
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function executeTrackedQuery(array $fixture, array $history): array
    {
        $workflowType = $fixture['workflow']['type'];
        $task = $fixture['workflow']['input'][0] + [
            'query_task_id' => 'query', 'lease_owner' => 'worker', 'query_task_attempt' => 1,
            'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_type' => $workflowType,
            'query_name' => 'inputs', 'payload_codec' => 'avro', 'history_events' => $history,
        ];
        $result = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($task, &$result): array {
            if (str_ends_with($uri, '/query-tasks/poll')) {
                return ['task' => $task, 'poll_status' => 'leased'];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/query-tasks/query/complete') && is_string($body['result_envelope']['blob'] ?? null)) {
                $result = ['type' => 'query_result', 'result' => (new AvroPayloadCodec())->decode($body['result_envelope']['blob'])];

                return ['completed' => true];
            }

            $failure = $body['failure']['message'] ?? 'no failure message';
            throw new RuntimeException("The replay worker did not complete the projected query: {$method} {$uri}: {$failure}");
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'queue', workerId: 'worker');
        $worker->registerQuery($workflowType, 'inputs', static function (QueryContext $context): array {
            $projection = $context->workflowTaskTurns ?? null;

            return [
                'empty_turn' => $projection?->inputsAppliedInTurn(2) ?? [],
                'applying_turn' => array_column($projection?->inputsAppliedInTurn(3) ?? [], 'sequence'),
            ];
        });
        if (!$worker->tick(0) || $result !== $fixture['expected']) {
            throw new RuntimeException('The query did not preserve the recorded turn of the committed input.');
        }

        return [$result];
    }

    /**
     * A managed worker declares the patch on a Server that negotiates workflow turns but not
     * staged patches. A fresh run keeps the legacy branch without a marker. The fixture history
     * is a run that PHP SDK 3.52.0 recorded there with an ordinary marker, and it replays that
     * recorded branch.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function executeStagedPatchUnnegotiatedServer(array $fixture, array $history, string $change): array
    {
        $codec = new AvroPayloadCodec();
        $workflowType = $fixture['workflow']['type'];
        $recordedAt = null;
        foreach ($history as $offset => $event) {
            if (($event['event_type'] ?? null) === 'VersionMarkerRecorded' && $recordedAt === null) {
                $recordedAt = $offset;
            }
        }
        if ($recordedAt === null) {
            throw new RuntimeException('The unnegotiated staged patch fixture needs a recorded marker.');
        }
        $claims = ['fresh' => array_slice($history, 0, $recordedAt), 'recorded' => $history];
        $commands = [];
        $turns = ['supported' => true, 'minimum_protocol_version' => '1.24'];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($workflowType, &$claims, &$commands, $turns): array {
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.82.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['workflow_task_turns' => $turns]]];
            }
            if (str_ends_with($uri, '/worker/register')) {
                return ['registered' => true, 'worker_id' => 'worker', 'task_queue' => 'queue', 'namespace' => 'default',
                    'registration_token' => str_repeat('3', 32), 'protocol_version' => '1.20',
                    'server_capabilities' => ['workflow_task_turns' => $turns]];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')
                && ($headers['X-Durable-Workflow-Protocol-Version'] ?? null) === '1.20' && ($id = array_key_first($claims)) !== null) {
                $events = $claims[$id];
                unset($claims[$id]);

                return ['poll_status' => 'leased', 'task' => [
                    'task_id' => $id, 'workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'workflow_id' => $id,
                    'run_id' => $id, 'workflow_type' => $workflowType, 'payload_codec' => 'avro', 'history_events' => $events,
                ]];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (preg_match('~/workflow-tasks/([a-z]+)/heartbeat$~', $uri, $match) === 1) {
                return ['task_id' => $match[1], 'workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'renewed' => true];
            }
            if (preg_match('~/workflow-tasks/([a-z]+)/complete$~', $uri, $match) === 1 && is_array($body['commands'] ?? null)) {
                $commands[$match[1]] = $body['commands'];

                return ['recorded' => true, 'outcome' => 'completed', 'run_status' => 'completed'];
            }

            $failure = $body['failure']['message'] ?? 'no failure message';
            throw new RuntimeException("The worker did not complete the unnegotiated claim: {$method} {$uri}: {$failure}");
        });
        $client = new Client('https://replay.invalid', transport: $transport);
        $client->registerWorker('worker', 'queue', [$workflowType], [], [], 1, 1, null, null, null, 10, null, [$change]);
        if ($client->stagedWorkflowPatchesNegotiated('worker', 'queue')) {
            throw new RuntimeException('The unnegotiated Server acknowledged staged patches.');
        }
        $worker = new Worker($client, 'queue', workerId: 'worker', supportedPatchIds: [$change]);
        $worker->registerWorkflow($workflowType,
            static fn (WorkflowContext $context): string => $context->patched($change) ? 'active' : 'legacy');
        if (!$worker->tick(0) || !$worker->tick(0) || array_keys($commands) !== ['fresh', 'recorded']) {
            throw new RuntimeException('The worker did not complete both unnegotiated claims.');
        }
        $sequence = [];
        foreach ($commands as $completed) {
            foreach ($completed as $command) {
                $sequence[] = $command['type'] === 'complete_workflow'
                    ? [...$command, 'result' => $codec->decodeEnvelope($command['result'])] : $command;
            }
        }
        if ($sequence !== $fixture['expected']['command_sequence']) {
            throw new RuntimeException('A declared patch on a Server without staged patches must keep the legacy branch '
                .'on a fresh run and replay a recorded decision: '.json_encode($sequence));
        }

        return $sequence;
    }

    /**
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $snapshot
     * @return list<array<string, mixed>>
     */
    private static function executeStagedPatchHistoricalTail(array $fixture, array $history, array $snapshot): array
    {
        $codec = new AvroPayloadCodec();
        $workflowType = $fixture['workflow']['type'];
        $identity = ['task_id' => 'tail', 'workflow_task_attempt' => 1, 'last_history_sequence' => count($history)];
        $claim = array_replace($snapshot, $identity, [
            'worker_id' => 'worker', 'lease_owner' => 'worker', 'workflow_id' => 'workflow', 'run_id' => 'run',
            'workflow_type' => $workflowType, 'payload_codec' => 'avro',
            'history_events' => array_slice($history, 0, -1), 'next_history_page_token' => 'second',
            'workflow_task_turns' => [$snapshot['workflow_task_turns'][0]],
        ]);
        $commands = null;
        $reads = 0;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($claim, $identity, $history, $snapshot, &$commands, &$reads): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['task' => $claim, 'poll_status' => 'leased'];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/workflow-tasks/tail/history')
                && ($headers['X-Durable-Workflow-Protocol-Version'] ?? null) === '1.24'
                && ($body['next_history_page_token'] ?? null) === 'second') {
                ++$reads;

                return $identity + [
                    'history_events' => array_slice($history, -1), 'next_history_page_token' => null,
                    'workflow_task_turns' => [$snapshot['workflow_task_turns'][1]], 'workflow_task_turn_inputs' => [],
                ];
            }
            if (str_ends_with($uri, '/workflow-tasks/tail/heartbeat')) {
                return $identity + ['lease_owner' => 'worker', 'renewed' => true, 'reason' => null];
            }
            if (str_ends_with($uri, '/workflow-tasks/tail/complete') && is_array($body['commands'] ?? null)) {
                $commands = $body['commands'];

                return ['recorded' => true, 'outcome' => 'completed', 'run_status' => 'completed'];
            }

            $failure = $body['failure']['message'] ?? 'no failure message';
            throw new RuntimeException("The workflow worker did not consume the tracked claim: {$method} {$uri}: {$failure}");
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'test', workerId: 'worker');
        $worker->registerWorkflow($workflowType, static function (WorkflowContext $context): string {
            $value = $context->sideEffect(static function (): never {
                throw new RuntimeException('Replayed a recorded side effect.');
            });

            return $value.($context->patched('rate') ? ':active' : ':legacy');
        });
        if (!$worker->tick(0) || $reads !== 1 || $commands === null) {
            throw new RuntimeException('The tracked claim did not complete after reading its continuation page.');
        }
        $commands = array_map(static fn (array $command): array => $command['type'] === 'complete_workflow'
            ? [...$command, 'result' => $codec->decodeEnvelope($command['result'])] : $command, $commands);
        if ($commands !== $fixture['expected']['command_sequence']) {
            throw new RuntimeException('A staged patch first encountered in a closed turn must replay the legacy branch with no marker.');
        }

        return $commands;
    }

    /**
     * The worker is asked to stop during the first local activity. The stop is the outcome of neither.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @param list<string> $names
     * @return list<array<string, mixed>>
     */
    private static function executeLocalActivitiesAtAStop(array $fixture, array $history, array $names): array
    {
        $workflowType = $fixture['workflow']['type'];
        $claim = ['task_id' => 'stopping', 'workflow_task_attempt' => 1];
        $commands = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($workflowType, $history, $claim, &$commands): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['poll_status' => 'leased', 'task' => $claim + [
                    'worker_id' => 'worker', 'lease_owner' => 'worker', 'workflow_id' => 'workflow', 'run_id' => 'run',
                    'workflow_type' => $workflowType, 'payload_codec' => 'avro', 'last_history_sequence' => count($history),
                    'history_events' => $history, 'next_history_page_token' => null,
                ]];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                return $claim + ['lease_owner' => 'worker', 'renewed' => true, 'reason' => null];
            }
            if (str_ends_with($uri, '/workflow-tasks/stopping/complete') && is_array($body['commands'] ?? null)) {
                $commands = $body['commands'];

                return ['recorded' => true, 'outcome' => 'completed', 'run_status' => 'completed'];
            }

            throw new RuntimeException("Unexpected request: {$method} {$uri}: ".($body['failure']['message'] ?? 'no failure message'));
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'queue', workerId: 'worker');
        $worker->registerActivity('step', static function (ActivityContext $context, string $name) use ($worker): string {
            $worker->requestShutdown();
            $context->heartbeat(['at' => $name]);

            return $name;
        });
        $worker->registerWorkflow($workflowType, static fn (WorkflowContext $context): string =>
            implode(', ', array_map(static fn (string $name): string => $context->localActivity('step', [$name]), $names)));
        $worker->tick(0);
        $codec = new AvroPayloadCodec();
        $observed = array_map(static fn (array $command): array => array_intersect_key(self::decodeEnvelopes($command, $codec),
            ['type' => true, 'outcome' => true, 'result' => true]), $commands ?? []);
        if ($observed !== $fixture['expected']['command_sequence']) {
            throw new RuntimeException('A stopping worker must finish the local activities of its task: '.json_encode($observed));
        }

        return $observed;
    }

    /**
     * server#2054: the delivery of a scope waits for an activity that hasn't confirmed its stop. The
     * worker leaves the task without a command and doesn't fail it. The confirmation wakes the run.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function waitForAStoppingActivity(array $fixture, array $history): array
    {
        return self::claimAPreparedDelivery($fixture, $history, static fn (WorkflowContext $context): string =>
            $context->cancellationScope(static function (CancellationScope $scope) use ($context): string {
                $slow = $context->select([
                    'slow' => $context->deferActivity('slow', [], ['queue' => 'slow', 'cancellation_policy' => 'wait_cancellation_completed',
                        'start_to_close_timeout' => 300]),
                    'began' => $context->deferTimer(2),
                ])->handles['slow'];
                $scope->cancel('give up');
                $slow->await();

                return 'not cancelled';
            }));
    }

    /**
     * sdk-php#914: an update cancels a scope while a scope inside it is cancelled and waits for an activity
     * to stop. The Server takes no scope request before the inner scope's delivery, so the worker delivers first.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @param int $renewals how often the worker renews its task before the activity has stopped
     * @return list<array<string, mixed>>
     */
    public static function answerAnUpdateAfterADelivery(array $fixture, array $history, int $renewals = 0): array
    {
        return self::claimAPreparedDelivery($fixture, $history, static function (WorkflowContext $context): void {
            $context->cancellationScope(static function (CancellationScope $outer) use ($context): void {
                try {
                    $context->cancellationScope(static function (CancellationScope $inner) use ($context): void {
                        $slow = $context->select([
                            'slow' => $context->deferActivity('slow', [], ['queue' => 'slow', 'cancellation_policy' => 'wait_cancellation_completed',
                                'start_to_close_timeout' => 300]),
                            'began' => $context->deferTimer(2),
                        ])->handles['slow'];
                        $inner->cancel('inner');
                        $slow->await();
                    });
                } catch (WorkflowCancelled) {
                }
                $context->sleep(600);
            });
        }, [
            'stop' => static fn (QueryContext $context, string $scopeId) => $context->requestScopeCancellation($scopeId, 'enough', 30),
            'ping' => static fn (QueryContext $context): string => 'pong',
        ], $renewals);
    }

    /**
     * A worker takes a run with a prepared delivery. If the history ends with the delivery, the Server
     * records it when the worker asks. Otherwise it answers that an activity hasn't stopped yet.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history
     * @param array<string, callable> $updates
     * @param int $renewals how often the worker renews its task before the activity has stopped
     * @return list<array<string, mixed>> the commands; none if the worker says that the run waits
     */
    private static function claimAPreparedDelivery(array $fixture, array $history, callable $workflow, array $updates = [], int $renewals = 0): array
    {
        $workflowType = $fixture['workflow']['type'];
        $delivered = $history[array_key_last($history)]['event_type'] === 'CancellationScopeDelivered' ? array_pop($history) : null;
        $claim = ['task_id' => 'pending', 'workflow_task_attempt' => 2];
        $prepared = array_values(array_filter($history, static fn (array $event): bool => $event['event_type'] === 'CancellationScopeDeliveryPrepared'))[0];
        $receipt = $claim + array_diff_key($prepared['payload'], ['schema' => true, 'task' => true, 'descendant_members' => true]) + [
            'prepared' => true, 'delivered' => false, 'claim_released' => false, 'created_task_ids' => [], 'lease_owner' => 'worker',
            'history_event_id' => $prepared['id'], 'preparation_history_event_id' => $prepared['id'], 'history_refresh_page_token' => 'refresh',
        ];
        $commands = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($fixture, $workflowType, &$history, &$delivered, $claim, $receipt, &$commands, &$renewals): array {
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.82.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => []]];
            }
            if (str_ends_with($uri, '/worker/register')) {
                return ['registered' => true, 'worker_id' => 'worker', 'task_queue' => 'queue', 'namespace' => 'default', 'server_capabilities' => []];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['poll_status' => 'leased', 'task' => $claim + $fixture['workflow']['task'] + [
                    'worker_id' => 'worker', 'lease_owner' => 'worker', 'workflow_type' => $workflowType, 'payload_codec' => 'avro',
                    'last_history_sequence' => count($history), 'history_events' => $history, 'next_history_page_token' => null,
                ]];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/cancellation-scopes/prepare')) {
                return $receipt + ['reason' => null];
            }
            if (str_ends_with($uri, '/cancellation-scopes/deliver')) {
                if ($delivered !== null && $renewals === 0) {
                    $history[] = $delivered;
                    $id = $delivered['id'];
                    $delivered = null;

                    return ['delivered' => true, 'history_event_id' => $id, 'reason' => null, 'wait_cancellations' => []] + $receipt;
                }
                unset($receipt['history_event_id']);

                return $receipt + ['reason' => 'cancellation_scope_activity_stop_not_acknowledged'];
            }
            if (str_ends_with($uri, '/workflow-tasks/pending/history')) {
                return $claim + ['last_history_sequence' => count($history), 'history_events' => $history, 'next_history_page_token' => null];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                $renewals = max(0, $renewals - 1);

                return $claim + ['lease_owner' => 'worker', 'renewed' => true, 'reason' => null];
            }
            if (str_ends_with($uri, '/complete') || str_ends_with($uri, '/fail')) {
                $answered = array_column($body['commands'] ?? [], 'update_id');
                foreach (AppliedMessages::unanswered($history) as $update) {
                    if (!in_array($update['update_id'], $answered, true)) {
                        throw new RuntimeException('Server returned HTTP 409: update_not_answered.');
                    }
                }
            }
            if (str_ends_with($uri, '/workflow-tasks/pending/complete')) {
                if ($delivered !== null) {
                    throw new RuntimeException('Server returned HTTP 409: operation_cancellation_delivery_reserved.');
                }
                $commands = $body['commands'];

                return ['completed' => true, 'outcome' => 'completed', 'run_status' => 'waiting', 'created_task_ids' => []];
            }
            // How a worker says that a run waits, and has no command.
            if (str_ends_with($uri, '/workflow-tasks/pending/fail') && ($body['failure']['type'] ?? null) === 'WorkflowTaskWaitingForHistory') {
                $commands = [];

                return ['recorded' => true, 'outcome' => 'waiting', 'run_status' => 'waiting'];
            }

            throw new RuntimeException("Unexpected request: {$method} {$uri}: ".($body['failure']['message'] ?? 'no failure message'));
        });
        $client = new Client('https://replay.invalid', transport: $transport);
        $worker = new Worker($client, 'queue', workerId: 'worker');
        $worker->registerWorkflow($workflowType, $workflow);
        foreach ($updates as $name => $handler) {
            $worker->registerUpdate($workflowType, $name, $handler);
        }
        $worker->tick(0);
        if ($commands === null) {
            throw new RuntimeException('The worker neither completed the task nor left it to the activity that is stopping.');
        }
        return $commands;
    }

    /**
     * sdk-php#907: a workflow opens a cancellation scope in a run with logical turns. The claim has the
     * history before the opening. The Server hands out history pages of such a run only for protocol 1.24.
     *
     * @param array<string, mixed> $fixture
     * @param list<array<string, mixed>> $history The last event is the opening.
     * @return list<array<string, mixed>>
     */
    private static function executeTrackedScopeOpening(array $fixture, array $history): array
    {
        $workflowType = $fixture['workflow']['type'];
        $opened = $history[array_key_last($history)];
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 2, 'history_end_sequence' => null];
        $claim = ['task_id' => 'scope', 'workflow_task_attempt' => 1];
        $commands = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($workflowType, $history, $opened, $turn, $claim, &$commands): array {
            $descriptor = ['supported' => true, 'minimum_protocol_version' => '1.24'];
            $capabilities = ['workflow_task_turns' => $descriptor, 'staged_workflow_patches' => $descriptor];
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.82.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
            }
            if (str_ends_with($uri, '/worker/register')) {
                return ['registered' => true, 'worker_id' => 'worker', 'task_queue' => 'queue', 'namespace' => 'default',
                    'registration_token' => str_repeat('3', 32), 'protocol_version' => '1.24', 'server_capabilities' => $capabilities];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['poll_status' => 'leased', 'task' => $claim + [
                    'worker_id' => 'worker', 'lease_owner' => 'worker', 'workflow_id' => 'workflow', 'run_id' => 'run',
                    'workflow_type' => $workflowType, 'payload_codec' => 'avro', 'last_history_sequence' => count($history) - 1,
                    'history_events' => array_slice($history, 0, -1), 'next_history_page_token' => null,
                    'workflow_task_turn' => $turn, 'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
                ]];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/cancellation-scopes/open')) {
                return $claim + array_diff_key($opened['payload'], ['schema' => true]) + [
                    'opened' => true, 'duplicate' => false, 'claim_released' => false, 'lease_owner' => 'worker',
                    'history_event_id' => $opened['id'], 'created_task_ids' => [], 'reason' => null,
                    'history_refresh_page_token' => 'refresh',
                ];
            }
            if (str_ends_with($uri, '/workflow-tasks/scope/history')) {
                if (($headers['X-Durable-Workflow-Protocol-Version'] ?? null) !== '1.24') {
                    throw new ServerException('This run needs protocol 1.24.', 409, 'workflow_task_turns_required', []);
                }

                return $claim + [
                    'last_history_sequence' => count($history), 'history_events' => $history, 'next_history_page_token' => null,
                    'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
                ];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                return $claim + ['lease_owner' => 'worker', 'renewed' => true, 'reason' => null];
            }
            if (str_ends_with($uri, '/workflow-tasks/scope/complete') && is_array($body['commands'] ?? null)) {
                $commands = $body['commands'];

                return ['recorded' => true, 'outcome' => 'completed', 'run_status' => 'completed'];
            }

            throw new RuntimeException("Unexpected request: {$method} {$uri}: ".($body['failure']['message'] ?? 'no failure message'));
        });
        $client = new Client('https://replay.invalid', transport: $transport);
        $client->registerWorker('worker', 'queue', [$workflowType], [], supportedPatchIds: []);
        $worker = new Worker($client, 'queue', workerId: 'worker', supportedPatchIds: []);
        $worker->registerWorkflow($workflowType, static fn (WorkflowContext $context): string =>
            $context->cancellationScope(static fn (): string => 'done in the scope'));
        $worker->tick(0);
        if ($commands === null) {
            throw new RuntimeException('The workflow did not complete after opening its scope.');
        }
        $codec = new AvroPayloadCodec();
        $observed = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
        self::assertMatches($fixture['expected'], ['command_sequence' => $observed], 'golden.tracked-scope-opening.expected');

        return $observed;
    }

    /**
     * @param list<mixed> $fixtureInput
     * @param list<array<string, mixed>> $history
     * @return array<string, mixed>
     */
    /**
     * Committed update arguments an unprotected worker cannot open: the claimed update is refused,
     * the workflow task faults at UpdateAccepted, and a worker holding the key completes without
     * running any update handler.
     *
     * @param list<mixed> $fixtureInput
     * @param list<array<string, mixed>> $history
     * @return array{task_failure: mixed, claimed_update: mixed, recovered: array<string, mixed>}
     */
    private static function committedUpdateReplay(string $workflowType, array $fixtureInput, array $history): array
    {
        [$namespace, $keyId, $keyHex] = $fixtureInput;
        $key = hex2bin($keyHex);
        if ($key === false) {
            throw new RuntimeException('The committed update fixture key is invalid.');
        }
        $calls = 0;
        $run = static function (?PayloadProtection $protection, array $task) use ($workflowType, $namespace, &$calls): array {
            $fence = ['task_id' => 'claim', 'lease_owner' => 'fixture-worker', 'workflow_task_attempt' => 2];
            $transport = new FakeTransport(handler: static fn (string $method, string $uri): array => match (true) {
                str_ends_with($uri, '/heartbeat') => $fence + ['renewed' => true],
                str_ends_with($uri, '/complete') => ['completed' => true],
                str_ends_with($uri, '/fail') => ['recorded' => true],
                default => throw new RuntimeException("Unexpected committed update replay request {$method} {$uri}."),
            });
            $client = new Client('https://replay.invalid', namespace: $namespace, transport: $transport, payloadProtection: $protection);
            $worker = new Worker($client, 'regression-corpus', workerId: $fence['lease_owner']);
            $worker->registerWorkflow($workflowType, static function (WorkflowContext $context): array {
                $context->sleep(10);

                return ['Value' => $context->updates('record')[0][0] ?? null];
            });
            $worker->registerUpdate($workflowType, 'record', static function (QueryContext $context, int $value) use (&$calls): int {
                ++$calls;

                return $value;
            });
            (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke($worker, $fence + [
                'workflow_id' => 'workflow-fixture', 'run_id' => 'run-fixture', 'workflow_type' => $workflowType,
                'payload_codec' => 'avro', 'arguments' => $client->encodePayload([], 'workflow_input'),
            ] + $task);

            return [$transport->requests[array_key_last($transport->requests)], $client];
        };

        [$fault] = $run(null, ['history_events' => $history]);
        if (!str_ends_with($fault['uri'], '/worker/workflow-tasks/claim/fail')) {
            throw new RuntimeException('The committed update replay did not fault its workflow task.');
        }
        $accepted = array_values(array_filter($history, static fn (array $event): bool =>
            ($event['event_type'] ?? null) === 'UpdateAccepted' && ($event['payload']['update_name'] ?? null) === 'record'))[0];
        [$claim] = $run(null, ['history_events' => [
            ...array_slice($history, 0, (int) $accepted['sequence']), ['event_type' => 'UpdateApplied'] + $accepted]]);
        if (!str_ends_with($claim['uri'], '/worker/workflow-tasks/claim/complete')) {
            throw new RuntimeException('The claimed update was not settled on its workflow task.');
        }
        $protection = new PayloadProtection([$keyId => $key], $keyId);
        [$recovered, $client] = $run($protection, ['history_events' => $history]);
        $command = $recovered['body']['commands'][0] ?? [];
        $value = isset($command['result']) ? $client->decodePayload($command['result'], 'workflow_result') : null;
        if ($value instanceof \DurableWorkflow\Codec\AvroMapValue) {
            $value = $value->toArray();
        }

        return [
            'task_failure' => array_intersect_key($fault['body']['failure'] ?? [], array_flip(['type', 'reason', 'sequence', 'message'])),
            'claimed_update' => $claim['body']['commands'][0] ?? null,
            'recovered' => [
                'type' => $command['type'] ?? null,
                'value_golden_case' => $value === ['Value' => PHP_INT_MAX] ? 'long_max' : 'other',
                'update_handler_calls' => $calls,
            ],
        ];
    }

    private static function protectedActivityResultFailure(string $workflowType, array $fixtureInput, array $history): array
    {
        [$namespace, $keyId, $keyHex] = $fixtureInput;
        $key = hex2bin($keyHex);
        if ($key === false) {
            throw new RuntimeException('The protected failure fixture key is invalid.');
        }
        $fence = ['task_id' => 'claim', 'lease_owner' => 'fixture-worker', 'workflow_task_attempt' => 2];
        $transport = new FakeTransport([$fence + ['renewed' => true], ['recorded' => true]]);
        $client = new Client('https://replay.invalid', namespace: $namespace, transport: $transport,
            payloadProtection: new PayloadProtection([$keyId => $key], $keyId));
        $worker = new Worker($client, 'regression-corpus', workerId: $fence['lease_owner']);
        $worker->registerWorkflow($workflowType, static fn (WorkflowContext $context): mixed =>
            $context->activity('echo', resultKind: ActivityResultKind::Long));
        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke($worker, $fence + [
            'workflow_type' => $workflowType,
            'arguments' => $client->encodePayload([], 'workflow_input'),
            'history_events' => $history,
        ]);
        $request = $transport->requests[array_key_last($transport->requests)];
        if (!str_ends_with($request['uri'], '/worker/workflow-tasks/claim/fail') || $request['body'] === null) {
            throw new RuntimeException('The protected replay did not report a workflow task failure.');
        }

        return $request['body'];
    }

    /**
     * @param list<mixed> $input
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $workflowTasks
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeWorkflowTasks(
        string $identity,
        string $workflowType,
        array $input,
        array $history,
        array $workflowTasks,
        array $fixture,
    ): array {
        $codec = new AvroPayloadCodec();
        $client = new Client(
            'https://replay.invalid',
            transport: new FakeTransport(),
            codec: $codec,
        );
        $worker = Worker::create($client, 'regression-corpus');
        if ($workflowType === 'golden.attributed-stateful') {
            $worker->register(ReplayRegressionAttributedStatefulWorkflow::class);
        } elseif ($workflowType === '0') {
            $worker->register(ReplayRegressionNumericWorkflow::class);
        } elseif ($workflowType === 'golden.attributed-nested-state') {
            $worker->register(ReplayRegressionAttributedNestedWorkflow::class);
        } else {
            $worker->registerWorkflow($workflowType, self::workflow($workflowType));
        }
        $harness = new WorkerTestHarness($worker, $client);
        $observedTasks = [];

        foreach ($workflowTasks as $index => $task) {
            if (!is_array($task)) {
                throw new RuntimeException("{$identity}.workflow_tasks.{$index} must be an object.");
            }
            $workflowId = $task['workflow_id'] ?? null;
            $runId = $task['run_id'] ?? null;
            if (!is_string($workflowId) || $workflowId === '' || !is_string($runId) || $runId === '') {
                throw new RuntimeException(
                    "{$identity}.workflow_tasks.{$index} must name non-empty workflow_id and run_id values.",
                );
            }

            $replay = null;
            try {
                $replay = $harness->runWorkflow(
                    $workflowType,
                    $input,
                    $history,
                    array_merge(self::taskAttributes($workflowType), [
                        'workflow_id' => $workflowId,
                        'run_id' => $runId,
                    ], array_intersect_key($task, ['replay_clock' => true])),
                );
                $commands = array_map(
                    static fn (array $command): array => self::decodeEnvelopes($command, $codec),
                    $replay->commands,
                );
                if ($replay->terminalFailure !== null) {
                    $failureCommand = [
                        'type' => 'fail_workflow',
                        'message' => $replay->terminalFailure->getMessage(),
                        'exception_type' => $replay->terminalFailure::class,
                    ];
                    if ($replay->failedActivitySequence !== null && $replay->failedActivityExecutionId !== null) {
                        $failureCommand['failed_step_sequence'] = $replay->failedActivitySequence;
                        $failureCommand['failed_activity_execution_id'] = $replay->failedActivityExecutionId;
                    }
                    $commands[] = $failureCommand;
                }
            } catch (WorkflowCancelled $exception) {
                $commands = [[
                    'type' => 'fail_workflow',
                    'message' => $exception->getMessage(),
                    'exception_type' => $exception::class,
                ]];
            } catch (NonDeterministicWorkflow $exception) {
                $commands = [[
                    'type' => 'replay_error',
                    'reason' => $exception->reason,
                    'sequence' => $exception->sequence,
                ]];
            }
            $observed = [
                'workflow_id' => $workflowId,
                'run_id' => $runId,
                'command_sequence' => $commands,
            ];
            if (count($commands) === 1) {
                $observed = array_merge($observed, $commands[0]);
            }
            $observedTasks[] = $observed;
        }

        $expected = $fixture['expected'] ?? null;
        if (!is_array($expected) || $expected === []) {
            throw new RuntimeException("{$identity}.expected must be a non-empty object.");
        }
        self::assertMatches($expected, ['workflow_tasks' => $observedTasks], "{$identity}.expected");

        return $observedTasks;
    }

    /** @return callable(WorkflowContext, mixed ...$input): mixed */
    private static function workflow(string $workflowType): callable
    {
        return match ($workflowType) {
            'golden.ordered-condition' => self::workflow('golden.signal'),
            'golden.signal-occurrence-unavailable', 'golden.signal-occurrence-deferred' => self::workflow('golden.signal'),
            'golden.telemetry-context' => static function (WorkflowContext $context): array {
                $result = $context->activity('golden.greet', ['Ada']);
                $fields = \DurableWorkflow\Telemetry\ExecutionTelemetry::current();

                return ['correlated' => ($fields['workflow_instance_id'] ?? null) === $context->workflowId
                    && ($fields['workflow_run_id'] ?? null) === $context->runId,
                    'namespace' => $fields['namespace'] ?? null, 'result' => $result];
            },
            'golden.entry-arguments-required' => static fn (WorkflowContext $context, int $amount, int $required): int => $amount + $required,
            'golden.entry-avro-maps' => static fn (WorkflowContext $context, array $empty, array $numeric): array => [
                count($empty), $numeric[42],
            ],
            'golden.catchable-command-payload' => static function (WorkflowContext $context): string {
                try {
                    $context->activity('billing.render_invoice_pdf', [[1 => 'a']]);
                } catch (CodecException) {
                    return 'caught';
                }

                return 'unexpected';
            },
            'golden.typed-activity-timeout' => static function (WorkflowContext $context): ?string {
                try {
                    $context->activity('work');
                } catch (ActivityTimedOut $failure) {
                    return $failure->timeoutKind?->value;
                }

                throw new RuntimeException('Expected the recorded timeout.');
            },
            'golden.nexus-caller' => static function (WorkflowContext $context): mixed {
                return $context->serviceOperation('billing', 'invoices', 'create', ['invoice_id' => 42],
                    ['idempotency_key' => 'call-key'])->responsePayload;
            },
            'golden.finally-disposal' => static function (WorkflowContext $context): void {
                try {
                    $context->sleep(1);
                } finally {
                    $context->activity('cleanup');
                }
            },
            'golden.invalid-activity-options' => static function (WorkflowContext $context, array $options): mixed {
                try {
                    return $context->activity('golden.greet', [], $options);
                } catch (\InvalidArgumentException $error) {
                    return $error->getMessage();
                }
            },
            'golden.single-activity' => static function (
                WorkflowContext $context,
                mixed $name,
                mixed $versionChangeId = null,
            ): mixed {
                $result = $context->activity('golden.greet', [$name]);
                if (is_string($versionChangeId)) {
                    $context->getVersion($versionChangeId, 1, 4);
                }

                return $result;
            },
            'golden.authored-replay-source' => [new ReplaySourceWorkflow(), 'reordered'],
            // sdk-php#434: only applied signals, and the one this task delivers.
            'golden.signal-applied' => static fn (WorkflowContext $context): array => ['signals' => $context->signals('approve')],
            // sdk-php#434: a decision taken from the signals visible to this task.
            // durable-workflow/server#1750: a wait on one signal that another signal name keeps waking.
            'golden.signal-nudged-condition' => static function (WorkflowContext $context): array {
                $context->waitCondition(static fn (): bool => $context->signals('release') !== [], key: 'release-nudged');

                return ['nudges' => $context->signals('nudge'), 'released' => $context->signals('release')];
            },
            'golden.mistyped-change-id' => static function (WorkflowContext $context): array {
                // A mistyped change ID in new code. A run from before the patch goes on in the old branch.
                $first = $context->activity('golden.first');

                return [$first, $context->patched("change\n"), $context->activity('golden.second')];
            },
            'golden.context-conditions' => static function (WorkflowContext $context): array {
                $failed = false;
                try {
                    $context->activity('golden.first', []);
                } catch (ActivityFailed) {
                    $failed = true;
                }
                $approved = $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], 'approve');
                $late = $context->waitCondition(static fn (): bool => $context->signals('late') !== [], 'late', 30);

                return ['failed' => $failed, 'approved' => $approved, 'late' => $late];
            },
            'golden.local-activity-before-cancellation' => static function (WorkflowContext $context): string {
                $context->localActivity('golden.first');
                $context->sleep(60);

                return 'missed';
            },
            'golden.shielded-condition-wait' => static function (WorkflowContext $context): string {
                $context->cancellationShield(static fn (): bool => $context->waitCondition(static fn (): bool => false, 'approved'));

                return 'approved';
            },
            'golden.timer' => static function (WorkflowContext $context, mixed $seconds): string {
                $context->sleep((float) $seconds);

                return 'timer-fired';
            },
            'golden.prepared-local-cleanup' => static function (WorkflowContext $context): void {
                try {
                    $context->sleep(10);
                } catch (WorkflowCancelled $cancelled) {
                    $context->cancellationShield(static fn () => $context->localActivity('golden.cleanup', options: ['cancellation_policy' => 'try_cancel']));
                    throw $cancelled;
                }
            },
            'golden.prepared-local-scoped-cleanup' => static fn (WorkflowContext $context) => $context->cancellationScope(
                static fn () => $context->cancellationScope(static function () use ($context): mixed {
                    try { $context->sleep(10); } catch (WorkflowCancelled) {
                        return $context->cancellationShield(static fn () => $context->localActivity('tests.scoped-cleanup', [], [
                            'retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [0]],
                        ]));
                    }
                    throw new RuntimeException('The original scoped timer must deliver cancellation.');
                }),
            ),
            'golden.prepared-local-group' => static fn (WorkflowContext $context): array => $context->all([
                static fn () => $context->localActivity('golden.first'),
                static fn () => $context->localActivity('golden.second'),
            ]),
            'golden.child-workflow' => static function (
                WorkflowContext $context,
                mixed $workflowType,
            ): array {
                $result = $context->childWorkflow((string) $workflowType, ['golden-input']);

                return ['child' => $result];
            },
            // .github#223: a signal to another workflow resolves from its recorded outcome.
            'golden.signal-external' => static function (WorkflowContext $context): array {
                $result = $context->signalExternalWorkflow('order-42', 'approve', ['Ada', 3]);

                return [
                    'outcome' => $result->outcome->value, 'reason' => $result->reason,
                    'target_run_id' => $result->targetRunId, 'target_command_id' => $result->targetCommandId,
                ];
            },
            // server#1598: history written from Avro JSON holds map entries in UTF-8 key order.
            // .github#879: 3 has the same meaning as a recorded 3.0.
            'golden.signal-external-amount' => static function (WorkflowContext $context, int $amount): array {
                $result = $context->signalExternalWorkflow('order-42', 'approve', ['Ada', $amount]);

                return ['outcome' => $result->outcome->value];
            },
            'golden.signal-external-map' => static function (WorkflowContext $context): array {
                $result = $context->signalExternalWorkflow('order-42', 'approve', [['zeta' => 1, 'alpha' => ['y' => true, 'b' => null]]]);

                return ['outcome' => $result->outcome->value];
            },
            'golden.child-start-handle' => static function (
                WorkflowContext $context,
                mixed $workflowType,
            ): array {
                $child = $context->startChildWorkflow((string) $workflowType, ['golden-input']);
                $identity = $child->identity();

                return ['identity' => [$identity->callId, $identity->workflowId, $identity->initialRunId], 'child' => $child->await()];
            },
            'golden.side-effect' => static function (WorkflowContext $context, mixed $value): array {
                $result = $context->sideEffect(static fn (): mixed => $value);

                return ['side_effect' => $result];
            },
            'golden.continue-as-new' => static function (WorkflowContext $context, mixed $value): never {
                $context->continueAsNew([$value], taskQueue: 'regression-corpus');
            },
            'golden.continue-as-new-promoted' => static function (WorkflowContext $context, mixed $value): never {
                $context->continueAsNew([$value], targetBuild: ContinueAsNewTargetBuild::Promoted);
            },
            'golden.search-attributes' => static function (WorkflowContext $context, mixed $status): string {
                $context->upsertSearchAttributes(['status' => $status]);

                return 'search-attributes-upserted';
            },
            'golden.condition-sequential-legacy' => static function (WorkflowContext $context): bool {
                $state = (object) ['signal' => 'first'];
                $predicate = static function () use ($context, $state): bool {
                    return $context->signals($state->signal) !== [];
                };
                $context->waitCondition($predicate, key: 'approval', timeout: 30);
                $state->signal = 'second';

                return $context->waitCondition($predicate, key: 'approval', timeout: 20);
            },
            'golden.signal' => static function (
                WorkflowContext $context,
                mixed $signalName,
            ): array {
                return match ($signalName) {
                    'condition:signal' => ['satisfied' => $context->waitCondition(
                        static fn (): bool => $context->signals('approve') !== [],
                        key: 'approval',
                        timeout: 30,
                    )],
                    'condition:timeout' => ['satisfied' => $context->waitCondition(
                        static fn (): bool => false,
                        key: 'approval-timeout',
                        timeout: 5,
                    )],
                    'condition:pending' => ['satisfied' => $context->waitCondition(
                        static fn (): bool => false,
                        key: 'approval-pending',
                        timeout: 60,
                    )],
                    default => ['signals' => $context->signals((string) $signalName)],
                };
            },
            'golden.update' => static function (
                WorkflowContext $context,
                mixed $updateName,
            ): array {
                if ($updateName === 'condition:update') {
                    return ['satisfied' => $context->waitCondition(
                        static fn (): bool => ($context->updates('approve')[0][0] ?? false) === true,
                        key: 'update-approval',
                    )];
                }

                return ['updates' => $context->updates((string) $updateName)];
            },
            'golden.mixed-version-zero' => static function (WorkflowContext $context): array {
                $version = $context->getVersion('corrected-zero', -7, 0);
                $patched = $context->patched('corrected-zero');
                $context->deprecatePatch('corrected-zero');
                $wider = $context->getVersion('corrected-zero', 0, 10);

                return [$version, $patched, $wider, $context->patched('corrected-zero')];
            },
            'golden.context-identity' => static fn (WorkflowContext $context): array => [
                'workflow_id' => $context->workflowId,
                'run_id' => $context->runId,
            ],
            'golden.timeout-cleanup-marker' => static function (WorkflowContext $context, string $mode): string {
                try {
                    $context->sleep(60);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interruption) {
                    if ($mode === 'copied') {
                        throw new \DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested(
                            requestId: $interruption->requestId, context: $interruption->context);
                    }
                    throw $interruption;
                }

                return 'not-interrupted';
            },
            'golden.cancellation' => static function (WorkflowContext $context): string {
                if ($context->isCancellationRequested()) {
                    $context->throwIfCancellationRequested();
                }

                return 'not-cancelled';
            },
            'golden.workflow-stream' => static function (WorkflowContext $context): string {
                $context->appendWorkflowStream('tokens', [
                    new WorkflowStreamAppendItem(['token' => 'hello']),
                    new WorkflowStreamAppendItem(payloadReference: 's3://payloads/token-2'),
                ]);
                $context->closeWorkflowStream('tokens');

                return 'done';
            },
            'golden.message-stream' => static function (WorkflowContext $context): array {
                return array_map(
                    static fn ($message): string => $message->messageId,
                    $context->messageStream('orders')->receive(),
                );
            },
            'golden.memo' => static function (WorkflowContext $context): string {
                $context->upsertMemo([
                    'text' => 'same',
                    'nested' => ['beta' => 2, 'alpha' => 1],
                    'long' => 7,
                    'double' => 7.0,
                    'negative_zero' => -0.0,
                    'binary' => AvroBinaryValue::fromBytes('same'),
                    'invalid_binary' => AvroBinaryValue::fromBytes("\xFF\x00"),
                ]);

                return 'memo-replayed';
            },
            'golden.saga' => static function (WorkflowContext $context, mixed $tripId): string {
                return $context->saga()->run(static function (Saga $saga) use ($context, $tripId): string {
                    $context->activity('golden.reserve-flight', [$tripId]);
                    $saga->addCompensation('python.cancel-flight', [$tripId]);

                    $context->activity('golden.reserve-hotel', [$tripId]);
                    $saga->addCompensation('python.cancel-hotel', [$tripId]);

                    $context->activity('golden.charge-card', [$tripId]);

                    return 'booked';
                });
            },
            'golden.explicit-parallel-failure-clock' => static function (WorkflowContext $context): array {
                try {
                    $context->all([
                        $context->deferActivity('clock-a'),
                        $context->deferActivity('clock-b'),
                    ], failurePolicy: 'propagate');
                } catch (ActivityFailed $failure) {
                    try {
                        $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP');
                    } catch (\DurableWorkflow\Exception\ReplayClockUnavailable) {
                        $time = null;
                    }

                    return ['activity' => $failure->activityType, 'failure_time' => $time];
                }

                return ['unexpected' => 'parallel group did not fail'];
            },
            'golden.parallel-failure-policy' => static function (WorkflowContext $context, string $policy): array {
                try {
                    $outcomes = $context->all([
                        $context->deferActivity('leading'),
                        $context->deferActivity('failing'),
                        $context->deferTimer(5),
                    ], failurePolicy: $policy);
                } catch (ActivityFailed $failure) {
                    return [$failure->activityType, $failure->getMessage()];
                }

                return array_map(
                    static fn ($outcome): array => [
                        $outcome->succeeded(),
                        $outcome->succeeded() ? $outcome->value : $outcome->failure->getMessage(),
                    ],
                    $outcomes,
                );
            },
            'golden.parallel' => static function (WorkflowContext $context, mixed $mode): array {
                try {
                    return match ($mode) {
                        'mixed-flat' => $context->all([
                            static fn () => $context->activity('golden.activity-one'),
                            static fn () => $context->childWorkflow('golden.child'),
                            static fn () => $context->sleep(1),
                        ]),
                        'mixed-nested' => $context->all([
                            static fn () => $context->activity('golden.activity-one'),
                            static fn () => $context->parallel([
                                static fn () => $context->childWorkflow('golden.child'),
                                static fn () => $context->sleep(1),
                            ]),
                        ]),
                        'cancellation' => $context->all([
                            static fn () => $context->sleep(1),
                            static fn () => $context->sleep(2),
                        ]),
                        'shape-change' => $context->all([
                            static fn () => $context->activity('golden.activity-one'),
                            static fn () => $context->activity('golden.activity-two'),
                            static fn () => $context->activity('golden.activity-three'),
                        ]),
                        default => $context->all([
                            static fn () => $context->activity('golden.activity-one'),
                            static fn () => $context->activity('golden.activity-two'),
                        ]),
                    };
                } catch (ActivityFailed|ChildWorkflowFailed|WorkflowCancelled $exception) {
                    return ['failure' => $exception::class];
                }
            },
            'golden.selection' => static function (WorkflowContext $context): array {
                $selected = $context->select([
                    'first' => static fn () => $context->activity('golden.activity-one'),
                    'second' => static fn () => $context->activity('golden.activity-two'),
                ]);

                return [
                    'key' => $selected->key,
                    'identity' => $selected->identity,
                    'value' => $selected->result(),
                ];
            },
            'golden.selection-handle-isolation' => self::selectionHandleIsolationWorkflow(),
            'golden.selection-child-group-await' => static function (WorkflowContext $context, bool $condition = false): array {
                $selected = $context->select([
                    'children' => static fn () => $context->all([
                        static fn () => $context->childWorkflow('golden.selection-child'),
                        static fn () => $context->childWorkflow('golden.selection-child'),
                    ]),
                    'deadline' => $condition
                        ? static fn () => $context->waitCondition(static fn (): bool => false, key: 'approval')
                        : static function () use ($context): void {
                            $context->sleep(1);
                        },
                ]);

                return $selected->handles['children']->await();
            },
            'golden.selection-incomplete-nested-member' => static function (WorkflowContext $context): array {
                $selected = $context->select([
                    'deadline' => static function () use ($context): void {
                        $context->sleep(0);
                    },
                    'nested' => static fn () => $context->all([
                        static fn () => $context->activity('golden.activity-one'),
                        static fn () => $context->activity('golden.activity-two'),
                    ]),
                ]);

                return ['key' => $selected->key];
            },
            self::BOUNDED_LOCAL_FAILURE => static function (WorkflowContext $context): array {
                try {
                    $context->localActivity('golden.bounded-local-failure', [], ['retry_policy' => ['max_attempts' => 1]]);
                    return ['unexpected_success' => true];
                } catch (ActivityFailed $failure) {
                    return ['marked' => str_contains($failure->getMessage(), '[truncated failure report;'),
                        'message_bytes' => strlen($failure->getMessage()), 'failure_type' => $failure->failureType,
                        'non_retryable' => $failure->nonRetryable];
                }
            },
            'golden.local-activity-recovered' => static fn (WorkflowContext $context): mixed =>
                $context->localActivity('golden.local-receipt'),
            // #381: the schedule fire that started the run, read from its ScheduleTriggered event.
            'golden.schedule-origin' => static function (WorkflowContext $context): string {
                $origin = $context->scheduleOrigin();

                return $origin === null ? 'unscheduled'
                    : $origin->scheduleId.'#'.$origin->triggerNumber.'@'.$origin->occurrenceTime?->format(DATE_ATOM);
            },
            'golden.local-activity-backoff-legacy' => static function (WorkflowContext $context): string {
                try {
                    $context->localActivity('golden.local-unavailable', [],
                        ['retry_policy' => ['max_attempts' => 4, 'backoff_seconds' => [1]]]);
                } catch (ActivityFailed) {
                    return 'retries-exhausted';
                }

                return 'unexpected-success';
            },
            'golden.local-activity-backoff-repeat' => static function (WorkflowContext $context): string {
                // .github#219: five attempts with backoff [1, 2] wait 1, 2, 2, 2 between them.
                try {
                    $context->localActivity('golden.local-unavailable', [],
                        ['retry_policy' => ['max_attempts' => 5, 'backoff_seconds' => [1, 2]]]);
                } catch (ActivityFailed) {
                    return 'retries-exhausted';
                }

                return 'unexpected-success';
            },
            'golden.local-activity-terminal-failure' => static function (WorkflowContext $context): never {
                $context->localActivity('golden.local-failure');

                throw new RuntimeException('Workflow failed after the local activity returned.');
            },
            'golden.completion-too-large' => static fn (WorkflowContext $context): string => 'refused-as-too-large',
            'golden.completion-history-limit' => static fn (WorkflowContext $context): string => 'refused-over-history-budget',
            'golden.completion-backend-loss', 'golden.completion-lock-pressure' => static fn (WorkflowContext $context): string =>
                'completion-after-backend-recovery',
            'golden.workflow-lease-recovery' => static fn (WorkflowContext $context): mixed =>
                $context->activity('golden.lease-receipt'),
            'golden.activity-completion-backend-loss' => static fn (WorkflowContext $context): mixed =>
                $context->activity('golden.backend-recovery'),
            'golden.redrive-reused-search-attributes-changed' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->upsertMemo(['stage' => 'greeting', 'customer' => $name]);
                $context->upsertSearchAttributes(['Stage' => 'approved']);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
            },
            'golden.redrive-reused-search-attribute-types' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->upsertMemo(['stage' => 'greeting', 'customer' => $name]);
                $context->upsertSearchAttributes(['Stage' => 'greeting'], ['Stage' => 'keyword']);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
            },
            'golden.redrive-reused-search-attributes-missing' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->upsertMemo(['stage' => 'greeting', 'customer' => $name]);
                $context->upsertSearchAttributes(['Stage' => 'greeting']);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
            },
            'golden.redrive-reused-markers' => static function (WorkflowContext $context, mixed $name): mixed {
                $token = $context->sideEffect(static function (): string {
                    ++self::$sideEffectCalls;

                    return bin2hex(random_bytes(8));
                });
                $version = $context->getVersion('redrive-markers', -1, 1);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name, $token, $version]);
            },
            'golden.business-replay-clock-selection' => static function (WorkflowContext $context): array {
                $selection = $context->select([
                    'first' => $context->deferActivity('golden.activity-one'),
                    'second' => $context->deferActivity('golden.activity-two'),
                ]);
                try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }

                return ['winner' => $selection->key, 'time' => $time];
            },
            'golden.business-replay-clock-group-failure' => static function (WorkflowContext $context): array {
                try { $context->all([$context->deferActivity('first'), $context->deferActivity('second')]); }
                catch (\DurableWorkflow\Exception\ActivityFailed $failure) { $message = $failure->getMessage(); }
                try { $failedTime = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $failedTime = null; }
                $context->all([$context->deferActivity('first'), $context->deferTimer(2)]);
                try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }

                return ['failure' => $message ?? 'missing', 'failed_time' => $failedTime, 'time' => $time];
            },
            'golden.business-replay-clock-group-condition' => static function (WorkflowContext $context): array {
                $values = $context->all([$context->deferCondition(static fn (): bool => true, 'clock-condition'), $context->deferTimer(2)]);
                try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }

                return ['values' => $values, 'time' => $time];
            },
            'golden.business-replay-clock-group-child' => static function (WorkflowContext $context): array {
                $values = $context->all([$context->deferChildWorkflow('clock-child'), $context->deferTimer(2)]);
                try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }

                return ['values' => $values, 'time' => $time];
            },
            'golden.business-replay-clock-group' => static function (WorkflowContext $context): array {
                $values = $context->all([$context->deferActivity('first'), $context->deferTimer(2)]);
                try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }

                return ['values' => $values, 'time' => $time];
            },
            'golden.activity-continuation-untimed-result' => static function (WorkflowContext $context): array {
                // Server #1078: a speculative result has no server-assigned time, so
                // business time at its boundary is unavailable; earlier boundaries keep theirs.
                $time = static function () use ($context): ?string {
                    try { return $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                    catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { return null; }
                };
                $first = $context->activity('continuation.first');
                $firstTime = $time();
                $second = $context->activity('continuation.second');

                return ['first' => $first, 'first_time' => $firstTime, 'second' => $second, 'second_time' => $time()];
            },
            'golden.business-replay-clock-child' => static function (WorkflowContext $context, int $count = 4): array {
                $outcomes = [];
                for ($index = 0; $index < $count; ++$index) {
                    try { $value = $context->childWorkflow('clock-child'); }
                    catch (\DurableWorkflow\Exception\ChildWorkflowFailed $failure) { $value = $failure->failureType; }
                    try { $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                    catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { $time = null; }
                    $outcomes[] = ['outcome' => $value, 'time' => $time];
                }

                return $outcomes;
            },
            'golden.business-replay-clock' => static function (WorkflowContext $context, mixed $name, mixed $seconds): array {
                // Test-only compatibility observation: an old product has no accessor.
                $read = static function () use ($context): ?string {
                    if (!method_exists($context, 'replayNow')) { return null; }
                    try { return $context->replayNow()->format('Y-m-d\TH:i:s.uP'); }
                    catch (\DurableWorkflow\Exception\ReplayClockUnavailable) { return null; }
                };
                $times = [$read()];
                $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
                $times[] = $read();
                $context->sleep((int) $seconds);
                $times[] = $read();

                return $times;
            },
            'golden.redrive-reused-timer' => static function (WorkflowContext $context, mixed $name, mixed $seconds): mixed {
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
                $context->sleep((int) $seconds);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
            },
            'golden.redrive-reused-cancellation-clock' => static function (WorkflowContext $context): float {
                try {
                    $context->sleep(10);
                } catch (WorkflowCancelled $cancelled) {
                    return $context->cancellationShield(static function () use ($context, $cancelled): float {
                        $context->activity('golden.redrive.cleanup');
                        $context->sleep(5);

                        return $cancelled->context->remaining();
                    });
                }

                return -1.0;
            },
            'golden.redrive-reused-upserts' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->upsertMemo(['stage' => 'greeting', 'customer' => $name]);
                $context->upsertSearchAttributes(['Stage' => 'greeting']);
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
            },
            'golden.redrive-reused-signal-wait' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], 'approve');
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
            },
            'golden.redrive-successor-markers' => static function (WorkflowContext $context, mixed $name): mixed {
                $context->sideEffect(static function (): string {
                    ++self::$sideEffectCalls;

                    return bin2hex(random_bytes(8));
                });
                $context->getVersion('redrive-markers', -1, 1);
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
            },
            'golden.redrive-successor-timer' => static function (WorkflowContext $context, mixed $name, mixed $seconds): mixed {
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
                $context->sleep((int) $seconds);

                return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
            },
            'golden.redrive-successor-cancellation-clock' => static function (WorkflowContext $context, mixed $name, mixed $seconds): mixed {
                $greeting = $context->activity('Tests\\Fixtures\\V2\\TestRedriveFirstActivity', [$name]);
                $context->sleep((int) $seconds);
                try {
                    return $context->activity('Tests\\Fixtures\\V2\\TestRedriveSecondActivity', [$greeting]);
                } catch (WorkflowCancelled $cancelled) {
                    return $cancelled->context->remaining();
                }
            },
            'golden.redrive-reused-upserts-cancellation-clock' => static function (WorkflowContext $context): float {
                $context->upsertMemo(['stage' => 'greeting', 'customer' => 'Taylor']);
                $context->upsertSearchAttributes(['Stage' => 'greeting']);
                try {
                    $context->sleep(10);
                } catch (WorkflowCancelled $cancelled) {
                    return $cancelled->context->remaining();
                }

                return -1.0;
            },
            default => throw new RuntimeException(
                "Replay fixture workflow {$workflowType} has no PHP implementation; "
                .'register its reproducer workflow in ReplayRegressionFixture.',
            ),
        };
    }

    /** @return callable(WorkflowContext): array<string, mixed> */
    private static function selectionHandleIsolationWorkflow(): callable
    {
        $handle = null;

        return static function (WorkflowContext $context) use (&$handle): array {
            $previousHandle = $handle;
            $selected = $context->select([
                'first' => static fn () => $context->activity('golden.activity-one'),
                'second' => static fn () => $context->activity('golden.activity-two'),
            ]);
            $handle = $selected->handles['second'];
            if ($previousHandle instanceof DurableOperationHandle) {
                return ['reused_value' => $previousHandle->await()];
            }

            return ['winner' => $selected->key];
        };
    }

    /**
     * @param list<mixed> $input
     * @param list<array<string, mixed>> $history
     * @param list<array<string, mixed>> $workflowTasks
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeLocalActivityContext(string $identity, array $input, array $history, array $workflowTasks, array $fixture): array
    {
        if (count($workflowTasks) !== 1) {
            throw new RuntimeException('The local context reproducer requires one original workflow task.');
        }
        $codec = new AvroPayloadCodec();
        $parent = $workflowTasks[0];
        $polled = false;
        $commands = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use ($parent, $input, $history, $codec, &$polled, &$commands): array {
            if (str_ends_with($uri, '/worker/register')) {
                return ['registered' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if ($polled) { return ['task' => null]; }
                $polled = true;

                return ['task' => $parent + ['task_id' => 'context-task', 'workflow_task_attempt' => 1, 'lease_owner' => 'context-worker',
                    'workflow_type' => 'golden.local-activity-context', 'payload_codec' => 'avro',
                    'arguments' => $codec->envelope($input), 'history_events' => $history]];
            }
            if (str_ends_with($uri, '/workflow-tasks/context-task/heartbeat')) {
                return ['task_id' => 'context-task', 'workflow_task_attempt' => 1, 'lease_owner' => 'context-worker', 'renewed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/context-task/complete')) {
                $commands = $body['commands'] ?? null;
                return ['completed' => true];
            }
            if (str_ends_with($uri, '/poll')) { return ['task' => null]; }
            throw new RuntimeException('Unexpected local context fixture request: '.$method.' '.$uri);
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec), 'regression-corpus', workerId: 'context-worker');
        $worker->registerWorkflow('golden.local-activity-context', static fn (WorkflowContext $context): mixed => $context->localActivity('golden.context'));
        $worker->registerActivity('golden.context', static fn (ActivityContext $context): array => [
            'workflow_id' => $context->workflowId ?? null, 'run_id' => $context->runId ?? null,
            'policy_provided' => $context->retryInfo->policyProvided ?? null,
            'last_configured_attempt' => isset($context->retryInfo) ? $context->retryInfo->isLastConfiguredAttempt() : null,
        ]);
        $worker->tick(0);
        if (!is_array($commands)) { throw new RuntimeException('Local context fixture did not complete its workflow task.'); }
        $observed = [['workflow_id' => $parent['workflow_id'], 'run_id' => $parent['run_id'],
            'command_sequence' => array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands)]];
        self::assertMatches($fixture['expected'], ['workflow_tasks' => $observed], "{$identity}.expected");

        return $observed;
    }

    /**
     * @param list<mixed> $input
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    /**
     * .github#219: run the real Worker local-activity executor, which owns the retry delays.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeLocalBackoffRepeat(string $identity, array $history, array $fixture): array
    {
        $codec = new AvroPayloadCodec();
        $completion = null;
        $transport = new \DurableWorkflow\Tests\Support\FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$completion, $history): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return $completion === null ? ['task' => ['task_id' => 'task', 'workflow_id' => 'workflow', 'run_id' => 'run',
                    'workflow_type' => 'golden.local-activity-backoff-repeat', 'lease_owner' => 'owner', 'payload_codec' => 'avro',
                    'history_events' => $history]] : ['task' => null];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/complete')) {
                $completion = $body;

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/heartbeat')) {
                return ['task_id' => 'task', 'workflow_task_attempt' => 1, 'lease_owner' => 'owner', 'renewed' => true];
            }

            return ['task' => null];
        });
        $now = 0.0;
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec), 'regression-corpus',
            workerId: 'owner', clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void { $now += $us / 1_000_000; });
        $worker->registerWorkflow('golden.local-activity-backoff-repeat', self::workflow('golden.local-activity-backoff-repeat'));
        $worker->registerActivity('golden.local-unavailable', static function (ActivityContext $_context): never {
            throw new RuntimeException('upstream unavailable');
        });
        $worker->tick(0);
        if (!is_array($completion)) {
            throw new RuntimeException("{$identity} produced no workflow completion.");
        }
        $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $completion['commands']);
        self::assertMatches($fixture['expected'], ['command_sequence' => $commands], $identity.'.expected');

        return $commands;
    }

    /**
     * durable-workflow/.github#234: answer one Server update validation task.
     *
     * @param list<mixed> $input the update arguments
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeUpdateValidation(string $identity, array $input, array $history, array $fixture): array
    {
        $observed = UpdateValidationScenario::run($input, $history);
        if ($observed['handler_calls'] !== 0) {
            throw new RuntimeException("{$identity} ran the update handler during validation.");
        }
        $commands = $observed['commands'];
        self::assertMatches($fixture['expected'], ['command_sequence' => $commands] + ($commands[0] ?? []), "{$identity}.expected");

        return $commands;
    }

    /**
     * .github#228: Server 3.6.0 refuses an oversized completion with a typed 413 before
     * reading it, and native Server 3.13.0 refuses one over its history-transaction
     * budget with a typed 409. The Worker fails the run on the same lease and never
     * resends it.
     *
     * @param list<mixed> $input
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function executeCompletionTooLarge(string $identity, array $input, array $fixture, string $workflowType): array
    {
        $historyLimit = $workflowType === 'golden.completion-history-limit';
        $codec = new AvroPayloadCodec();
        $fence = ['task_id' => 'too-large-task', 'workflow_task_attempt' => 1, 'lease_owner' => 'too-large-worker'];
        $bodies = [];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (
            $input, $codec, $fence, &$bodies, $historyLimit, $workflowType,
        ): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return $bodies === [] ? ['poll_status' => 'leased', 'task' => $fence + ['workflow_id' => 'too-large-workflow',
                    'run_id' => 'too-large-run', 'workflow_type' => $workflowType, 'payload_codec' => 'avro',
                    'arguments' => $codec->envelope($input), 'history_events' => []]] : ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/too-large-task/heartbeat')) {
                return $fence + ['renewed' => true];
            }
            if (str_ends_with($uri, '/too-large-task/complete')) {
                if (($body['lease_owner'] ?? null) !== $fence['lease_owner']
                    || ($body['workflow_task_attempt'] ?? null) !== $fence['workflow_task_attempt']) {
                    throw new RuntimeException('The structural-limit failure changed the original fence.');
                }
                if (in_array($body, $bodies, true)) {
                    throw new RuntimeException('The Worker resent the oversized workflow completion.');
                }
                $bodies[] = $body;
                if (count($bodies) === 1 && $historyLimit) {
                    $refusal = $fence + ['outcome' => 'completed', 'recorded' => false, 'run_id' => null, 'run_status' => null,
                        'created_task_ids' => [], 'reason' => 'history_transaction_limit_exceeded',
                        'limit_kind' => 'history_transaction_bytes', 'current_value' => 65, 'configured_limit' => 64];
                    unset($refusal['lease_owner']);
                    throw TransportException::fromResponse(409, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
                }
                if (count($bodies) === 1) {
                    $refusal = ['message' => 'Workflow task completion exceeds the maximum allowed size of 64 bytes.',
                        'reason' => 'payload_too_large', 'limit' => 64, 'limit_kind' => 'workflow_task_completion_bytes'];
                    throw TransportException::fromResponse(413, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
                }

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            throw new RuntimeException('Unexpected oversized completion request: '.$method.' '.$uri);
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec),
            'regression-corpus', workerId: 'too-large-worker');
        $worker->registerWorkflow($workflowType, self::workflow($workflowType));
        $worker->tick(0);
        if (count($bodies) !== 2) {
            throw new RuntimeException("{$identity} must send one refused completion and one structural failure.");
        }
        $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $bodies[1]['commands']);
        $message = $commands[0]['message'] ?? null;
        [$prefix, $limit] = $historyLimit
            ? ['Structural limit exceeded: history_transaction_bytes: ', 'would write 65 history bytes in one history transaction, over the server limit of 64 history bytes']
            : ['Structural limit exceeded: workflow_task_completion_bytes: ', 'over the server limit of 64 bytes'];
        if (!is_string($message) || !str_starts_with($message, $prefix) || !str_contains($message, $limit)) {
            throw new RuntimeException("{$identity} must name the refused limit in its structural failure.");
        }
        self::assertMatches($fixture['command_sequence'], $commands, "{$identity}.command_sequence");
        self::assertMatches($fixture['expected'], ['command_sequence' => $commands] + $commands[0], "{$identity}.expected");

        return $commands;
    }

    private static function executeFreshWorkflowPoll(string $identity, array $input, array $history, array $fixture): array
    {
        $codec = new AvroPayloadCodec();
        $fence = ['task_id' => 'fresh-task', 'workflow_task_attempt' => 1, 'lease_owner' => 'fresh-worker'];
        $commands = null;
        $renewals = 0;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (
            $input, $history, $codec, $fence, &$commands, &$renewals,
        ): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['poll_status' => 'leased', 'server_time' => '2026-07-18T00:00:00.000000Z',
                    'task' => $fence + ['workflow_id' => 'fresh-workflow', 'run_id' => 'fresh-run',
                        'workflow_type' => 'golden.workflow-fresh-grant', 'payload_codec' => 'avro',
                        'arguments' => $codec->envelope($input), 'history_events' => $history,
                        'lease_expires_at' => '2026-07-18T00:00:30.000000Z']];
            }
            if (str_ends_with($uri, '/fresh-task/heartbeat')) {
                ++$renewals;

                return $fence + ['renewed' => true];
            }
            if (str_ends_with($uri, '/fresh-task/complete')) {
                if (($body['lease_owner'] ?? null) !== $fence['lease_owner']
                    || ($body['workflow_task_attempt'] ?? null) !== $fence['workflow_task_attempt']) {
                    throw new RuntimeException('Fresh poll completion changed its original fence.');
                }
                $commands = $body['commands'] ?? null;

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            throw new RuntimeException('Unexpected fresh workflow poll request: '.$method.' '.$uri);
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec),
            'regression-corpus', workerId: 'fresh-worker');
        $worker->registerWorkflow('golden.workflow-fresh-grant', static fn (WorkflowContext $context): string => 'fresh-grant');
        $worker->tick(0);
        if (!is_array($commands)) {
            throw new RuntimeException('Fresh poll did not complete its workflow task.');
        }
        $commands = array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
        $observed = ['command_sequence' => $commands, 'initial_workflow_renewals' => $renewals] + $commands[0];
        self::assertMatches($fixture['expected'], $observed, "{$identity}.expected");

        return $commands;
    }

    /** @return array<string, mixed> */
    private static function taskAttributes(string $workflowType): array
    {
        return array_filter([
            'workflow_id' => 'regression-workflow',
            'run_id' => 'regression-inline',
            'cancel_requested' => $workflowType === 'golden.cancellation',
            'workflow_command_id' => $workflowType === 'golden.workflow-stream'
                ? '01JCOMMAND0000000000000000'
                : null,
        ], static fn (mixed $value): bool => $value !== null);
    }

    /**
     * @param array<string, mixed> $value
     * @return array<string, mixed>
     */
    private static function decodeEnvelopes(array $value, AvroPayloadCodec $codec): array
    {
        if (($value['type'] ?? null) === 'record_side_effect'
            && isset($value['result'])
            && is_string($value['result'])) {
            $value['result'] = $codec->decode($value['result']);
        }

        $decoded = [];
        foreach ($value as $key => $item) {
            if (is_array($item)
                && isset($item['codec'], $item['blob'])
                && is_string($item['codec'])
                && is_string($item['blob'])) {
                $decoded[$key] = $codec->decodeEnvelope($item);
                continue;
            }
            $decoded[$key] = is_array($item)
                ? self::decodeEnvelopes($item, $codec)
                : $item;
        }

        return $decoded;
    }

    /** @return list<array<string, mixed>> */
    private static function executeLocalActivityFailure(string $workflowType): array
    {
        $argumentMismatch = $workflowType === 'golden.local-activity-argument-mismatch';
        $task = [
            'task_id' => 'retry-task', 'workflow_task_attempt' => 1, 'lease_owner' => 'retry-worker',
            'workflow_id' => 'retry-workflow', 'run_id' => 'retry-run',
            'workflow_type' => $workflowType, 'payload_codec' => 'avro', 'history_events' => [],
        ];
        $commands = [];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($task, &$commands): array {
                if (str_ends_with($uri, '/workflow-tasks/poll')) {
                    return ['task' => $task, 'poll_status' => 'leased'];
                }
                if (str_ends_with($uri, '/heartbeat')) {
                    return ['renewed' => true] + $task;
                }
                if (str_ends_with($uri, '/workflow-tasks/retry-task/complete')) {
                    $commands = $body['commands'] ?? [];

                    return ['completed' => true];
                }

                return ['task' => null, 'poll_status' => 'empty'];
            });
        $codec = new AvroPayloadCodec();
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec), 'regression-corpus',
            workerId: 'retry-worker');
        $worker->registerWorkflow($workflowType, static function (WorkflowContext $context): bool {
            try {
                $context->localActivity('local.fail', options: [
                    'retry_policy' => ['max_attempts' => 3, 'non_retryable_error_types' => ['CodecException']],
                ]);
            } catch (ActivityFailed $failure) {
                return $failure->nonRetryable;
            }

            throw new RuntimeException('Expected a recorded local activity failure.');
        });
        $worker->registerActivity('local.fail', $argumentMismatch
            ? static fn (ActivityContext $context, int $amount): int => $amount
            : static function (ActivityContext $context): never {
                throw new CodecException('The activity failed.');
            });
        $worker->tick(0);

        return array_map(static fn (array $command): array => self::decodeEnvelopes($command, $codec), $commands);
    }

    /**
     * @param \Closure(): list<array<string, mixed>> $replay
     * @return array<string, mixed>
     */
    private static function commandsOrRefusal(\Closure $replay): array
    {
        try {
            return ['command_sequence' => $replay()];
        } catch (NonDeterministicWorkflow $refused) {
            return ['type' => 'replay_error', 'reason' => $refused->reason];
        }
    }
    private static function assertMatches(mixed $expected, mixed $actual, string $context): void
    {
        if (is_array($expected)) {
            if (!is_array($actual)) {
                throw new RuntimeException("{$context} must be an array.");
            }
            if (array_is_list($expected)
                && (!array_is_list($actual) || count($actual) !== count($expected))) {
                throw new RuntimeException("{$context} has the wrong list shape.");
            }
            foreach ($expected as $key => $value) {
                if (!array_key_exists($key, $actual)) {
                    throw new RuntimeException("{$context} is missing {$key}.");
                }
                self::assertMatches($value, $actual[$key], "{$context}.{$key}");
            }

            return;
        }

        if ($expected !== $actual) {
            throw new RuntimeException("{$context} does not match.");
        }
    }
}

class ReplayRegressionAttributedStatefulWorkflow
{
    private int $invocation = 0;


    /** @return array{workflow_id: string, run_id: string, invocation: int} */
    #[Workflow('golden.attributed-stateful')]
    public function run(WorkflowContext $context): array
    {
        return [
            'workflow_id' => $context->workflowId,
            'run_id' => $context->runId,
            'invocation' => ++$this->invocation,
        ];
    }
}

final class ReplayRegressionNumericWorkflow extends ReplayRegressionAttributedStatefulWorkflow
{
    #[Workflow('0')]
    public function run(WorkflowContext $context): array
    {
        return parent::run($context);
    }
}

final class ReplayRegressionAttributedNestedWorkflow
{
    private readonly object $state;

    public function __construct()
    {
        $this->state = (object) ['invocation' => 0];
    }

    #[Workflow('golden.attributed-nested-state')]
    public function run(WorkflowContext $context): array
    {
        return [
            'workflow_id' => $context->workflowId,
            'run_id' => $context->runId,
            'invocation' => ++$this->state->invocation,
        ];
    }
}
