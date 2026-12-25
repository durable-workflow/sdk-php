<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\UndeclaredStagedPatch;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkflowVersioningTest extends TestCase
{
    public function testPackageMetadataAdvertisesTheLanguageNeutralVersioningContract(): void
    {
        $manifest = json_decode(
            (string) file_get_contents(dirname(__DIR__).'/composer.json'),
            true,
            flags: JSON_THROW_ON_ERROR,
        );
        $metadata = $manifest['extra']['durable-workflow'] ?? [];

        self::assertTrue($metadata['version-markers'] ?? false);
        self::assertSame('record_version_marker', $metadata['version-marker-command'] ?? null);
        self::assertSame('VersionMarkerRecorded', $metadata['version-marker-history-event'] ?? null);
        self::assertSame(['patched', 'deprecatePatch'], $metadata['version-marker-helpers'] ?? null);
    }

    public function testNewRunsRecordOneStableDecisionPerChangeId(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $selected = $context->getVersion('checkout-routing', 1, 2);
            $raisedMaximum = $context->getVersion('checkout-routing', 2, 4);
            $patched = $context->patched('invoice-search');
            $context->deprecatePatch('invoice-search');

            return compact('selected', 'raisedMaximum', 'patched');
        });

        self::assertSame([
            [
                'type' => 'record_version_marker',
                'change_id' => 'checkout-routing',
                'version' => 2,
                'min_supported' => 1,
                'max_supported' => 2,
            ],
            [
                'type' => 'record_version_marker',
                'change_id' => 'invoice-search',
                'version' => 1,
                'min_supported' => -1,
                'max_supported' => 1,
            ],
            [
                'type' => 'complete_workflow',
                'result' => $result->commands[2]['result'],
            ],
        ], $result->commands);
        self::assertSame([
            'selected' => 2,
            'raisedMaximum' => 2,
            'patched' => true,
        ], $this->codec()->decodeEnvelope($result->commands[2]['result']));
    }

    public function testTrackedClaimUsesItsFrozenReadinessForTheFirstDecision(): void
    {
        $history = [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]];
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => null];
        $workflow = static fn (WorkflowContext $context): array => [$context->patched('rate'), $context->patched('rate')];
        foreach (['unready' => null, 'inactive' => -1, 'active' => 1] as $state => $version) {
            $result = (new Replayer($this->codec()))->replay($workflow, $history, [], 'test', [
                'workflow_task_turn' => $turn, 'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
                'last_history_sequence' => 1, 'staged_workflow_patch_state' => ['turn_sequence' => 1, 'states' => ['rate' => $state]],
            ]);
            $commands = $result->commands;
            self::assertSame($version === null ? ['complete_workflow'] : ['record_version_marker', 'complete_workflow'],
                array_column($commands, 'type'), $state);
            if ($version !== null) {
                self::assertSame($version, $commands[0]['version'], $state);
            }
            self::assertSame([$version === 1, $version === 1], $this->codec()->decodeEnvelope($commands[array_key_last($commands)]['result']), $state);
        }
    }

    /** .github#989: until 3.70.0, the run took the old branch, and nothing said why the patch never became ready. */
    public function testAStagedPatchThatTheWorkerDoesNotListStopsTheTask(): void
    {
        $replayer = new Replayer($this->codec());
        $history = [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]];
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => null];
        $claim = ['workflow_task_turn' => $turn, 'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
            'last_history_sequence' => 1, 'staged_workflow_patch_state' => ['turn_sequence' => 1, 'states' => ['rate' => 'unready']]];
        $reason = 'The patch "rate" is staged on the task queue, and the worker\'s supportedPatchIds doesn\'t list it. ';
        foreach ([
            [static fn (WorkflowContext $context): bool => $context->patched('rate'), [], $reason.'Add '],
            [static fn (WorkflowContext $context): bool => $context->patched('rate'), ['other'], $reason.'Add '],
            [static fn (WorkflowContext $context): int => $context->getVersion('rate', -1, 2), [], $reason.'Ask for it with patched() instead of getVersion(). '],
        ] as [$workflow, $listed, $message]) {
            try {
                $replayer->replay($workflow, $history, [], 'test', $claim, stagedPatchIds: $listed);
                self::fail('A staged patch that the worker does not list took a branch.');
            } catch (UndeclaredStagedPatch $refused) {
                self::assertStringStartsWith($message, $refused->getMessage());
            }
        }

        // Another patch of the same workflow is none of its business.
        $commands = $replayer->replay(static fn (WorkflowContext $context): bool => $context->patched('ordinary'), $history, [], 'test', $claim, stagedPatchIds: [])->commands;
        self::assertSame(['record_version_marker', 'complete_workflow'], array_column($commands, 'type'));
    }

    /** Such a run must not stop at a line that it has passed. Up to 3.70.0, the worker went on there without a word. */
    public function testARunThatPassedAStagedPatchOnTheOldBranchGoesOn(): void
    {
        $codec = $this->codec();
        $history = [
            ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
            ['sequence' => 2, 'event_type' => 'TimerScheduled', 'payload' => ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1]],
            ['sequence' => 3, 'event_type' => 'TimerFired', 'payload' => ['sequence' => 1, 'timer_id' => 'timer']],
        ];
        $turns = [
            ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 2],
            ['turn_sequence' => 2, 'history_start_sequence' => 2, 'history_end_sequence' => null],
        ];
        $commands = (new Replayer($codec))->replay(static function (WorkflowContext $context): array {
            $before = $context->patched('rate');
            $context->sleep(1);

            return [$before, $context->patched('rate')];
        }, $history, [], 'test', [
            'workflow_task_turn' => $turns[1], 'workflow_task_turns' => $turns, 'last_history_sequence' => 3,
            'workflow_task_turn_inputs' => [['turn_sequence' => 2, 'input_ordinal' => 1, 'history_sequence' => 3]],
            'staged_workflow_patch_state' => ['turn_sequence' => 2, 'states' => ['rate' => 'unready']],
        ], stagedPatchIds: [])->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame([false, false], $codec->decodeEnvelope($commands[0]['result']));
    }

    public function testMissingStagedReadinessKeepsTheLegacyBranchWithoutAWrite(): void
    {
        $codec = $this->codec();
        $history = [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]];
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => null];
        $workflow = static fn (WorkflowContext $context): array => [$context->patched('rate'), $context->patched('ordinary')];

        foreach ([[], [
            'workflow_task_turn' => $turn, 'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
            'last_history_sequence' => 1, 'staged_workflow_patch_state' => ['turn_sequence' => 1, 'states' => []],
        ]] as $claim) {
            $commands = (new Replayer($codec))->replay($workflow, $history, [], 'test', $claim, stagedPatchIds: ['rate'])->commands;
            self::assertSame(['record_version_marker', 'complete_workflow'], array_column($commands, 'type'));
            self::assertSame('ordinary', $commands[0]['change_id']);
            self::assertSame([false, true], $codec->decodeEnvelope($commands[1]['result']));
        }
    }

    public function testUntrackedRunsReplayDecisionsRecordedBeforeTheDeclaredPatchFallback(): void
    {
        // PHP SDK 3.52.0 recorded these ordinary markers for declared IDs on Servers without staged patches.
        $codec = $this->codec();
        $workflow = static fn (WorkflowContext $context): array => [
            $context->patched('rate'), $context->patched('rate'), $context->getVersion('format', 0, 3),
        ];
        $started = ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []];
        $cases = [
            'fresh run' => [[$started], [false, false, 3], ['format']],
            'recorded new branch' => [[$started, $this->marker(1, 'rate', 1, -1, 1), $this->marker(2, 'format', 2, 0, 3)], [true, true, 2], []],
            'recorded legacy branch' => [[$started, $this->marker(1, 'rate', -1, -1, 1), $this->marker(2, 'format', 0, 0, 3)], [false, false, 0], []],
            'patch reached after recorded work' => [[$started, $this->marker(1, 'format', 1, 0, 3)], [false, false, 1], []],
        ];
        foreach ($cases as $case => [$history, $result, $recorded]) {
            $commands = (new Replayer($codec))->replay($workflow, $history, [], 'test', stagedPatchIds: ['rate', 'format'])->commands;
            $markers = array_values(array_filter($commands, static fn (array $command): bool => $command['type'] === 'record_version_marker'));
            self::assertSame($recorded, array_column($markers, 'change_id'), $case);
            self::assertSame($result, $codec->decodeEnvelope($commands[array_key_last($commands)]['result']), $case);
        }
    }

    public function testTrackedClaimsStillRequireTheStagedRangeForADeclaredId(): void
    {
        $turn = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => null];
        try {
            (new Replayer($this->codec()))->replay(static fn (WorkflowContext $context): int => $context->getVersion('format', 0, 3),
                [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]], [], 'test', [
                    'workflow_task_turn' => $turn, 'workflow_task_turns' => [$turn], 'workflow_task_turn_inputs' => [],
                    'last_history_sequence' => 1, 'staged_workflow_patch_state' => ['turn_sequence' => 1, 'states' => []],
                ], stagedPatchIds: ['format']);
            self::fail('A tracked claim accepted a declared ID outside the staged range.');
        } catch (NonDeterministicWorkflow $exception) {
            self::assertSame('version_marker_incompatible_range', $exception->reason);
        }
    }

    public function testEarlierDecisionSurvivesTheRecordedTimerApplicationAndColdReplay(): void
    {
        $codec = $this->codec();
        $work = static function (WorkflowContext $context): array {
            $earlier = $context->patched('rate');
            $context->sleep(1);

            return [$earlier, $context->patched('rate'), $context->patched('fresh')];
        };
        $timer = ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1];
        $history = [
            ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
            ['sequence' => 2, 'event_type' => 'TimerScheduled', 'payload' => $timer],
            ['sequence' => 3, 'event_type' => 'TimerFired', 'recorded_at' => '2026-12-05T19:32:01Z', 'payload' => $timer],
        ];
        $first = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 2];
        $open = ['turn_sequence' => 2, 'history_start_sequence' => 3, 'history_end_sequence' => null];
        $input = ['history_sequence' => 3, 'turn_sequence' => 2];
        $live = (new Replayer($codec))->replay($work, $history, [], 'test', [
            'workflow_task_turn' => $open, 'workflow_task_turns' => [$first, $open], 'workflow_task_turn_inputs' => [],
            'workflow_task_pending_input' => $input, 'last_history_sequence' => 3,
            'staged_workflow_patch_state' => ['turn_sequence' => 2, 'states' => ['rate' => 'active', 'fresh' => 'active']],
        ])->commands;

        self::assertSame(['record_version_marker', 'complete_workflow'], array_column($live, 'type'));
        self::assertSame('fresh', $live[0]['change_id']);
        self::assertSame(1, $live[0]['version']);
        self::assertSame([false, false, true], $codec->decodeEnvelope($live[1]['result']));

        $history[] = ['sequence' => 4, 'event_type' => 'VersionMarkerRecorded', 'payload' => [
            'sequence' => 2, 'change_id' => 'fresh', 'version' => 1, 'min_supported' => -1,
            'max_supported' => 1, 'staged_workflow_patch' => true,
        ]];
        $history[] = ['sequence' => 5, 'event_type' => 'WorkflowCompleted', 'payload' => []];
        $cold = (new Replayer($codec))->replay($work, $history, [], 'test', [
            'workflow_task_turns' => [$first, array_replace($open, ['history_end_sequence' => 5])],
            'workflow_task_turn_inputs' => [$input],
        ])->commands;
        self::assertSame(['complete_workflow'], array_column($cold, 'type'));
        self::assertSame([false, false, true], $codec->decodeEnvelope($cold[0]['result']));
    }

    /** @param list<array<string, mixed>> $recorded Events after the second turn, which passed the group. */
    #[DataProvider('decisionsAfterAGroup')]
    public function testAPatchDecidesInTheTurnThatPassedAGroup(array $recorded, bool $secondTurnEnded, string $branch, array $commands): void
    {
        $codec = $this->codec();
        $work = static function (WorkflowContext $context): string {
            $context->all([$context->deferActivity('work', ['a']), $context->deferActivity('work', ['b'])]);

            return $context->activity('work', [$context->patched('rate') ? 'new' : 'old']);
        };
        $activity = static fn (int $sequence): array => ['sequence' => $sequence, 'activity_type' => 'work',
            'parallel_group_id' => 'parallel-activities:1:2', 'parallel_group_kind' => 'activity',
            'parallel_group_base_sequence' => 1, 'parallel_group_size' => 2, 'parallel_group_index' => $sequence - 1,
            'parallel_group_path' => [['parallel_group_id' => 'parallel-activities:1:2', 'parallel_group_kind' => 'activity',
                'parallel_group_base_sequence' => 1, 'parallel_group_size' => 2, 'parallel_group_index' => $sequence - 1]]];
        $history = [
            ['event_type' => 'WorkflowStarted', 'payload' => []],
            ['event_type' => 'ActivityScheduled', 'payload' => $activity(1)],
            ['event_type' => 'ActivityScheduled', 'payload' => $activity(2)],
            ['event_type' => 'ActivityCompleted', 'payload' => [...$activity(1), 'result' => $codec->envelope('a')]],
            ['event_type' => 'ActivityCompleted', 'payload' => [...$activity(2), 'result' => $codec->envelope('b')]],
            ...$recorded,
        ];
        $history = array_map(static fn (array $event, int $index): array => ['sequence' => $index + 1, ...$event], $history, array_keys($history));
        $turns = [['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 3],
            ['turn_sequence' => 2, 'history_start_sequence' => 5, 'history_end_sequence' => $secondTurnEnded ? 5 + count($recorded) : null]];
        if ($secondTurnEnded) {
            $turns[] = ['turn_sequence' => 3, 'history_start_sequence' => count($history), 'history_end_sequence' => null];
        }
        // The Server names no turn for the end of the group.
        $result = (new Replayer($codec))->replay($work, $history, [], 'test', [
            'workflow_task_turn' => $turns[count($turns) - 1], 'workflow_task_turns' => $turns, 'workflow_task_turn_inputs' => [],
            'last_history_sequence' => count($history),
            'staged_workflow_patch_state' => ['turn_sequence' => count($turns), 'states' => ['rate' => 'active']],
        ])->commands;

        self::assertSame($commands, array_column($result, 'type'));
        if ($commands !== []) {
            self::assertSame([$branch], $codec->decodeEnvelope($result[count($result) - 1]['arguments']));
        }
    }

    /** @return iterable<string, array{list<array<string, mixed>>, bool, string, list<string>}> */
    public static function decisionsAfterAGroup(): iterable
    {
        yield 'a new decision' => [[], false, 'new', ['record_version_marker', 'schedule_activity']];
        yield 'SDK 3.69 took the old branch and recorded a step' => [
            [['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 3, 'activity_type' => 'work']]], true, 'old', []];
        yield 'SDK 3.69 took the old branch and recorded nothing' => [[], true, 'old', ['schedule_activity']];
    }

    public function testRecordedDecisionSurvivesUpgradeRedeliveryRestartAndCompletedReplay(): void
    {
        $sideEffectCalls = 0;
        $history = [
            $this->marker(1, 'checkout-routing', 2, 1, 2),
            [
                'event_type' => 'SideEffectRecorded',
                'payload' => [
                    'sequence' => 2,
                    'result' => $this->codec()->envelope('committed'),
                ],
            ],
            ['event_type' => 'WorkflowCompleted', 'payload' => []],
        ];
        $workflow = static function (WorkflowContext $context) use (&$sideEffectCalls): array {
            $version = $context->getVersion('checkout-routing', 2, 5);
            $captured = $context->sideEffect(static function () use (&$sideEffectCalls): string {
                ++$sideEffectCalls;

                return 'must-not-run';
            });

            return compact('version', 'captured');
        };

        $firstDelivery = $this->replay($workflow, $history)->commands;
        $redelivery = $this->replay($workflow, $history)->commands;
        $coldWorker = (new Replayer($this->codec()))->replay(
            $workflow,
            $history,
            [],
            'php-workers',
            ['workflow_id' => 'checkout-1', 'run_id' => 'run-1'],
        )->commands;

        self::assertSame($firstDelivery, $redelivery);
        self::assertSame($firstDelivery, $coldWorker);
        self::assertSame(['complete_workflow'], array_column($firstDelivery, 'type'));
        self::assertSame(
            ['version' => 2, 'captured' => 'committed'],
            $this->codec()->decodeEnvelope($firstDelivery[0]['result']),
        );
        self::assertSame(0, $sideEffectCalls);
    }

    public function testPatchIntroducedBeforeRecordedWorkUsesTheLegacyDecisionWithoutAddingAMarker(): void
    {
        $history = [[
            'event_type' => 'ActivityCompleted',
            'payload' => [
                'sequence' => 1,
                'activity_type' => 'legacy.checkout',
                'result' => $this->codec()->envelope('legacy-result'),
            ],
        ]];

        $result = $this->replay(static function (WorkflowContext $context): array {
            $patched = $context->patched('checkout-routing');
            $activity = $context->activity('legacy.checkout');

            return compact('patched', 'activity');
        }, $history);

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame(
            ['patched' => false, 'activity' => 'legacy-result'],
            $this->codec()->decodeEnvelope($result->commands[0]['result']),
        );
    }

    public function testCompletedHistoryWithoutAMarkerUsesTheLegacyDecisionOnColdReplay(): void
    {
        $result = $this->replay(
            static fn (WorkflowContext $context): int => $context->getVersion('terminal-format', -1, 3),
            [['event_type' => 'WorkflowCompleted', 'payload' => []]],
        );

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame(-1, $this->codec()->decodeEnvelope($result->commands[0]['result']));
    }

    public function testLegacyHistoryFailsWhenTheCurrentRangeDropsTheLegacyDecision(): void
    {
        try {
            $this->replay(
                static fn (WorkflowContext $context): int => $context->getVersion('checkout-routing', 1, 3),
                [[
                    'event_type' => 'ActivityCompleted',
                    'payload' => [
                        'sequence' => 1,
                        'activity_type' => 'legacy.checkout',
                        'result' => $this->codec()->envelope('legacy-result'),
                    ],
                ]],
            );
            self::fail('Legacy history must be refused after its decision leaves the supported range.');
        } catch (NonDeterministicWorkflow $exception) {
            self::assertSame('version_marker_incompatible_range', $exception->reason);
            self::assertSame(1, $exception->sequence);
            self::assertStringContainsString('checkout-routing', $exception->getMessage());
        }
    }

    public function testIndependentChangesAndWorkflowFibersDoNotShareDecisions(): void
    {
        $history = [
            $this->marker(1, 'catalog-layout', 1, 1, 1),
            $this->marker(2, 'invoice-search', 3, 2, 3),
        ];
        $replayed = $this->replay(
            static fn (WorkflowContext $context): array => [
                $context->getVersion('catalog-layout', 1, 4),
                $context->getVersion('invoice-search', 3, 5),
            ],
            $history,
        );

        self::assertSame(
            [1, 3],
            $this->codec()->decodeEnvelope($replayed->commands[0]['result']),
        );

        $replayer = new Replayer($this->codec());
        $interleaved = $replayer->replay(
            static function (WorkflowContext $context) use ($replayer): array {
                $outer = $context->getVersion('isolated-change', 1, 1);
                $nested = $replayer->replay(
                    static fn (WorkflowContext $nestedContext): int => $nestedContext->getVersion(
                        'isolated-change',
                        1,
                        4,
                    ),
                    [],
                    [],
                    'nested-workers',
                );

                return [$outer, $nested->commands[0]['version']];
            },
            [],
            [],
            'php-workers',
        );

        self::assertSame(1, $interleaved->commands[0]['version']);
        self::assertSame(
            [1, 4],
            $this->codec()->decodeEnvelope($interleaved->commands[1]['result']),
        );
    }

    #[DataProvider('invalidCallProvider')]
    public function testInvalidCallsFailWithTypedDiagnosticsBeforeLaterSideEffects(
        callable $workflow,
        string $reason,
        string $changeId,
    ): void {
        $sideEffectCalls = 0;

        try {
            $this->replay(static function (WorkflowContext $context) use ($workflow, &$sideEffectCalls): void {
                $workflow($context);
                $context->sideEffect(static function () use (&$sideEffectCalls): string {
                    ++$sideEffectCalls;

                    return 'must-not-run';
                });
            });
            self::fail('The invalid version call must fail replay.');
        } catch (NonDeterministicWorkflow $exception) {
            self::assertSame($reason, $exception->reason);
            self::assertStringContainsString($changeId, $exception->getMessage());
        }

        self::assertSame(0, $sideEffectCalls);
    }

    /** @return iterable<string, array{callable(WorkflowContext): void, string, string}> */
    public static function invalidCallProvider(): iterable
    {
        yield 'empty change ID' => [
            static fn (WorkflowContext $context) => $context->getVersion('', 1, 2),
            'version_change_id_invalid',
            'change ID',
        ];
        yield 'blank change ID' => [
            static fn (WorkflowContext $context) => $context->patched('   '),
            'version_change_id_invalid',
            'change ID',
        ];
        yield 'reversed range' => [
            static fn (WorkflowContext $context) => $context->getVersion('checkout-routing', 3, 2),
            'version_range_invalid',
            'checkout-routing',
        ];
        yield 'range outside protocol integer' => [
            static fn (WorkflowContext $context) => $context->getVersion(
                'checkout-routing',
                -2_147_483_649,
                2,
            ),
            'version_range_invalid',
            'checkout-routing',
        ];
    }

    #[DataProvider('compatibleMixedVersionProvider')]
    public function testCompatibleHelpersShareFreshAndColdNumericDecisions(int $version): void
    {
        $workflow = static function (WorkflowContext $context) use ($version): array {
            $selected = $context->getVersion('mixed', -7, $version);
            $patched = $context->patched('mixed');
            $context->deprecatePatch('mixed');
            $wider = $context->getVersion('mixed', -1, 10);

            return [$selected, $patched, $wider, $context->patched('mixed')];
        };

        $fresh = $this->replay($workflow);
        self::assertSame(['record_version_marker', 'complete_workflow'], array_column($fresh->commands, 'type'));
        self::assertSame($version, $fresh->commands[0]['version']);
        $expected = [$version, $version === 1, $version, $version === 1];
        self::assertSame($expected, $this->codec()->decodeEnvelope($fresh->commands[1]['result']));

        $history = [$this->marker(1, 'mixed', $version, -7, $version)];
        foreach ([$history, [...$history, ['event_type' => 'WorkflowCompleted', 'payload' => []]]] as $delivery) {
            $cold = $this->replay($workflow, $delivery);
            self::assertSame(['complete_workflow'], array_column($cold->commands, 'type'));
            self::assertSame($expected, $this->codec()->decodeEnvelope($cold->commands[0]['result']));
        }
    }

    /** @return iterable<string, array{int}> */
    public static function compatibleMixedVersionProvider(): iterable
    {
        yield 'legacy' => [-1];
        yield 'zero' => [0];
        yield 'patched' => [1];
    }

    public function testPatchFirstKeepsItsDecisionAcrossNumericCalls(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $patched = $context->patched('mixed');
            $version = $context->getVersion('mixed', 0, 7);
            $context->deprecatePatch('mixed');

            return [$patched, $version];
        });

        self::assertSame(['record_version_marker', 'complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame([true, 1], $this->codec()->decodeEnvelope($result->commands[1]['result']));
    }

    public function testLegacyMixedHelpersDoNotConsumeTheNextActivity(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $version = $context->getVersion('mixed', -1, 7);
            $patched = $context->patched('mixed');
            $context->deprecatePatch('mixed');

            return [$version, $patched, $context->activity('legacy.checkout')];
        }, [[
            'event_type' => 'ActivityCompleted',
            'payload' => [
                'sequence' => 1, 'activity_type' => 'legacy.checkout',
                'result' => $this->codec()->envelope('original-result'),
            ],
        ]]);

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame([-1, false, 'original-result'], $this->codec()->decodeEnvelope($result->commands[0]['result']));
    }

    public function testDuplicateCallsRejectIncompatibleBoundsAcrossHelperKinds(): void
    {
        $workflows = [
            'incompatible bounds' => [
                static function (WorkflowContext $context): void {
                    $context->getVersion('checkout-routing', 1, 2);
                    $context->getVersion('checkout-routing', 3, 4);
                },
                'version_marker_incompatible_range',
            ],
            'helper switch with incompatible bounds' => [
                static function (WorkflowContext $context): void {
                    $context->patched('checkout-routing');
                    $context->getVersion('checkout-routing', 2, 7);
                },
                'version_marker_incompatible_range',
            ],
        ];

        foreach ($workflows as $name => [$workflow, $reason]) {
            $sideEffectCalls = 0;
            $guardedWorkflow = static function (WorkflowContext $context) use (
                $workflow,
                &$sideEffectCalls,
            ): void {
                $workflow($context);
                $context->sideEffect(static function () use (&$sideEffectCalls): string {
                    ++$sideEffectCalls;

                    return 'must-not-run';
                });
            };
            try {
                $this->replay($guardedWorkflow);
                self::fail("{$name} must fail replay.");
            } catch (NonDeterministicWorkflow $exception) {
                self::assertSame($reason, $exception->reason, $name);
                self::assertStringContainsString('checkout-routing', $exception->getMessage(), $name);
            }
            self::assertSame(0, $sideEffectCalls, $name);
        }
    }

    public function testReplayRejectsARecordedVersionOutsideTheCurrentRangeBeforeSideEffects(): void
    {
        $sideEffectCalls = 0;
        $workflow = static function (WorkflowContext $context) use (&$sideEffectCalls): void {
            $context->getVersion('checkout-routing', 2, 4);
            $context->sideEffect(static function () use (&$sideEffectCalls): string {
                ++$sideEffectCalls;

                return 'must-not-run';
            });
        };

        try {
            $this->replay($workflow, [$this->marker(1, 'checkout-routing', 1, 1, 2)]);
            self::fail('The unsupported recorded version must fail replay.');
        } catch (NonDeterministicWorkflow $exception) {
            self::assertSame('version_marker_incompatible_range', $exception->reason);
            self::assertSame(1, $exception->sequence);
            self::assertStringContainsString('checkout-routing', $exception->getMessage());
        }

        self::assertSame(0, $sideEffectCalls);
    }

    #[DataProvider('malformedHistoryProvider')]
    public function testMalformedOrDuplicateMarkersFailBeforeWorkflowCode(
        array $history,
        string $reason,
    ): void {
        $workflowStarted = false;

        try {
            $this->replay(
                static function (WorkflowContext $context) use (&$workflowStarted): int {
                    $workflowStarted = true;

                    return $context->getVersion('checkout-routing', 1, 4);
                },
                $history,
            );
            self::fail('Malformed version-marker history must fail replay.');
        } catch (NonDeterministicWorkflow $exception) {
            self::assertSame($reason, $exception->reason);
        }

        self::assertFalse($workflowStarted);
    }

    /** @return iterable<string, array{list<array<string, mixed>>, string}> */
    public static function malformedHistoryProvider(): iterable
    {
        $marker = static fn (array $payload): array => [
            'event_type' => 'VersionMarkerRecorded',
            'payload' => $payload,
        ];
        $valid = [
            'sequence' => 1,
            'change_id' => 'checkout-routing',
            'version' => 2,
            'min_supported' => 1,
            'max_supported' => 2,
        ];

        yield 'missing sequence' => [[$marker(array_diff_key($valid, ['sequence' => true]))], 'version_marker_sequence_invalid'];
        yield 'empty change ID' => [[$marker(array_merge($valid, ['change_id' => '']))], 'version_marker_field_missing'];
        yield 'non-integer version' => [[$marker(array_merge($valid, ['version' => '2']))], 'version_marker_field_missing'];
        yield 'missing minimum' => [[$marker(array_diff_key($valid, ['min_supported' => true]))], 'version_marker_field_missing'];
        yield 'reversed recorded range' => [[
            $marker(array_merge($valid, ['min_supported' => 3])),
        ], 'version_marker_history_range_invalid'];
        yield 'version outside recorded range' => [[
            $marker(array_merge($valid, ['version' => 4])),
        ], 'version_marker_history_range_invalid'];
        yield 'two marker events at one sequence' => [[
            $marker($valid),
            $marker(array_merge($valid, ['change_id' => 'other-change'])),
        ], 'duplicate_version_marker_record'];
        yield 'one change ID at two sequences' => [[
            $marker($valid),
            $marker(array_merge($valid, ['sequence' => 2])),
        ], 'duplicate_version_marker'];
        yield 'marker collides with another durable command' => [[
            $marker($valid),
            ['event_type' => 'SideEffectRecorded', 'payload' => ['sequence' => 1]],
        ], 'durable_command_sequence_collision'];
    }

    /**
     * @param callable(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     */
    private function replay(callable $workflow, array $history = []): \DurableWorkflow\Worker\ReplayResult
    {
        return (new Replayer($this->codec()))->replay(
            $workflow,
            $history,
            [],
            'php-workers',
            ['workflow_id' => 'checkout-1', 'run_id' => 'run-1'],
        );
    }

    /** @return array{event_type: string, payload: array<string, mixed>} */
    private function marker(
        int $sequence,
        string $changeId,
        int $version,
        int $minSupported,
        int $maxSupported,
    ): array {
        return [
            'event_type' => 'VersionMarkerRecorded',
            'payload' => [
                'sequence' => $sequence,
                'change_id' => $changeId,
                'version' => $version,
                'min_supported' => $minSupported,
                'max_supported' => $maxSupported,
            ],
        ];
    }

    private function codec(): AvroPayloadCodec
    {
        return new AvroPayloadCodec();
    }
}
