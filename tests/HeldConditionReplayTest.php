<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\HeldConditionWorkflows;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A wait that already holds records nothing, and must not claim the wait a later call recorded (#771). */
final class HeldConditionReplayTest extends TestCase
{
    /** What every workflow returns when each wait that holds is true. */
    private const RESULTS = [
        'no-key' => [true, true, 'after'],
        'same-key' => [true, true, 'after'],
        'own-keys' => [true, true, 'after'],
        'zero-timeout' => [false, true, 'after'],
        'later-timeout' => [true, false, 'after'],
        'alternating' => [true, true, true, true],
        'loop' => [true, true, true, true],
        'before-group' => [true, [true, 'member']],
        'group-first' => [[true, false], true],
        'group-middle-no-key' => [[false, true, false], true],
        'group-last-same-key' => [[false, true], true],
        'group-timer' => [[true, null], true],
        'group-activity' => [['member', true], true],
        'group-all-held' => [[true, true], [true, false]],
        'group-nested' => [[[true, 'member'], [true], null], true],
        'group-settle' => [[true, null, 'member'], true],
        'group-loop' => [[true, true, true], [true, true, true]],
    ];

    /**
     * Releases before 3.63.2 opened a grouped wait that already held, so it could time out. The
     * timeout is history: the run keeps the false it went on with.
     */
    private const RECORDED_TIMEOUTS = [
        'group-first' => [[false, false], true],
        'group-middle-no-key' => [[false, false, false], true],
        'group-last-same-key' => [[false, false], true],
    ];

    /** @return iterable<string, array{string, string, ?int, list<array<string, mixed>>, mixed}> */
    public static function recordedRuns(): iterable
    {
        foreach (glob(__DIR__.'/fixtures/held-conditions/*.json') ?: [] as $path) {
            $fixture = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
            foreach ($fixture['runs'] as $type => $run) {
                $expected = ($fixture['recorded_with'] === '3.63.2' ? [] : self::RECORDED_TIMEOUTS)[$type] ?? self::RESULTS[$type];
                yield basename($path, '.json').' '.$type => [$type, $run['run_id'], $run['events_before_upgrade'], $run['history'], $expected];
            }
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('recordedRuns')]
    public function testRecordedRunsReplayToTheirResult(string $type, string $runId, ?int $upgradedAt, array $history, mixed $expected): void
    {
        self::assertSame('WorkflowCompleted', array_pop($history)['event_type']);
        $result = $this->replay(HeldConditionWorkflows::all()[$type], $history, $type, $runId);

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame($expected, (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
        if ($upgradedAt !== null) {
            // The history as the released SDK left it, stuck or waiting.
            $result = $this->replay(HeldConditionWorkflows::all()[$type], array_slice($history, 0, $upgradedAt), $type, $runId);
            self::assertNotContains('complete_workflow', array_column($result->commands, 'type'));
        }
    }

    public function testEveryRecordedReleaseCoversEveryWorkflow(): void
    {
        $covered = [];
        foreach (self::recordedRuns() as $name => $_) {
            [$file, $type] = explode(' ', $name);
            $covered[$file][] = $type;
        }
        $types = array_keys(HeldConditionWorkflows::all());
        self::assertSame(array_keys(self::RESULTS), $types);
        self::assertSame($types, $covered['sdk-3.63.2']);
        self::assertSame($types, $covered['sdk-3.63.1-upgraded']);
        // Explicit group policies are newer than these two releases.
        self::assertSame(array_values(array_diff($types, ['group-settle'])), $covered['sdk-3.9.2-upgraded']);
        self::assertSame(array_values(array_diff($types, ['group-settle'])), $covered['sdk-2.5.2-upgraded']);
    }

    /** @return iterable<string, array{Closure, list<array{string, ?string, int}>, mixed}> */
    public static function newGroups(): iterable
    {
        $holds = static fn (): bool => true;
        $never = static fn (): bool => false;
        foreach (['no key' => [null, null], 'same key' => ['k', 'k'], 'different keys' => ['a', 'b']] as $name => [$a, $b]) {
            yield "first, {$name}" => [static fn (WorkflowContext $c): array => $c->all([$c->deferCondition($holds, $a), $c->deferCondition($never, $b)]),
                [['open_condition_wait', 'php:condition-wait:1', 1]]];
            yield "last, {$name}" => [static fn (WorkflowContext $c): array => $c->all([$c->deferCondition($never, $a), $c->deferCondition($holds, $b)]),
                [['open_condition_wait', 'php:condition-wait:0', 1]]];
            yield "middle, {$name}" => [static fn (WorkflowContext $c): array => $c->all([$c->deferTimer(5), $c->deferCondition($holds, $a), $c->deferCondition($never, $b)]),
                [['start_timer', null, 2], ['open_condition_wait', 'php:condition-wait:1', 2]]];
        }
        yield 'none holds' => [static fn (WorkflowContext $c): array => $c->all([$c->deferCondition($never), $c->deferCondition($never)]),
            [['open_condition_wait', 'php:condition-wait:0', 2], ['open_condition_wait', 'php:condition-wait:1', 2]]];
        yield 'all hold' => [static fn (WorkflowContext $c): array => $c->all([$c->deferCondition($holds), $c->deferCondition($holds)]), []];
    }

    /** @param list<array{string, ?string, int}> $expected */
    #[DataProvider('newGroups')]
    public function testANewGroupRecordsOnlyMembersThatHaveToWait(Closure $workflow, array $expected): void
    {
        $commands = $this->replay($workflow, [])->commands;
        if ($expected === []) {
            self::assertSame(['complete_workflow'], array_column($commands, 'type'));
            self::assertSame([true, true], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));

            return;
        }
        self::assertSame($expected, array_map(static fn (array $command): array => [
            $command['type'], $command['condition_wait_occurrence_id'] ?? null, $command['parallel_group_size'],
        ], $commands));
        self::assertSame(range(0, count($expected) - 1), array_column($commands, 'parallel_group_index'));
    }

    public function testAnOpenGroupedWaitThatHoldsByNowIsNotTakenForOneLeftOut(): void
    {
        $workflow = static fn (WorkflowContext $context): array => $context->all([
            $context->deferCondition(static fn (): bool => true, 'k'),
            $context->deferCondition(static fn (): bool => true, 'k'),
            $context->deferTimer(5),
        ]);
        $path = [['parallel_group_id' => 'parallel-calls:1:2', 'parallel_group_kind' => 'mixed', 'parallel_group_base_sequence' => 1,
            'parallel_group_size' => 2, 'parallel_group_index' => 0]];
        $timer = $path;
        $timer[0]['parallel_group_index'] = 1;
        $result = $this->replay($workflow, [
            self::openedWait(1, 'php:condition-wait:1', [...$path[0], 'parallel_group_path' => $path]),
            ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 2, 'timer_id' => 't', 'delay_seconds' => 5, ...$timer[0], 'parallel_group_path' => $timer]],
        ]);

        self::assertSame([], $result->commands);
    }

    public function testAnUnclaimedWaitKeepsItsMismatch(): void
    {
        try {
            $this->replay(static fn (WorkflowContext $context): bool => $context->waitCondition(static fn (): bool => true, 'k'),
                [self::openedWait(1, 'php:condition-wait:1')]);
            self::fail('The recorded wait belongs to no call.');
        } catch (NonDeterministicWorkflow $mismatch) {
            self::assertSame('condition_wait_occurrence_mismatch', $mismatch->reason);
            self::assertSame(1, $mismatch->sequence);
        }
    }

    public function testAnEarlierRecordedWaitCannotBePassedOver(): void
    {
        $evaluations = 0;
        $workflow = static function (WorkflowContext $context) use (&$evaluations): void {
            $context->waitCondition(static fn (): bool => true, 'other');
            $context->waitCondition(static function () use (&$evaluations): bool {
                ++$evaluations;

                return true;
            }, 'k');
        };
        try {
            $this->replay($workflow, [self::openedWait(1, 'php:condition-wait:0')]);
            self::fail('Occurrences only grow, so no later call can claim the wait.');
        } catch (NonDeterministicWorkflow $mismatch) {
            self::assertSame('condition_wait_occurrence_mismatch', $mismatch->reason);
        }
        self::assertSame(0, $evaluations);
    }

    public function testCancellationReachesTheOpenWaitAfterOneThatHeld(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $held = $context->waitCondition(static fn (): bool => true);
            try {
                $context->waitCondition(static fn (): bool => false);
            } catch (WorkflowCancelled $cancelled) {
                return [$held, $cancelled->requestId];
            }

            return [$held, null];
        };
        $result = $this->replay($workflow, [self::openedWait(1, 'php:condition-wait:1', key: null), ...self::cancellation('condition', 1)]);

        self::assertSame([true, 'request-1'], (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    public function testAGroupThatRecordsNothingKeepsTheReplayClock(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $context->sleep(5);
            $before = $context->replayNow()->format(DATE_ATOM);
            $context->waitCondition(static fn (): bool => true);
            $afterWait = $context->replayNow()->format(DATE_ATOM);
            $context->all([$context->deferCondition(static fn (): bool => true), $context->deferCondition(static fn (): bool => true)]);

            return [$before, $afterWait, $context->replayNow()->format(DATE_ATOM)];
        };
        $timer = ['sequence' => 1, 'timer_id' => 't', 'delay_seconds' => 5];
        $result = $this->replay($workflow, [
            ['event_type' => 'TimerScheduled', 'recorded_at' => '2026-12-22T00:00:00Z', 'payload' => $timer],
            ['event_type' => 'TimerFired', 'recorded_at' => '2026-12-22T00:00:05Z', 'payload' => $timer],
        ]);

        self::assertSame(array_fill(0, 3, '2026-12-22T00:00:05+00:00'),
            (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    /** @return iterable<string, array{int}> */
    public static function cancelledGroups(): iterable
    {
        yield 'recorded without the held member' => [1];
        yield 'delivered before the complete group opened' => [2];
    }

    #[DataProvider('cancelledGroups')]
    public function testCancellationReachesAGroupWithAMemberThatHeld(int $size): void
    {
        $workflow = static function (WorkflowContext $context): mixed {
            try {
                return $context->all([
                    $context->deferCondition(static fn (): bool => true),
                    $context->deferCondition(static fn (): bool => false),
                ]);
            } catch (WorkflowCancelled $cancelled) {
                return $cancelled->requestId;
            }
        };
        $history = self::cancellation('parallel', $size);
        if ($size === 1) {
            $entry = ['parallel_group_id' => 'parallel-calls:1:1', 'parallel_group_kind' => 'condition',
                'parallel_group_base_sequence' => 1, 'parallel_group_size' => 1, 'parallel_group_index' => 0];
            array_unshift($history, self::openedWait(1, 'php:condition-wait:1', [...$entry, 'parallel_group_path' => [$entry]], null));
        }
        $result = $this->replay($workflow, $history);

        self::assertSame('request-1', (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(Closure $workflow, array $history, string $type = 'held', string $runId = 'run-1'): ReplayResult
    {
        $replayer = new Replayer(new AvroPayloadCodec());
        $replayer->useParallelGroupPolicies(['settle']);

        return $replayer->replay($workflow, $history, [], 'waits', [
            'workflow_id' => $type, 'workflow_type' => $type, 'run_id' => $runId,
            'condition_wait_resolution_clock_authoring' => true, 'condition_wait_occurrence_deadline' => true,
        ]);
    }

    /** @param array<string, mixed> $extra
     *  @return array<string, mixed>
     */
    private static function openedWait(int $sequence, string $occurrence, array $extra = [], ?string $key = 'k'): array
    {
        return ['event_type' => 'ConditionWaitOpened', 'payload' => [
            'sequence' => $sequence, 'condition_wait_id' => 'wait-'.$sequence, 'condition_key' => $key,
            'condition_wait_occurrence_id' => $occurrence, ...$extra,
        ]];
    }

    /** @return list<array<string, mixed>> */
    private static function cancellation(string $kind, int $span): array
    {
        return [
            ['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => '2026-10-01T00:00:00Z', 'payload' => [
                'workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1', 'cleanup_deadline_at' => '2026-10-01T00:01:00Z',
            ]],
            ['event_type' => 'CooperativeCancellationDelivered', 'payload' => [
                'workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1', 'sequence' => 1, 'call_kind' => $kind, 'sequence_span' => $span,
            ]],
        ];
    }
}
