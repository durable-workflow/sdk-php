<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** tests/random-programs/check.php explains a refusal only if the record shows its reason. */
final class RandomProgramsCheckTest extends TestCase
{
    private const AT = 1798777877.5;

    /** @param list<array<string, mixed>> $driver */
    #[DataProvider('starts')]
    public function testALocalActivityMayNotStartOnlyInAWorkerThatWasToldToStop(array $driver, int $faults): void
    {
        $line = ['ev' => 'log', 'event' => 'worker.handler_failed', 'run' => 'r', 'current' => 'w', 'why' => '  DurableWorkflow\Worker\WorkflowClaimAborted: '
            .'The local activity was not started, because the PHP process that keeps its workflow task could not start. The Server gives the task out again.'];

        self::assertStringContainsString("FAULTS {$faults}\n", self::check($driver, $line, []));
    }

    /** @return iterable<string, array{list<array<string, mixed>>, int}> */
    public static function starts(): iterable
    {
        yield 'told before' => [[['at' => self::AT - 0.002, 'ev' => 'term', 'who' => 'a']], 0];
        yield 'told later' => [[['at' => self::AT + 1, 'ev' => 'term', 'who' => 'a']], 1];
        yield 'another worker told' => [[['at' => self::AT - 0.002, 'ev' => 'term', 'who' => 'b']], 1];
        yield 'never told' => [[], 1];
    }

    #[DataProvider('heartbeats')]
    public function testAHeartbeatMayFindAClosedRunOnlyIfItsParentHadItTerminated(string $child, string $policy, string $at, string $status, int $faults): void
    {
        $line = ['ev' => '409', 'path' => '/api/worker/workflow-tasks/t1/heartbeat', 'current' => 'w', 'run' => 'child-1', 'reason' => 'run_closed',
            'answer' => ['reason' => 'run_closed', 'run_status' => $status]];
        $end = ['type' => 'ParentClosePolicyApplied', 'recorded_at' => $at, 'payload' => ['child_run_id' => $child, 'policy' => $policy]];

        self::assertStringContainsString("FAULTS {$faults}\n", self::check([], $line, [$end]));
    }

    /** @return iterable<string, array{string, string, string, string, int}> */
    public static function heartbeats(): iterable
    {
        $now = '2027-01-01T04:31:17.493000Z';
        yield 'terminated with its parent' => ['child-1', 'terminate', $now, 'terminated', 0];
        yield 'another run was terminated' => ['child-2', 'terminate', $now, 'terminated', 1];
        yield 'only asked to cancel' => ['child-1', 'request_cancel', $now, 'terminated', 1];
        yield 'terminated long before' => ['child-1', 'terminate', '2027-01-01T04:31:02.000000Z', 'terminated', 1];
        yield 'completed by itself' => ['child-1', 'terminate', $now, 'completed', 1];
    }

    #[DataProvider('heartbeats')]
    public function testATaskOfAnUnknownRunCountsOnlyIfTheAnswerNamesARunThatEndedWithItsParent(string $child, string $policy, string $at, string $status, int $faults): void
    {
        $line = ['ev' => '409', 'path' => '/api/worker/workflow-tasks/t1/complete', 'current' => 'w', 'run' => null, 'reason' => 'run_closed',
            'answer' => ['reason' => 'run_closed', 'run_status' => $status, 'run_id' => 'child-1']];
        $end = ['type' => 'ParentClosePolicyApplied', 'recorded_at' => $at, 'payload' => ['child_run_id' => $child, 'policy' => $policy]];

        self::assertStringContainsString("FAULTS {$faults}\n", self::check([], $line, [$end]));
    }

    #[DataProvider('admissions')]
    public function testAWorkerMayNotBeginAnActivityOnlyIfItWasJustCancelled(string $request, string $task, string $type, string $at, int $faults): void
    {
        $line = ['ev' => '409', 'path' => "/api/worker/activity-tasks/task-2/{$request}", 'current' => null, 'run' => null, 'reason' => 'task_not_leased',
            'answer' => ['reason' => 'task_not_leased']];
        $events = [
            ['type' => 'ActivityRetryScheduled', 'recorded_at' => '2027-01-01T04:31:16.000000Z', 'payload' => ['activity_execution_id' => 'act', 'retry_task_id' => $task]],
            ['type' => $type, 'recorded_at' => $at, 'payload' => ['activity_execution_id' => 'act']],
        ];

        self::assertStringContainsString("FAULTS {$faults}\n", self::check([], $line, $events));
    }

    /** @return iterable<string, array{string, string, string, string, int}> */
    public static function admissions(): iterable
    {
        $now = '2027-01-01T04:31:17.487000Z';
        yield 'cancelled just before' => ['admit', 'task-2', 'ActivityCancelled', $now, 0];
        yield 'another activity was cancelled' => ['admit', 'task-3', 'ActivityCancelled', $now, 1];
        yield 'not cancelled' => ['admit', 'task-2', 'ActivityTimedOut', $now, 1];
        yield 'cancelled long before' => ['admit', 'task-2', 'ActivityCancelled', '2027-01-01T04:31:16.100000Z', 1];
        yield 'cancelled after the answer' => ['admit', 'task-2', 'ActivityCancelled', '2027-01-01T04:31:17.900000Z', 1];
        yield 'another request' => ['complete', 'task-2', 'ActivityCancelled', $now, 1];
    }

    /** @param list<array{string, string, string}> $events type, time and the activity's task */
    #[DataProvider('keptBack')]
    public function testTheServerMayKeepAnActivityBackOnlyWhileACancellationIsOnItsWay(array $events, bool $explained): void
    {
        $line = ['ev' => '409', 'path' => '/api/worker/activity-tasks/task-2/admit', 'current' => null, 'run' => null, 'reason' => 'activity_delivery_cancelled',
            'answer' => ['reason' => 'activity_delivery_cancelled']];
        $events = array_map(static fn (array $event): array => ['type' => $event[0], 'recorded_at' => "2027-01-01T04:31:{$event[1]}Z", 'payload' => ['task' => ['id' => $event[2]]]], $events);

        // These events are too short for a replay, so only the refusal counts here.
        self::assertSame($explained, !str_contains(self::check([], $line, $events), 'FAULT refusal'));
    }

    /** @return iterable<string, array{list<array{string, string, string}>, bool}> */
    public static function keptBack(): iterable
    {
        $asked = ['CooperativeCancellationRequested', '17.100000', ''];
        $began = ['ActivityStarted', '18.000000', 'task-2'];
        yield 'on its way' => [[$asked, $began], true];
        yield 'never asked' => [[$began], false];
        yield 'asked later' => [[['CooperativeCancellationRequested', '17.900000', ''], $began], false];
        yield 'delivered before' => [[$asked, ['CooperativeCancellationDelivered', '17.200000', ''], $began], false];
        yield 'the activity had begun' => [[$asked, ['ActivityStarted', '17.200000', 'task-2']], false];
        yield 'an activity of another run' => [[$asked, ['ActivityStarted', '18.000000', 'task-3']], false];
    }

    #[DataProvider('decidedRaces')]
    public function testACheckpointMayNameAnEndedConditionOnlyIfItsRaceWasJustDecided(string $request, string $type, string $race, string $at, int $faults): void
    {
        $line = ['ev' => '409', 'path' => "/api/worker/workflow-tasks/t1/{$request}", 'current' => 'parent', 'run' => 'parent', 'reason' => 'condition_wait_not_open',
            'answer' => ['reason' => 'condition_wait_not_open']];
        $said = ['ev' => 'log', 'event' => 'worker.handler_failed', 'current' => 'parent', 'run' => 'parent',
            'why' => '  DurableWorkflow\\Worker\\WorkflowClaimAborted: Not proved. The Server answered condition_wait_not_open.'];
        $events = [
            ['type' => 'ConditionWaitOpened', 'recorded_at' => '2027-01-01T04:31:10.000000Z', 'payload' => ['parallel_group_id' => 'race-1']],
            ['type' => $type, 'recorded_at' => "2027-01-01T04:31:{$at}Z", 'payload' => ['selection_group_id' => $race]],
        ];

        self::assertStringContainsString("FAULTS {$faults}\n", self::check([], $line, $events, $said));
    }

    /** @return iterable<string, array{string, string, string, string, int}> */
    public static function decidedRaces(): iterable
    {
        $checkpoint = 'cancellation-scopes/checkpoint';
        yield 'just decided' => [$checkpoint, 'SelectionResolved', 'race-1', '17.450000', 0];
        yield 'another race' => [$checkpoint, 'SelectionResolved', 'race-2', '17.450000', 1];
        yield 'not decided' => [$checkpoint, 'ChildRunCompleted', 'race-1', '17.450000', 1];
        yield 'decided long before' => [$checkpoint, 'SelectionResolved', 'race-1', '12.000000', 1];
        yield 'decided later' => [$checkpoint, 'SelectionResolved', 'race-1', '17.900000', 1];
        yield 'at a completion' => ['complete', 'SelectionResolved', 'race-1', '17.450000', 1];
    }

    /**
     * @param list<array<string, mixed>> $driver
     * @param array<string, mixed> $line what the worker `a` logged
     * @param list<array<string, mixed>> $events more events of the only run
     * @param array<string, mixed>|null $next what it logged right after that
     */
    private static function check(array $driver, array $line, array $events, ?array $next = null): string
    {
        $dir = sys_get_temp_dir().'/random-programs-'.bin2hex(random_bytes(6));
        mkdir($dir);
        $lines = static fn (array $rows): string => implode('', array_map(static fn (array $row): string => json_encode($row, JSON_THROW_ON_ERROR)."\n", $rows));
        $time = '2027-01-01T04:31:17.000000Z';
        $history = [['type' => 'WorkflowStarted', 'recorded_at' => $time, 'payload' => ['workflow_run_id' => 'parent']], ...$events,
            ['type' => 'WorkflowTerminated', 'recorded_at' => $time, 'payload' => []]];
        file_put_contents("{$dir}/driver.jsonl", $lines($driver));
        file_put_contents("{$dir}/worker-a.jsonl", $lines(array_map(static fn (array $line): array => ['at' => self::AT, 'who' => 'a'] + $line, array_values(array_filter([$line, $next])))));
        file_put_contents("{$dir}/runs.json", json_encode([['id' => 'parent', 'stuck' => false, 'history' => $history, 'program' => []]], JSON_THROW_ON_ERROR));
        try {
            exec(escapeshellarg(PHP_BINARY).' '.escapeshellarg(__DIR__.'/random-programs/check.php').' '.escapeshellarg($dir).' 2>&1', $output);
        } finally {
            array_map(unlink(...), glob("{$dir}/*") ?: []);
            rmdir($dir);
        }

        return implode("\n", $output)."\n";
    }
}
