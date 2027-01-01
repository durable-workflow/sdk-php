<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker\ActivityLeaseAuthority;
use DurableWorkflow\Worker\WorkflowClaimRevoked;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class ActivityLeaseAuthorityTest extends TestCase
{
    private float $now = 100;

    private function authority(array $changes = []): ActivityLeaseAuthority
    {
        return new ActivityLeaseAuthority(array_replace(self::task(), $changes), 'tenant', 'owner', 'queue',
            self::stamp(0), 100, fn (): float => $this->now);
    }

    public function testRenewalChargesNetworkTimeWithoutChangingOriginalIdentity(): void
    {
        $authority = $this->authority();
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 12), 101);
        self::assertSame(9.0, $authority->remaining());
        self::assertSame('0', $authority->identity()['workflow_instance_id']);
        self::assertSame('017', $authority->identity()['workflow_run_id']);
        $this->now = 109;
        self::assertSame(2.0, $authority->remaining());
        $this->now = 111;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->remaining();
    }

    /** The Server starts the timeouts when it hands out the activity, so a poll's wait isn't part of them (sdk-php#798). */
    #[DataProvider('waitedPolls')]
    public function testTheTimeAPollWaitedIsNotTakenOffTheActivitysOwnTimeouts(array $deadlines, ?int $heartbeat, float $waited, float $expected): void
    {
        $received = hrtime(true) / 1e9;
        $task = array_replace(self::task(), ['lease_expires_at' => self::stamp(300), 'deadlines' => $deadlines,
            'retry_policy' => $heartbeat === null ? [] : ['heartbeat_timeout' => $heartbeat]]);
        [$authority, $captured, , $conservative] = ActivityLeaseAuthority::capturePollGrant(
            $task, 'tenant', 'owner', 'queue', self::stamp(0), $received, $received - $waited);

        self::assertEqualsWithDelta($expected, $authority->remaining(), 0.5);
        self::assertTrue($conservative);
        self::assertSame($received - $waited, $captured, 'The lease still counts from the start of the poll.');
    }

    /** @return iterable<string, array{array<string, string>, ?int, float, float}> */
    public static function waitedPolls(): iterable
    {
        foreach ([4.2, 15.0, 29.0] as $waited) {
            yield "start-to-close after {$waited} s" => [['start_to_close' => self::stamp(20)], null, $waited, 20];
            yield "short start-to-close after {$waited} s" => [['start_to_close' => self::stamp(8)], null, $waited, 8];
            yield "heartbeat after {$waited} s" => [['start_to_close' => self::stamp(60), 'heartbeat' => self::stamp(8)], 8, $waited, 8];
            yield "schedule-to-close after {$waited} s" => [['schedule_to_close' => self::stamp(20)], null, $waited, 20];
            yield "only the lease after {$waited} s" => [[], null, $waited, 300 - $waited];
        }
    }

    #[DataProvider('identityCorruption')]
    public function testRenewalRefusesEveryChangedOriginalIdentity(string $key, mixed $value): void
    {
        $authority = $this->authority();
        $reply = self::renewal(1, 20);
        $reply[$key] = $value;
        try {
            $authority->acknowledge($reply, 100);
            self::fail('A different activity identity acquired authority.');
        } catch (WorkflowClaimRevoked $error) {
            self::assertSame('invalid_activity_renewal', $error->reason);
        }
        // A subsequent valid response must not restore a refused claim.
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledge(self::renewal(2, 21), 100);
    }

    public static function identityCorruption(): iterable
    {
        foreach (['task_id', 'workflow_task_id', 'workflow_instance_id', 'workflow_run_id',
            'activity_execution_id', 'activity_attempt_id', 'lease_owner'] as $key) {
            yield $key => [$key, 'foreign'];
        }
        yield 'attempt generation' => ['attempt_number', 2];
        yield 'string generation' => ['attempt_number', '1'];
        yield 'refused' => ['can_continue', false];
        yield 'truthy' => ['lease_renewed', 1];
        yield 'cancelled' => ['cancel_requested', true];
        yield 'user progress' => ['heartbeat_recorded', true];
        yield 'reason' => ['reason', 'attempt_closed'];
        yield 'missing lease' => ['lease_expires_at', null];
        yield 'bad date' => ['server_time', '2026-02-30T00:00:00.000000Z'];
        yield 'offset' => ['server_time', '2026-01-01T00:00:00.000000+00:00'];
    }

    #[DataProvider('businessDeadlines')]
    public function testRenewalCannotExtendAnyOriginalBusinessDeadline(string $name): void
    {
        $authority = $this->authority(['deadlines' => [$name => self::stamp(3)]]);
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 100), 101);
        self::assertSame(1.0, $authority->remaining());
        $this->now = 103;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->remaining();
    }

    public static function businessDeadlines(): iterable
    {
        foreach (['start_to_close', 'schedule_to_close', 'run', 'execution'] as $name) {
            yield $name => [$name];
        }
    }

    public function testSuccessAfterPriorLeaseExpiredCannotReviveAuthority(): void
    {
        $authority = $this->authority();
        $this->now = 110;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledge(self::renewal(10, 100), 109);
    }

    public function testReplayOfSuccessfulRenewalDoesNotResetItsClock(): void
    {
        $authority = $this->authority();
        $this->now = 101;
        $reply = self::renewal(1, 20);
        $authority->acknowledge($reply, 100);
        $this->now = 102;
        $authority->acknowledge($reply, 100);
        self::assertSame(17.0, $authority->remaining());
    }

    /** One Server hands out the activity, and another one, whose clock is 2 seconds behind, answers from then on. */
    public function testAnAnswerCountsOnlyFromItsOwnServersClock(): void
    {
        $authority = $this->authority(['worker_session' => self::session(), 'deadlines' => ['heartbeat' => self::stamp(4)],
            'retry_policy' => ['heartbeat_timeout' => 4]]);
        $this->now = 101;
        $authority->acknowledge(self::renewal(-1, 9) + ['last_heartbeat_at' => null,
            'worker_session' => ['lease_expires_at' => self::stamp(3)] + self::session()], 101);
        self::assertSame(3.0, $authority->remaining(), 'Until the first heartbeat is due.');
        $this->now = 102;
        $authority->acknowledgeProgress(self::progress(0, 4, 10), 102);
        $this->now = 103;
        $authority->acknowledge(self::renewal(1, 11) + ['last_heartbeat_at' => self::stamp(0), 'heartbeat_deadline_at' => self::stamp(4),
            'worker_session' => ['lease_expires_at' => self::stamp(5)] + self::session()], 103);
        self::assertSame(3.0, $authority->remaining());
    }

    /** The Server that answers next is 2 seconds behind the one that recorded the last heartbeat. */
    public function testAHeartbeatCanBeRecordedByAServerThatIsAhead(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 101;
        $authority->acknowledgeProgress(self::progress(3, 7, 13), 101);
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 12) + ['last_heartbeat_at' => self::stamp(3), 'heartbeat_deadline_at' => self::stamp(7)], 102);
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 102);
        self::assertSame(4.0, $authority->remaining());
    }

    /**
     * The heartbeat's answer comes first, and then that of a renewal that was sent later: one that still shows the heartbeat before,
     * or one by a Server that is 2 seconds ahead of the one that recorded the heartbeat.
     */
    #[TestWith([2, 0])]
    #[TestWith([4, 2])]
    public function testARenewalTakesNoTimeFromAHeartbeat(int $server, int $shown): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102.5;
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 102);
        $authority->acknowledge(self::renewal($server, 14) + ['last_heartbeat_at' => self::stamp($shown),
            'heartbeat_deadline_at' => self::stamp($shown + 4)], 102.25);
        self::assertSame(3.5, $authority->remaining());
    }

    /** The heartbeat was recorded 2 seconds ahead, and its answer was lost. It counts for one interval at most. */
    public function testARenewalShowsAHeartbeatWhoseAnswerWasLost(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 14) + ['last_heartbeat_at' => self::stamp(3), 'heartbeat_deadline_at' => self::stamp(7)], 102);
        self::assertSame(4.0, $authority->remaining());
    }

    /** As at the cancellation of its run, which sets the end of the cleanup. */
    public function testALeaseThatTheServerShortensEndsEarlier(): void
    {
        $authority = $this->authority();
        $this->now = 101;
        $authority->acknowledge(self::renewal(1, 11), 101);
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 5), 102);
        self::assertSame(3.0, $authority->remaining());

        $authority = $this->authority(['worker_session' => self::session()]);
        $authority->acknowledgeSession(['lease_expires_at' => self::stamp(3), 'server_time' => self::stamp(2)] + self::session(), 102);
        self::assertSame(1.0, $authority->remaining());
    }

    /** @param list<string> $order */
    #[TestWith([['new', 'old']])]
    #[TestWith([['new', 'old', 'new', 'old', 'heartbeat', 'heartbeat']])]
    public function testAnOlderOrRepeatedAnswerChangesNothing(array $order): void
    {
        $session = static fn (int $expiry): array => ['worker_session' => ['lease_expires_at' => self::stamp($expiry), 'ttl_expires_at' => self::stamp(50)] + self::session()];
        $authority = $this->authority($session(20) + ['deadlines' => ['heartbeat' => self::stamp(4)], 'retry_policy' => ['heartbeat_timeout' => 4]]);
        $this->now = 102;
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 101.5);
        $heartbeat = ['last_heartbeat_at' => self::stamp(2), 'heartbeat_deadline_at' => self::stamp(6)];
        $this->now = 105;
        foreach ($order as $answer) {
            match ($answer) {
                'new' => $authority->acknowledge(self::renewal(3, 13) + $heartbeat + $session(20), 102.5),
                // Its lease of 3 seconds would be over by now.
                'old' => $authority->acknowledge(self::renewal(1, 4) + ['last_heartbeat_at' => self::stamp(0), 'heartbeat_deadline_at' => self::stamp(4)] + $session(4), 101),
                'heartbeat' => $authority->acknowledgeProgress(self::progress(2, 6, 12), 101.5),
            };
            self::assertSame(0.5, $authority->remaining());
        }
    }

    /** The Server that refuses can be the one that is behind. */
    public function testARefusalByAnotherServerStaysFinal(): void
    {
        $authority = $this->authority();
        $this->now = 102;
        $authority->acknowledge(self::renewal(4, 14), 102);
        foreach ([['can_continue' => false] + self::renewal(1, 11), self::renewal(5, 15)] as $i => $answer) {
            try {
                $authority->acknowledge($answer, 102 + $i);
                self::fail('The activity went on after a refusal.');
            } catch (WorkflowClaimRevoked $error) {
                self::assertSame('invalid_activity_renewal', $error->reason);
            }
            $this->now = 103;
        }
    }

    public function testRuntimeRenewalDoesNotPretendToBeApplicationProgress(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 20) + ['last_heartbeat_at' => self::stamp(0),
            'heartbeat_deadline_at' => self::stamp(4)], 101);
        self::assertSame(2.0, $authority->remaining());
        $this->now = 104;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->remaining();
    }

    public function testOnlyRecordedProgressWithTheOriginalIntervalExtendsHeartbeatDeadline(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 101);
        self::assertSame(3.0, $authority->remaining());
        $this->now = 104;
        $authority->acknowledge(self::renewal(4, 20) + ['last_heartbeat_at' => self::stamp(2),
            'heartbeat_deadline_at' => self::stamp(6)], 103);
        self::assertSame(1.0, $authority->remaining());
    }

    public function testBufferedHeartbeatCannotRenewAnAlreadyExpiredOriginalReceipt(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 105;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledgeProgress(self::progress(4, 8, 20), 103, 104);
    }

    public function testBufferedTimelyProgressIsChargedBeforeCurrentContinuation(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 104;
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 101, 102);
        self::assertSame(1.0, $authority->remaining());
    }

    public function testLargerHeartbeatIntervalCannotBeInventedByAReply(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledgeProgress(self::progress(2, 8, 12), 101);
    }

    /**
     * Published PHP 2.11.8 and native 3.0.x renew with last_heartbeat_at null
     * until the first application heartbeat. That grants no progress.
     */
    #[DataProvider('releasedRenewalsBeforeProgress')]
    public function testRenewalWithoutRecordedProgressKeepsTheCapturedHeartbeatBound(array $fields, float $remaining): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledge(self::renewal(2, 20) + $fields, 101);
        self::assertSame($remaining, $authority->remaining());
        $this->now = 104;
        try {
            $authority->remaining();
            self::fail('A renewal without application progress extended the heartbeat deadline.');
        } catch (WorkflowClaimRevoked $error) {
            self::assertSame('activity_execution_budget_expired', $error->reason);
        }
    }

    public static function releasedRenewalsBeforeProgress(): iterable
    {
        yield 'captured deadline' => [['last_heartbeat_at' => null, 'heartbeat_deadline_at' => self::stamp(4)], 2.0];
        yield 'by a Server that is ahead' => [['last_heartbeat_at' => null, 'heartbeat_deadline_at' => self::stamp(2)], 2.0];
        yield 'later deadline cannot extend' => [['last_heartbeat_at' => null,
            'heartbeat_deadline_at' => self::stamp(8)], 2.0];
        yield 'no deadline' => [['last_heartbeat_at' => null, 'heartbeat_deadline_at' => null], 2.0];
        yield 'absent progress fields' => [[], 2.0];
    }

    public function testRenewalWithoutProgressAfterARecordedHeartbeatDoesNotMoveProgress(): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 101);
        self::assertSame(3.0, $authority->remaining());
        $this->now = 104;
        $authority->acknowledge(self::renewal(4, 20) + ['last_heartbeat_at' => null], 103);
        self::assertSame(1.0, $authority->remaining());
        // The same answer once more gives no time.
        $authority->acknowledgeProgress(self::progress(2, 6, 12), 101);
        self::assertSame(1.0, $authority->remaining());
    }

    #[DataProvider('malformedRenewalProgress')]
    public function testMalformedRenewalProgressIsStillRefused(array $fields): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        try {
            $authority->acknowledge(self::renewal(2, 20) + $fields, 101);
            self::fail('A malformed progress observation renewed the activity.');
        } catch (WorkflowClaimRevoked $error) {
            self::assertSame('invalid_activity_renewal', $error->reason);
        }
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledge(self::renewal(2, 20) + ['last_heartbeat_at' => null], 101);
    }

    public static function malformedRenewalProgress(): iterable
    {
        $deadline = ['heartbeat_deadline_at' => self::stamp(4)];
        yield 'empty progress' => [['last_heartbeat_at' => ''] + $deadline];
        yield 'false progress' => [['last_heartbeat_at' => false] + $deadline];
        yield 'numeric progress' => [['last_heartbeat_at' => 0] + $deadline];
        yield 'second precision progress' => [['last_heartbeat_at' => '2026-01-01T00:00:00Z'] + $deadline];
        yield 'invalid calendar progress' => [['last_heartbeat_at' => '2026-02-30T00:00:00.000000Z'] + $deadline];
        yield 'invalid calendar deadline' => [['last_heartbeat_at' => null,
            'heartbeat_deadline_at' => '2026-02-30T00:00:00.000000Z']];
        yield 'offset deadline' => [['last_heartbeat_at' => null,
            'heartbeat_deadline_at' => '2026-01-01T00:00:04.000000+00:00']];
        yield 'empty deadline' => [['last_heartbeat_at' => null, 'heartbeat_deadline_at' => '']];
        yield 'numeric deadline' => [['last_heartbeat_at' => null, 'heartbeat_deadline_at' => 4]];
        yield 'progress without deadline' => [['last_heartbeat_at' => self::stamp(0)]];
        yield 'changed interval' => [['last_heartbeat_at' => self::stamp(0),
            'heartbeat_deadline_at' => self::stamp(5)]];
    }

    #[DataProvider('releasedHeartbeatDeadlines')]
    public function testHeartbeatWithoutStatedDeadlineAdvancesOnlyTheOriginalInterval(array $reply): void
    {
        $authority = $this->heartbeatAuthority();
        $this->now = 102;
        $authority->acknowledgeProgress($reply, 101);
        self::assertSame(3.0, $authority->remaining());
        // The next released renewal confirms progress + heartbeat_timeout.
        $this->now = 104;
        $authority->acknowledge(self::renewal(4, 20) + ['last_heartbeat_at' => self::stamp(2),
            'heartbeat_deadline_at' => self::stamp(6)], 103);
        self::assertSame(1.0, $authority->remaining());
        $this->now = 105;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->remaining();
    }

    public static function releasedHeartbeatDeadlines(): iterable
    {
        $reply = self::progress(2, 6, 12);
        // Published PHP 2.11.8 and native 3.0.x heartbeat replies have no deadline member.
        yield 'absent' => [array_diff_key($reply, ['heartbeat_deadline_at' => true])];
        yield 'null' => [array_replace($reply, ['heartbeat_deadline_at' => null])];
    }

    #[DataProvider('refusedHeartbeats')]
    public function testHeartbeatThatChangesItsIntervalOrAuthorityIsStillRefused(array $changes, bool $withoutDeadline): void
    {
        $authority = $this->heartbeatAuthority();
        $reply = array_replace(self::progress(2, 6, 12), $changes);
        if ($withoutDeadline) {
            unset($reply['heartbeat_deadline_at']);
        }
        $this->now = 102;
        try {
            $authority->acknowledgeProgress($reply, 101);
            self::fail('An invalid heartbeat acknowledgement advanced progress.');
        } catch (WorkflowClaimRevoked $error) {
            self::assertSame('invalid_activity_heartbeat', $error->reason);
        }
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledgeProgress(self::progress(3, 7, 12), 101);
    }

    public static function refusedHeartbeats(): iterable
    {
        yield 'shorter interval' => [['heartbeat_deadline_at' => self::stamp(5)], false];
        yield 'longer interval' => [['heartbeat_deadline_at' => self::stamp(8)], false];
        yield 'second precision deadline' => [['heartbeat_deadline_at' => '2026-01-01T00:00:06Z'], false];
        yield 'empty deadline' => [['heartbeat_deadline_at' => ''], false];
        yield 'numeric deadline' => [['heartbeat_deadline_at' => 6], false];
        yield 'not recorded' => [['heartbeat_recorded' => false], true];
        yield 'missing progress' => [['last_heartbeat_at' => null], true];
        yield 'malformed progress' => [['last_heartbeat_at' => '2026-01-01T00:00:02Z'], true];
        yield 'foreign attempt' => [['activity_attempt_id' => 'foreign'], true];
        yield 'foreign owner' => [['lease_owner' => 'foreign'], true];
        yield 'cancelled' => [['cancel_requested' => true], true];
        yield 'refused' => [['can_continue' => false], true];
        yield 'missing lease' => [['lease_expires_at' => null], true];
    }

    public function testRequiredSessionCanRenewOnlyItsLeaseAndNeverItsOriginalTtl(): void
    {
        $session = self::session();
        $authority = $this->authority(['worker_session' => $session]);
        $this->now = 102;
        $authority->acknowledgeSession(array_replace($session, ['lease_expires_at' => self::stamp(9),
            'server_time' => self::stamp(2)]), 101);
        self::assertSame(4.0, $authority->remaining());
        $this->now = 106;
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->remaining();
    }

    #[DataProvider('sessionChanges')]
    public function testSessionChangeCannotAcquireOrExtendAnotherGrant(string $key, mixed $value): void
    {
        $authority = $this->authority(['worker_session' => self::session()]);
        $this->now = 101;
        $reply = array_replace(self::session(), ['server_time' => self::stamp(1),
            'lease_expires_at' => self::stamp(9), $key => $value]);
        $this->expectException(WorkflowClaimRevoked::class);
        $authority->acknowledgeSession($reply, 100);
    }

    public static function sessionChanges(): iterable
    {
        yield 'TTL' => ['ttl_expires_at', self::stamp(100)];
        yield 'owner' => ['lease_owner', 'another-owner'];
        yield 'namespace' => ['namespace', 'another-tenant'];
        yield 'id' => ['session_id', 'another-session'];
        yield 'queue' => ['queue', 'another-queue'];
        yield 'requirements' => ['requirements', ['gpu']];
        yield 'policy' => ['lease_seconds', 100];
        yield 'status' => ['status', 'closed'];
    }

    public function testJsonObjectMemberOrderDoesNotChangeSessionIdentity(): void
    {
        $authority = $this->authority(['worker_session' => self::session()]);
        $this->now = 101;
        $reply = array_replace(array_reverse(self::session(), true), ['server_time' => self::stamp(1)]);
        $authority->acknowledgeSession($reply, 100.5);
        self::assertSame(2.5, $authority->remaining());
    }

    private function heartbeatAuthority(): ActivityLeaseAuthority
    {
        return $this->authority(['deadlines' => ['heartbeat' => self::stamp(4)],
            'retry_policy' => ['heartbeat_timeout' => 4]]);
    }

    private static function task(): array
    {
        return ['task_id' => 'task', 'workflow_id' => '0', 'run_id' => '017',
            'activity_execution_id' => 'execution', 'activity_attempt_id' => 'attempt', 'attempt_number' => 1,
            'lease_owner' => 'owner', 'task_queue' => 'queue', 'namespace' => 'tenant',
            'lease_expires_at' => self::stamp(10)];
    }

    private static function renewal(int $server, int $expiry): array
    {
        return ['task_id' => 'task', 'workflow_task_id' => 'task', 'workflow_instance_id' => '0',
            'workflow_run_id' => '017', 'activity_execution_id' => 'execution', 'activity_attempt_id' => 'attempt',
            'attempt_number' => 1, 'lease_owner' => 'owner', 'lease_renewed' => true, 'can_continue' => true,
            'cancel_requested' => false, 'heartbeat_recorded' => false, 'reason' => null,
            'server_time' => self::stamp($server), 'lease_expires_at' => self::stamp($expiry)];
    }

    private static function progress(int $progress, int $deadline, int $expiry): array
    {
        return array_replace(self::renewal($progress, $expiry), ['heartbeat_recorded' => true,
            'last_heartbeat_at' => self::stamp($progress), 'heartbeat_deadline_at' => self::stamp($deadline)]);
    }

    private static function session(): array
    {
        return ['session_id' => 'session', 'status' => 'active', 'namespace' => 'tenant', 'lease_owner' => 'owner',
            'queue' => 'queue', 'requirements' => [], 'lease_seconds' => 4, 'ttl_seconds' => 7,
            'max_concurrent_activities' => 1, 'create_if_missing' => true, 'allow_reacquire_after_failure' => true,
            'lease_expires_at' => self::stamp(4), 'ttl_expires_at' => self::stamp(7)];
    }

    private static function stamp(int $seconds): string
    {
        return gmdate('Y-m-d\TH:i:s', 1767225600 + $seconds).'.000000Z';
    }
}
