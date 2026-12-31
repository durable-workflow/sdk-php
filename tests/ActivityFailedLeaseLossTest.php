<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\ActivityFailed;
use PHPUnit\Framework\TestCase;

final class ActivityFailedLeaseLossTest extends TestCase
{
    public function testAWorkerReleasedClaimIsWorkerLost(): void
    {
        $released = new ActivityFailed('released', 'echo', 'worker_lost', false,
            ['exception_type' => 'worker_lost', 'exception_class' => ActivityFailed::WORKER_LOST_CLASS], 'ActivityFailed');
        self::assertSame('worker_lost', $released->leaseLossReason());
        // Another SDK's class name with the same reason code.
        $python = new ActivityFailed('released', 'echo', null, false,
            ['exception_type' => 'worker_lost', 'exception_class' => 'ActivityWorkerLost'], 'ActivityFailed');
        self::assertSame('worker_lost', $python->leaseLossReason());
        // The class alone is not the reason code.
        self::assertNull((new ActivityFailed('x', 'echo', null, false,
            ['exception_class' => ActivityFailed::WORKER_LOST_CLASS]))->leaseLossReason());
    }

    public function testOtherFailuresHaveNoLeaseLossReason(): void
    {
        self::assertNull((new ActivityFailed('boom', 'echo', 'RuntimeException', false, ['exception_type' => 'RuntimeException']))->leaseLossReason());
        self::assertNull((new ActivityFailed('timed out', 'echo', null, false, ['timeout_kind' => 'start_to_close'], 'ActivityTimedOut'))->leaseLossReason());
    }

    public function testTheServersReasonIsEnough(): void
    {
        foreach (['lease_expired', 'worker_deregistered'] as $reason) {
            $failure = new ActivityFailed('lost', 'echo', 'activity_lease_expired', false,
                ['exception_type' => 'activity_lease_expired', 'failure_reason' => $reason], 'ActivityFailed');
            self::assertSame($reason, $failure->leaseLossReason());
        }
    }

    public function testNothingThatAProgramReportsLooksLikeALostWorker(): void
    {
        $class = 'Workflow\\V2\\Exceptions\\ActivityLeaseExpiredException';
        foreach ([
            ['exception_type' => 'activity_lease_expired'],
            ['exception_type' => $class],
            ['exception' => ['failure_reason' => 'lease_expired', 'class' => $class, 'type' => $class]],
            ['exception_class' => $class, 'failure_reason' => 'something_else'],
        ] as $payload) {
            $failure = new ActivityFailed('boom', 'echo', $payload['exception_type'] ?? $class, false, $payload, 'ActivityFailed');
            self::assertNull($failure->leaseLossReason());
        }
        self::assertNull((new ActivityFailed('late', 'echo', null, false, ['failure_reason' => 'lease_expired'], 'ActivityTimedOut'))->leaseLossReason());
    }

    public function testAFailureWithoutTypeAndClassHasNone(): void
    {
        $failure = new ActivityFailed('boom', 'echo', null, false, ['message' => 'boom'], 'ActivityFailed');
        self::assertNull($failure->failureType);
        self::assertNull($failure->leaseLossReason());
    }
}
