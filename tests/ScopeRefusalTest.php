<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\RequestBudget;
use DurableWorkflow\Worker\ScopeRefusal;
use PHPUnit\Framework\TestCase;

/** What the log says when a scope couldn't be settled in time (sdk-php#821). */
final class ScopeRefusalTest extends TestCase
{
    private const CONTINUES = "Refused. The Server didn't answer in time, or it wasn't available. The next attempt of this task continues.";

    public function testAnExpiredBudgetSaysThatTheNextAttemptContinues(): void
    {
        self::assertSame(self::CONTINUES, $this->messageAfter(null));
    }

    public function testItSaysTheSameWhenTheCleanupDeadlineIsKnownAndStillAhead(): void
    {
        self::assertSame(self::CONTINUES, $this->messageAfter(20.0));
    }

    public function testItPromisesNothingWhenTheCleanupTimeIsOver(): void
    {
        self::assertSame('Refused.', $this->messageAfter(0.5));
    }

    /** The message after a one-second budget ended, with the cleanup deadline this many seconds after its start. */
    private function messageAfter(?float $authority): string
    {
        $budget = new RequestBudget(1);
        if ($authority !== null) {
            $budget->restrictAuthorityDeadline(hrtime(true) / 1e9 + $authority);
        }
        usleep(1_050_000);
        try {
            $budget->remainingSeconds();
        } catch (TransportException $error) {
            return ScopeRefusal::message('Refused.', $error, $budget);
        }
        self::fail('The budget has not ended.');
    }
}
