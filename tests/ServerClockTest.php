<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker\ServerClock;
use PHPUnit\Framework\TestCase;

final class ServerClockTest extends TestCase
{
    public function testItCountsFromTheServersTimeAndNotFromThisMachinesDate(): void
    {
        $clock = new ServerClock();
        $clock->observe(['poll_status' => 'empty']);
        self::assertNull($clock->now());
        self::assertNull($clock->secondsUntil('2001-02-03T04:05:36.500000Z'));

        $clock->observe(['server_time' => '2001-02-03T04:05:06.500000Z']);
        self::assertEqualsWithDelta(30, $clock->secondsUntil('2001-02-03T04:05:36.500000Z'), 0.05);
        self::assertEqualsWithDelta(-5, $clock->secondsUntil('2001-02-03T05:05:01.500000+01:00'), 0.05);
        usleep(200_000);
        self::assertEqualsWithDelta(29.8, $clock->secondsUntil('2001-02-03T04:05:36.500000Z'), 0.05);
        self::assertEqualsWithDelta(981173106.7, (float) $clock->now()?->format('U.u'), 0.05);

        $clock->observe(['renewed' => true]); // An answer without a time changes nothing.
        $clock->observe(['server_time' => 'not-a-time']);
        self::assertEqualsWithDelta(29.8, $clock->secondsUntil('2001-02-03T04:05:36.500000Z'), 0.05);
        $clock->observe(['task' => ['server_time' => '2001-02-03T04:05:30.500000Z']]); // A query has it in its task.
        self::assertEqualsWithDelta(6, $clock->secondsUntil('2001-02-03T04:05:36.500000Z'), 0.05);
    }

    public function testALaterAnswerOfAnotherServerMovesNoEndThatWasNamedBefore(): void
    {
        $clock = new ServerClock();
        $clock->observe(['server_time' => '2001-02-03T04:05:00.000000Z', 'task' => ['lease_expires_at' => '2001-02-03T04:05:10.000000Z',
            'cancellation_request' => ['cleanup_deadline_at' => '2001-02-03T04:05:03.000000Z']]]);
        $clock->observe(['server_time' => '2001-02-03T04:05:04.000000Z', 'cancellation_request' => ['cleanup_deadline_at' => '2001-02-03T04:05:03.000000Z']]);

        self::assertEqualsWithDelta(3, $clock->secondsUntil('2001-02-03T04:05:03.000000Z'), 0.05);
        self::assertEqualsWithDelta(10, $clock->secondsUntil('2001-02-03T04:05:10.000000Z'), 0.05);
        self::assertEqualsWithDelta(16, $clock->secondsUntil('2001-02-03T04:05:20.000000Z'), 0.05);
    }
}
