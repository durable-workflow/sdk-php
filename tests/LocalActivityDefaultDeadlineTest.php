<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker\WorkflowCommand;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A local activity without timeouts gets a finite default start-to-close (durable-workflow/.github#528). */
final class LocalActivityDefaultDeadlineTest extends TestCase
{
    public function testALocalActivityWithoutTimeoutsGetsTheDefaultStartToClose(): void
    {
        $options = WorkflowCommand::canonicalLocalActivityOptions([]);

        self::assertSame(3600, WorkflowCommand::DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT);
        self::assertSame(['start_to_close_timeout' => 3600], $options);
    }

    /** @param array<string, int> $options @param array<string, int> $expected */
    #[DataProvider('explicitTimeouts')]
    public function testAnyExplicitLocalTimeoutReplacesTheDefault(array $options, array $expected): void
    {
        self::assertSame($expected, WorkflowCommand::canonicalLocalActivityOptions($options));
    }

    /** @return iterable<string, array{array<string, int>, array<string, int>}> */
    public static function explicitTimeouts(): iterable
    {
        yield 'start to close' => [['start_to_close_timeout' => 5], ['start_to_close_timeout' => 5]];
        yield 'schedule to close' => [['schedule_to_close_timeout' => 7], ['schedule_to_close_timeout' => 7]];
        yield 'heartbeat' => [['heartbeat_timeout' => 2], ['heartbeat_timeout' => 2]];
    }
}
