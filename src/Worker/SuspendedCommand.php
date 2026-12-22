<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * Carries a command out of a workflow Fiber and is empty afterwards.
 *
 * A suspended Fiber keeps the argument of Fiber::suspend(), and PHP's garbage
 * collector doesn't look there (https://github.com/php/php-src/issues/26320). A command that leads back to its own Fiber, such
 * as a condition that uses the workflow context, would keep the Fiber and the
 * run's whole history in memory for good.
 *
 * @internal
 */
final class SuspendedCommand
{
    public function __construct(private mixed $command)
    {
    }

    public function take(): mixed
    {
        $command = $this->command;
        $this->command = null;

        return $command;
    }
}
