<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal Core refuses a retained-claim checkpoint or local preparation
 * while a signal task has an open marked condition wait
 * (condition_wait_resolution_clock_requires_completion). The worker then
 * completes the task with the commands it has and the confirmation instead.
 */
final class ConditionClockCompletionRequired extends WorkflowClaimAborted
{
    public const REASON = 'condition_wait_resolution_clock_requires_completion';
}
