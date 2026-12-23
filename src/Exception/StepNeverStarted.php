<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use Throwable;

/**
 * The workflow ended, but a step that it had prepared with a `defer…()` method was never started.
 *
 * The workflow task fails, and the run stays open. It goes on when a worker with corrected code gets the task.
 * If the workflow threw an exception, that is the previous exception. It is often a consequence of the missing step.
 */
final class StepNeverStarted extends DurableWorkflowException
{
    public readonly string $reason;

    /** @param list<string> $steps each step's method, name, file and line */
    public function __construct(public readonly array $steps, ?Throwable $thrown = null)
    {
        $this->reason = 'step_never_started';
        parent::__construct('The workflow ended without starting '.(count($steps) === 1 ? 'a step' : count($steps).' steps')
            .' that it had prepared: '.implode(', ', array_slice($steps, 0, 5)).(count($steps) > 5 ? ', …' : '').'. '
            .($thrown === null ? '' : sprintf('The workflow also threw: %s (%s at %s:%d). ',
                rtrim($thrown->getMessage(), '.'), $thrown::class, $thrown->getFile(), $thrown->getLine()))
            .'Await the step with all() or select(), or call cancel() on it to leave it out. '
            .'The run stays open until the code is corrected.', previous: $thrown);
    }
}
