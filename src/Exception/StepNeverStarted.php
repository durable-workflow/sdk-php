<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * The workflow returned, but a step that it had prepared with a `defer…()` method was never started.
 *
 * The workflow task fails, and the run stays open. It goes on when a worker with corrected code gets the task.
 */
final class StepNeverStarted extends DurableWorkflowException
{
    public readonly string $reason;

    /** @param list<string> $steps each step's method, name, file and line */
    public function __construct(public readonly array $steps)
    {
        $this->reason = 'step_never_started';
        parent::__construct('The workflow returned without starting '.(count($steps) === 1 ? 'a step' : count($steps).' steps')
            .' that it had prepared: '.implode(', ', array_slice($steps, 0, 5)).(count($steps) > 5 ? ', …' : '')
            .'. Await it with all() or select(), or call cancel() on it to leave it out.');
    }
}
