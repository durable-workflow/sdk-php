<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal The workflow reads or waits for a signal that the worker doesn't declare (.github#986).
 *
 * The Server refuses such a signal, so the wait couldn't end. The task fails instead. The Server takes a run's
 * declarations from the worker that completed its last task, so the run goes on with a worker that has this one.
 */
final class UndeclaredSignal extends WorkflowClaimAborted
{
    /** The Server judges a report without a reason by its text, and a signal's name can be any text. */
    public readonly string $reason;

    public function __construct(string $workflowType, string $signalName)
    {
        $this->reason = 'undeclared_signal';
        parent::__construct("The workflow \"{$workflowType}\" reads the signal \"{$signalName}\", but the worker doesn't declare it. "
            .'The Server refuses such a signal, so it can never arrive. '
            ."Give the workflow class a method with #[Signal('{$signalName}')], or call declareSignal('{$workflowType}', '{$signalName}') on the worker, "
            .'and deploy the worker again. The run waits, and goes on then.');
    }
}
