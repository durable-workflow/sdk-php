<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal The workflow reads or waits for a signal that the worker doesn't declare (.github#986).
 *
 * The Server refuses such a signal, except for a run that started before a worker was there. The wait of any other run
 * couldn't end, so the task fails, and it does so for every run. The Server takes a run's declarations from the worker
 * that completed its last task, so the run goes on with a worker that has this one.
 */
final class UndeclaredSignal extends WorkflowClaimAborted
{
    /** The Server judges a report without a reason by its text, and a signal's name can be any text. */
    public readonly string $reason;

    public function __construct(string $workflowType, string $signalName)
    {
        $this->reason = 'undeclared_signal';
        parent::__construct("The workflow \"{$workflowType}\" reads the signal \"{$signalName}\", but the worker doesn't declare it. "
            .'The Server accepts such a signal only for a run that started before a worker was there, so the run could wait forever. '
            ."Give the workflow class a method with #[Signal('{$signalName}')], or call declareSignal('{$workflowType}', '{$signalName}') on the worker, "
            .'and deploy the worker again. The run waits, and goes on then.');
    }
}
