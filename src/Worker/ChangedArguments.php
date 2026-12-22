<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** What a running worker does when a replayed step passes other arguments than the recorded ones. */
enum ChangedArguments: string
{
    /** Don't compare. The run goes on with the recorded result. */
    case Off = 'off';

    /** Log each such step once. The run goes on with the recorded result. */
    case Warn = 'warn';

    /**
     * Fail the workflow task. The Server holds the run until you deploy workflow code
     * that passes the recorded arguments and repair the run.
     */
    case Block = 'block';
}
