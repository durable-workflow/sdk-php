<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** What an awaiting workflow does when cancellation reaches its operation. */
enum CancellationPolicy: string
{
    /** Request cancellation and continue without waiting. This is the default of activities and child workflows. */
    case TryCancel = 'try_cancel';

    /** Wait for recorded child termination or the original Activity attempt's stop acknowledgment. */
    case WaitCancellationCompleted = 'wait_cancellation_completed';

    /** Let the work run on. An activity needs a schedule_to_close_timeout for it. */
    case Abandon = 'abandon';
}
