<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** What happens to an open child after its parent closes. */
enum ParentClosePolicy: string
{
    /** The child runs on. */
    case Abandon = 'abandon';

    /** Cancel the child. Its workflow cleans up first. */
    case RequestCancellation = 'request_cancellation';

    /** Close the child at once, without its cleanup. */
    case Terminate = 'terminate';
}
