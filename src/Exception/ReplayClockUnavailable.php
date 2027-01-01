<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** Conditions, queries and updates have no time. */
final class ReplayClockUnavailable extends DurableWorkflowException
{
}
