<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** The activity deadline recorded in durable history. */
enum ActivityTimeoutKind: string
{
    case ScheduleToStart = 'schedule_to_start';
    case StartToClose = 'start_to_close';
    case ScheduleToClose = 'schedule_to_close';
    case Heartbeat = 'heartbeat';
}
