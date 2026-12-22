<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Event;

/**
 * With cooperative cancellation, each activity runs in its own child process.
 * The bridge dispatches this event there before the handler runs. Open your own
 * network connections again in a listener: a socket the worker had already
 * opened is shared with it. The bridge does that for Laravel's database and
 * Redis connections and for Symfony's Doctrine connections.
 */
final class ActivityProcessStarted
{
}
