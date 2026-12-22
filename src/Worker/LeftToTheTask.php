<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal What a workflow suspends with when only its workflow task can answer a call (sdk-php#826).
 *
 * After an activity, the worker replays the run ahead of that task. Such a replay has no local activities, no
 * cancellation scopes and no time for its last event. It ends at the call. Throwing there would show the workflow an
 * error that its task never gives, and a saga would take that for a failure.
 */
final class LeftToTheTask
{
}
