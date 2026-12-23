<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use Throwable;

/**
 * A stopping worker couldn't send the result of an activity that had finished.
 *
 * `Worker::run()` ends with it, so that the process doesn't exit as after an ordinary stop.
 */
final class ActivityResultNotSent extends DurableWorkflowException
{
    public function __construct(
        public readonly string $activityType,
        public readonly string $workflowId,
        public readonly string $runId,
        public readonly int $attempt,
        public readonly bool $local,
        Throwable $previous,
    ) {
        $workflow = $workflowId === '' ? '' : " of workflow \"{$workflowId}\"";
        parent::__construct("The worker stopped before the Server confirmed the result of ".($local ? 'local ' : '')."activity \"{$activityType}\"{$workflow}"
            .($local ? '. If it didn't arrive, another worker repeats the workflow task, and the activity runs again.'
                : ", attempt {$attempt}. If it didn't arrive, the Server counts the attempt as failed, and the retry policy decides whether the activity runs again.")
            .' Last failure: '.$previous->getMessage(), previous: $previous);
    }
}
