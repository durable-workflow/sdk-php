<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal What a workflow suspends with when this worker can't do a step that the workflow asks for (sdk-php#828).
 *
 * The task ends there and reports the refusal. The workflow never sees it: nothing failed in it, but a saga would
 * compensate. A worker that can do the step goes on from there.
 */
final class RefusedStep
{
    /**
     * @param string $unlessRecorded the type of a local activity that may go on if history already records it here (sdk-php#829)
     * @param string $step the command's type, for a step that payload protection may not cover
     */
    public function __construct(
        public readonly WorkflowClaimAborted $refusal,
        public readonly string $unlessRecorded = '',
        public readonly string $step = '',
    ) {
    }
}
