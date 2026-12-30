<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * The workflow reads a recorded value whose stored external object is gone.
 *
 * The workflow task fails, and the Server offers it again with a growing delay, so the run goes on once the object is
 * restored. A run that never reads the value isn't held up. Workflow code can't catch this.
 */
final class HistoryPayloadMissing extends HistoryPayloadTypeMismatch
{
    public const REASON = 'workflow_task_refused';

    /** @param string $detail such as `external_payload_not_found` */
    public function __construct(string $event, ?int $sequence, public readonly string $detail)
    {
        parent::__construct($event, $sequence);
        $this->message = "The stored payload of {$event} at history sequence ".($sequence ?? 'unknown')." is missing: {$detail}.";
    }
}
