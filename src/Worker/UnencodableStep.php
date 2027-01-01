<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\CodecException;
use Throwable;

/**
 * @internal The workflow hands a step a value that no payload can hold, or ends with one.
 *
 * That is a mistake in its code, so the task fails, and the run goes on with corrected code. A workflow that catches the
 * error can't hide it.
 */
final class UnencodableStep extends WorkflowClaimAborted
{
    public const PREFIX = 'avro_value_encode_failed: ';

    public readonly string $reason;

    /** @param string|null $field the field of the step that JSON can't hold, null if it's a payload */
    public function __construct(string $step, Throwable $failure, ?string $field = null)
    {
        $this->reason = 'payload_encode_failed';
        parent::__construct(sprintf("%s can't be sent, because %s: %s. The run waits, and goes on with corrected code.",
            $step, $field === null ? "a payload can't hold its value" : "JSON can't hold its field {$field}", self::why($failure)), previous: $failure);
    }

    /** The message of an activity whose result no payload can hold. It has run, so that is a failed attempt. */
    public static function ofResult(Throwable $failure): string
    {
        return sprintf("The activity's result can't be recorded, because a payload can't hold it: %s.", self::why($failure));
    }

    /** The message of a heartbeat whose details no payload can hold. */
    public static function ofHeartbeat(Throwable $failure): string
    {
        return sprintf("The heartbeat's details can't be sent, because a payload can't hold them: %s.", self::why($failure));
    }

    private static function why(Throwable $failure): string
    {
        // Only these two describe the value without quoting it. Another codec's text could have the value in it.
        return rtrim(match (true) {
            $failure instanceof CodecException && str_starts_with($failure->getMessage(), self::PREFIX) => substr($failure->getMessage(), strlen(self::PREFIX)),
            $failure instanceof \JsonException => $failure->getMessage(),
            default => $failure::class,
        }, '.');
    }

    public static function of(WorkflowCommand $step, Throwable $failure): self
    {
        $name = $step->attributes['activity_type'] ?? $step->attributes['workflow_type'] ?? $step->attributes['signal_name'] ?? $step->attributes['operation_name'] ?? null;

        return new self('The '.match ($step->type) {
            'schedule_activity' => 'activity',
            'record_local_activity' => 'local activity',
            'start_child_workflow' => 'child workflow',
            default => 'step '.$step->type,
        }.(is_string($name) && preg_match('//u', $name) === 1 ? " \"{$name}\"" : ''), $failure, $failure instanceof \JsonException
            // What goes into a payload has no field of its own.
            ? self::field(array_filter($step->attributes, static fn (string $name): bool => !str_ends_with($name, '_value'), ARRAY_FILTER_USE_KEY)) : null);
    }

    /**
     * The path of the first value that JSON can't hold, such as `retry_policy.non_retryable_error_types.0`. A name that it
     * can't hold itself is left out: then the path ends at the field that has the name in it.
     *
     * @param array<array-key, mixed> $fields
     */
    private static function field(array $fields): ?string
    {
        foreach ($fields as $name => $value) {
            if (json_encode([$name => $value]) === false) {
                $inner = is_array($value) ? self::field($value) : null;

                return json_encode($name) === false ? null : $name.($inner === null ? '' : '.'.$inner);
            }
        }

        return null;
    }
}
