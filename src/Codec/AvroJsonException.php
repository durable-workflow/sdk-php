<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use DurableWorkflow\Exception\DurableWorkflowException;

/**
 * An Avro JSON datum is not one valid durable_workflow.protocol.Value.
 *
 * `$reason` uses the Server's shared vector error names: `invalid_datum`,
 * `duplicate_map_key`, `invalid_long`, `invalid_double`, `invalid_bytes`,
 * `depth_limit`, `value_limit`, `input_size` or `output_size`.
 */
final class AvroJsonException extends DurableWorkflowException
{
    public function __construct(public readonly string $reason, ?\Throwable $previous = null)
    {
        parent::__construct('invalid_avro_json: '.$reason, 0, $previous);
    }
}
