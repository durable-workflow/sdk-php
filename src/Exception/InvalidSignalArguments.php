<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A signal doesn't fit the workflow (durable-workflow/server#2331): its arguments have the wrong number or type, or
 * the worker can't open them although it has its keys.
 *
 * The Server withdraws the signal, and the run goes on as if it hadn't come. The message never contains the value.
 */
final class InvalidSignalArguments extends HistoryPayloadTypeMismatch
{
    public const REASON = 'invalid_signal_arguments';

    /** @param string $detail such as `argument_type_mismatch` */
    public function __construct(
        public readonly string $signalName,
        public readonly ?string $signalId,
        ?int $sequence,
        public readonly string $detail,
        public readonly ?string $parameter = null,
    ) {
        parent::__construct('SignalReceived', $sequence);
        $this->message = "The signal \"{$signalName}\" doesn't fit the workflow: {$detail}".($parameter === null ? '' : ", parameter {$parameter}").'.';
    }
}
