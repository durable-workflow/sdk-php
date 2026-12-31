<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Throwable;

final class ReplayResult
{
    /**
     * @param list<array<string, mixed>> $commands
     * @param list<array{stream_name: string, through_position: int}> $messageStreamCursors
     * @param list<array{stream_name: string, after_position: int}> $messageStreamWaits
     * @param array<string, int|string>|null $selectionChildAwait
     * @param array<string, int|string>|null $cancellationPoint Where the workflow waits and would get a cancellation of its run.
     * @param list<string> $argumentsNotCompared What a replay test can't read: the steps with their arguments, and the workflow's result.
     */
    public function __construct(
        public readonly array $commands,
        public readonly array $messageStreamCursors = [],
        public readonly array $messageStreamWaits = [],
        public readonly ?Throwable $terminalFailure = null,
        public readonly ?int $failedActivitySequence = null,
        public readonly ?string $failedActivityExecutionId = null,
        public readonly ?CancellationDelivery $cancellationDelivery = null,
        public readonly ?PreparedLocalActivityCall $preparedLocalActivity = null,
        public readonly ?PreparedLocalActivityGroup $preparedLocalActivityGroup = null,
        public readonly ?CancellationScopeOpening $cancellationScopeOpening = null,
        public readonly ?CancellationScopeDeliveryIntent $cancellationScopeDelivery = null,
        public readonly ?array $selectionChildAwait = null,
        public readonly array $argumentsNotCompared = [],
        /** The place of the next step, when a scope delivery names one that has started before. */
        public readonly ?int $nextSequence = null,
        /** Whether the Server has to record these commands before the next step runs, because it can refuse them. */
        public readonly bool $recordFirst = false,
        public readonly ?array $cancellationPoint = null,
    ) {
    }
}
