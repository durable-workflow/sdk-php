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
     * @param string|null $conditionWaitResolutionClockWaitId The marked wait this pass confirmed satisfied.
     *     The first write that commits work after the wait sends it, as a bare confirmation before any
     *     mid-claim boundary when there are no commands yet (.github#525).
     * @param list<string> $argumentsNotCompared The steps of a replay test whose recorded arguments can't be read.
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
        public readonly ?string $conditionWaitResolutionClockWaitId = null,
        public readonly array $argumentsNotCompared = [],
    ) {
    }
}
