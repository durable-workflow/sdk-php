<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use LogicException;

/** @internal A deterministic tree of operations suspended by one all/parallel barrier. */
class ParallelWorkflowCommand
{
    /** @var list<DeferredWorkflowOperation|self> */
    public readonly array $operations;

    /** @var list<int|string> */
    public readonly array $keys;

    /** @param iterable<mixed, mixed> $operations */
    public function __construct(
        iterable $operations,
        public readonly string $mode = 'all',
        public readonly ?string $failurePolicy = null,
    ) {
        if (!in_array($mode, ['all', 'select'], true)) {
            throw new LogicException("Unsupported durable group mode {$mode}.");
        }
        if ($failurePolicy !== null && ($mode !== 'all' || !ParallelGroupPolicies::supports($failurePolicy))) {
            throw new LogicException('Unsupported parallel group failure policy.');
        }

        $normalized = [];
        $keys = [];
        $seenSelectionKeys = [];
        foreach ($operations as $key => $operation) {
            if (!is_int($key) && !is_string($key)) {
                throw new LogicException(sprintf(
                    'WorkflowContext::select() member keys must be integers or strings; received %s.',
                    get_debug_type($key),
                ));
            }
            if ($mode === 'select' && ((is_string($key) && $key === '') || (is_int($key) && $key < 0))) {
                throw new LogicException(
                    'WorkflowContext::select() member keys must be non-empty strings or non-negative integers.',
                );
            }
            if ($mode === 'select' && array_key_exists($key, $seenSelectionKeys)) {
                throw new LogicException(sprintf(
                    'WorkflowContext::select() member key %s is duplicated.',
                    (string) $key,
                ));
            }
            if (!$operation instanceof DeferredWorkflowOperation && !$operation instanceof self) {
                throw new LogicException(sprintf(
                    'WorkflowContext::%s() accepts deferred workflow operations or nested all()/parallel() barriers; received %s.',
                    $mode === 'select' ? 'select' : 'all',
                    get_debug_type($operation),
                ));
            }
            if ($mode === 'select' && $operation instanceof self && $operation->mode === 'select') {
                throw new LogicException('WorkflowContext::select() does not support nested selection groups.');
            }
            if ($operation instanceof self && ($operation->failurePolicy !== $failurePolicy
                || ($failurePolicy !== null && $operation->mode !== 'all'))) {
                throw new LogicException('Nested parallel groups must use the same failure policy.');
            }
            if ($operation instanceof DeferredWorkflowOperation && $failurePolicy !== null) {
                $command = $operation->command;
                if (!in_array($command->type, ['schedule_activity', 'start_child_workflow', 'start_timer', 'open_condition_wait'], true)) {
                    throw new LogicException('Explicit parallel failure policies require queued activities, children, timers or condition waits.');
                }
                if ($failurePolicy === ParallelGroupPolicies::CANCEL_REMAINING
                    && ($command->attributes['cancellation_policy'] ?? null) === 'wait_cancellation_completed') {
                    throw new LogicException('parallel_group_wait_cancellation_unqualified');
                }
            }
            $normalized[] = $operation;
            $keys[] = $key;
            $seenSelectionKeys[$key] = true;
        }

        if ($mode === 'select' && $normalized === []) {
            throw new LogicException('WorkflowContext::select() requires at least one durable operation.');
        }

        $this->operations = $normalized;
        $this->keys = $keys;
    }

    /** @internal */
    public function has(string $type): bool
    {
        foreach ($this->operations as $operation) {
            if ($operation instanceof self ? $operation->has($type) : $operation->command->type === $type) {
                return true;
            }
        }

        return false;
    }

    /** @internal */
    public function withLocalActivitiesIn(string $scopeId): self
    {
        return new self(array_combine($this->keys, array_map(static fn (DeferredWorkflowOperation|self $operation): DeferredWorkflowOperation|self => match (true) {
            $operation instanceof self => $operation->withLocalActivitiesIn($scopeId),
            $operation->command->type === 'record_local_activity' => new DeferredWorkflowOperation($operation->command->inScope($scopeId)),
            default => $operation,
        }, $this->operations)), $this->mode, $this->failurePolicy);
    }

    /**
     * The same group with the failure policy that history recorded. What a failure does to the other members is an
     * option. Whether the group waits for all of them, or ends at the first failure, still has to match.
     *
     * @internal
     */
    public function withRecordedFailurePolicy(mixed $recorded): self
    {
        $settles = $this->failurePolicy === ParallelGroupPolicies::SETTLE;
        if ($this->mode !== 'all' || $recorded === $this->failurePolicy || ($recorded !== null && !ParallelGroupPolicies::supports($recorded))
            || $settles !== ($recorded === ParallelGroupPolicies::SETTLE)) {
            return $this;
        }
        $operations = [];
        foreach ($this->operations as $index => $operation) {
            $operations[$this->keys[$index]] = match (true) {
                $operation instanceof self => $operation->withRecordedFailurePolicy($recorded),
                // Under this policy, a member can't have been recorded as one that has to end first.
                $recorded === ParallelGroupPolicies::CANCEL_REMAINING
                    && ($operation->command->attributes['cancellation_policy'] ?? null) === 'wait_cancellation_completed'
                    => new DeferredWorkflowOperation($operation->command->withAttributes(['cancellation_policy' => 'try_cancel'])),
                default => $operation,
            };
        }

        return new self($operations, $this->mode, $recorded);
    }

    /**
     * The same group with every step in this cancellation scope.
     *
     * @internal
     */
    public function inScope(string $scopeId): self
    {
        $operations = [];
        foreach ($this->operations as $index => $operation) {
            $operations[$this->keys[$index]] = $operation instanceof self ? $operation->inScope($scopeId)
                : new DeferredWorkflowOperation($operation->command->inScope($scopeId));
        }

        return new self($operations, $this->mode, $this->failurePolicy);
    }

    public function leafCount(): int
    {
        $count = 0;
        foreach ($this->operations as $operation) {
            $count += $operation instanceof self ? $operation->leafCount() : 1;
        }

        return $count;
    }


    /** @internal */
    public function containsOnlyChildWorkflows(): bool
    {
        return self::kind($this->operations) === 'child';
    }

    /**
     * @return list<array{
     *     operation: DeferredWorkflowOperation,
     *     offset: int,
     *     result_path: list<int>,
     *     group_path: list<array{
     *         parallel_group_id: string,
     *         parallel_group_kind: string,
     *         parallel_group_mode?: string,
     *         parallel_group_base_sequence: int,
     *         parallel_group_size: int,
     *         parallel_group_index: int
     *     }>
     * }>
     */
    public function leafDescriptors(int $baseSequence): array
    {
        return $this->descriptors($this->operations, $baseSequence);
    }

    /** @param list<mixed> $flatResults
     *  @return list<mixed>
     */
    public function nestedResults(array $flatResults): array
    {
        $offset = 0;

        return $this->consumeResults($flatResults, $offset);
    }

    /** @param array<int, mixed> $results
     *  @param array<int, \Throwable> $failures
     *  @return list<mixed>
     */
    public function settledResults(array $results, array $failures): array
    {
        $outcomes = array_map(static fn (mixed $value): ParallelOutcome => new ParallelOutcome($value), $results);
        foreach ($failures as $offset => $failure) {
            $outcomes[$offset] = new ParallelOutcome(null, $failure);
        }
        ksort($outcomes);

        return $this->nestedResults(array_values($outcomes));
    }

    /** @param list<mixed> $flatResults
     *  @return list<mixed>
     */
    private function consumeResults(array $flatResults, int &$offset): array
    {
        $results = [];
        foreach ($this->operations as $operation) {
            if ($operation instanceof self) {
                $results[] = $operation->consumeResults($flatResults, $offset);
                continue;
            }

            $results[] = $flatResults[$offset] ?? null;
            ++$offset;
        }

        return $results;
    }

    /**
     * @param list<DeferredWorkflowOperation|self> $operations
     * @return list<array{
     *     operation: DeferredWorkflowOperation,
     *     offset: int,
     *     result_path: list<int>,
     *     group_path: list<array{
     *         parallel_group_id: string,
     *         parallel_group_kind: string,
     *         parallel_group_mode?: string,
     *         parallel_group_base_sequence: int,
     *         parallel_group_size: int,
     *         parallel_group_index: int
     *     }>
     * }>
     */
    private function descriptors(array $operations, int $baseSequence): array
    {
        $descriptors = [];
        $cursor = 0;
        $size = self::countLeaves($operations);
        $kind = self::kind($operations) ?? 'activity';

        foreach ($operations as $index => $operation) {
            $memberSize = $operation instanceof self ? $operation->leafCount() : 1;
            if ($operation instanceof DeferredWorkflowOperation) {
                $descriptors[] = [
                    'operation' => $operation,
                    'offset' => $cursor,
                    'result_path' => [$index],
                    'group_path' => [$this->groupEntry(
                        $baseSequence,
                        $size,
                        $cursor,
                        $kind,
                        $this->keys[$index] ?? $index,
                        $index,
                        $baseSequence + $cursor,
                        $memberSize,
                        self::operationKind($operation),
                    )],
                ];
                ++$cursor;
                continue;
            }

            foreach ($operation->descriptors($operation->operations, $baseSequence + $cursor) as $descriptor) {
                $descriptors[] = [
                    'operation' => $descriptor['operation'],
                    'offset' => $cursor + $descriptor['offset'],
                    'result_path' => array_merge([$index], $descriptor['result_path']),
                    'group_path' => array_merge([
                        $this->groupEntry(
                            $baseSequence,
                            $size,
                            $cursor + $descriptor['offset'],
                            $kind,
                            $this->keys[$index] ?? $index,
                            $index,
                            $baseSequence + $cursor,
                            $memberSize,
                            'group',
                        ),
                    ], $descriptor['group_path']),
                ];
            }
            $cursor += $operation->leafCount();
        }

        return $descriptors;
    }

    /** @param list<DeferredWorkflowOperation|self> $operations */
    private static function countLeaves(array $operations): int
    {
        $count = 0;
        foreach ($operations as $operation) {
            $count += $operation instanceof self ? self::countLeaves($operation->operations) : 1;
        }

        return $count;
    }

    /** @param list<DeferredWorkflowOperation|self> $operations */
    private static function kind(array $operations): ?string
    {
        $kind = null;
        foreach ($operations as $operation) {
            $operationKind = $operation instanceof self
                ? self::kind($operation->operations)
                : match ($operation->command->historyShape) {
                    'activity' => 'activity',
                    'child_workflow' => 'child',
                    'timer' => 'timer',
                    'condition_wait' => 'condition',
                    default => throw new LogicException(sprintf(
                        'WorkflowContext::all() does not support deferred %s operations.',
                        $operation->command->historyShape,
                    )),
                };

            if ($operationKind === null) {
                continue;
            }

            if ($kind === null) {
                $kind = $operationKind;
            } elseif ($kind !== $operationKind) {
                return 'mixed';
            }
        }

        return $kind;
    }

    /**
     * @return array{
     *     parallel_group_id: string,
     *     parallel_group_kind: string,
     *     parallel_group_mode?: string,
     *     parallel_group_base_sequence: int,
     *     parallel_group_size: int,
     *     parallel_group_index: int
     * }
     */
    private function groupEntry(
        int $baseSequence,
        int $size,
        int $index,
        string $kind,
        int|string $memberKey,
        int $memberIndex,
        int $memberBaseSequence,
        int $memberSize,
        string $memberKind,
    ): array
    {
        $prefix = $this->mode === 'select' ? 'select-calls' : match ($kind) {
            'activity' => 'parallel-activities',
            'child' => 'parallel-children',
            'timer' => 'parallel-timers',
            default => 'parallel-calls',
        };

        return array_filter([
            'parallel_group_id' => sprintf('%s:%d:%d', $prefix, $baseSequence, $size),
            'parallel_group_kind' => $kind,
            'parallel_group_mode' => $this->mode === 'select' ? 'select' : null,
            ParallelGroupPolicies::FIELD => $this->failurePolicy,
            'parallel_group_base_sequence' => $baseSequence,
            'parallel_group_size' => $size,
            'parallel_group_index' => $index,
            'selection_member_key' => $this->mode === 'select' ? $memberKey : null,
            'selection_member_index' => $this->mode === 'select' ? $memberIndex : null,
            'selection_member_base_sequence' => $this->mode === 'select' ? $memberBaseSequence : null,
            'selection_member_size' => $this->mode === 'select' ? $memberSize : null,
            'selection_member_kind' => $this->mode === 'select' ? $memberKind : null,
        ], static fn (mixed $value): bool => $value !== null);
    }

    /**
     * @param array<string, mixed> $winner
     * @param array<int, \Closure(): mixed> $flatResults
     * @param array<int, \Throwable> $flatFailures
     * @param array<int, string> $operationIdentities
     */
    public function selectionResult(
        int $baseSequence,
        array $winner,
        array $flatResults,
        array $flatFailures,
        string $workflowId,
        string $runId,
        array $operationIdentities = [],
    ): SelectionResult
    {
        $winnerIndex = is_int($winner['member_index'] ?? null) ? $winner['member_index'] : 0;
        $handles = [];
        $cursor = 0;
        foreach ($this->operations as $index => $operation) {
            $size = $operation instanceof self ? $operation->leafCount() : 1;
            $key = $this->keys[$index] ?? $index;
            $kind = self::operationKind($operation);
            $identity = $index === $winnerIndex && is_string($winner['operation_identity'] ?? null)
                ? $winner['operation_identity']
                : ($kind === 'group'
                    ? sprintf('group:%d:%d', $baseSequence + $cursor, $size)
                    : ($operationIdentities[$baseSequence + $cursor] ?? null));
            if (!is_string($identity) || $identity === '') {
                throw new LogicException(sprintf(
                    'Selection member [%s] is missing its durable scheduled or open operation identity.',
                    (string) $key,
                ));
            }
            $handles[$key] = new DurableOperationHandle(
                $key,
                $index,
                $kind,
                $identity,
                $baseSequence + $cursor,
                $size,
                sprintf('select-calls:%d:%d', $baseSequence, $this->leafCount()),
                $operation,
                $workflowId,
                $runId,
                lost: $index !== $winnerIndex,
            );
            $cursor += $size;
        }

        $winnerKey = $this->keys[$winnerIndex] ?? $winnerIndex;
        $winnerHandle = $handles[$winnerKey];
        $winnerFailure = $this->memberFailure($baseSequence, $winnerIndex, $winner, $flatFailures);
        $winnerValue = $winnerFailure === null ? $this->memberValue($winnerIndex, $flatResults) : null;

        return new SelectionResult(
            $winnerKey,
            $winnerIndex,
            $winnerHandle->kind,
            $winnerHandle->identity,
            $winnerValue,
            $winnerFailure,
            $winnerHandle,
            $handles,
        );
    }

    /**
     * The result of a selection whose condition at $offset comes true in this task.
     *
     * @internal
     * @param array<int, \Closure(): mixed> $flatResults
     * @param array<int, mixed> $flatFailures
     * @param array<int, string> $operationIdentities
     */
    public function selectionWonBy(
        int $baseSequence, int $offset, array $flatResults, array $flatFailures, WorkflowContext $context, array $operationIdentities,
    ): SelectionResult {
        $index = 0;
        for ($end = 0; $end <= $offset; ++$index) {
            $operation = $this->operations[$index];
            $end += $operation instanceof self ? $operation->leafCount() : 1;
        }

        return $this->selectionResult($baseSequence, ['member_index' => $index - 1], [$offset => static fn (): bool => true] + $flatResults, $flatFailures,
            $context->workflowId, $context->runId, $operationIdentities);
    }

    /**
     * The result of a select() whose member at $winnerIndex was already decided when it began. No other one started.
     *
     * @internal
     */
    public function decidedResult(int $winnerIndex, mixed $value, WorkflowContext $context): SelectionResult
    {
        $handles = [];
        $scope = $context->currentCancellationScopeId();
        $shields = $context->cancellationShieldDepth();
        foreach ($this->operations as $index => $operation) {
            $key = $this->keys[$index];
            $handles[$key] = new DurableOperationHandle(
                $key,
                $index,
                self::operationKind($operation),
                "not-started:{$index}",
                0,
                $operation instanceof self ? $operation->leafCount() : 1,
                '',
                $operation,
                $context->workflowId,
                $context->runId,
                new UnstartedOperation($index === $winnerIndex
                    ? static fn (): mixed => $value
                    : static fn (): mixed => $context->startAfterSelection($operation, $scope, $shields)),
            );
        }
        $winner = $handles[$this->keys[$winnerIndex]];

        return new SelectionResult($winner->key, $winnerIndex, $winner->kind, $winner->identity, $value, null, $winner, $handles);
    }

    /** @param array<int, \Closure(): mixed> $flatResults */
    private function memberValue(int $memberIndex, array $flatResults): mixed
    {
        $cursor = 0;
        foreach ($this->operations as $index => $operation) {
            $size = $operation instanceof self ? $operation->leafCount() : 1;
            if ($index === $memberIndex) {
                if (!$operation instanceof self) {
                    return isset($flatResults[$cursor]) ? ($flatResults[$cursor])() : null;
                }

                $results = [];
                for ($offset = $cursor; $offset < $cursor + $size; ++$offset) {
                    $results[] = isset($flatResults[$offset]) ? ($flatResults[$offset])() : null;
                }

                return $operation->nestedResults($results);
            }
            $cursor += $size;
        }

        return null;
    }

    /** @param array<string, mixed> $winner
     *  @param array<int, \Throwable> $flatFailures
     */
    private function memberFailure(
        int $baseSequence,
        int $memberIndex,
        array $winner,
        array $flatFailures,
    ): ?\Throwable
    {
        $resolutionSequence = is_int($winner['_resolution_sequence'] ?? null)
            ? $winner['_resolution_sequence']
            : null;
        if (($winner['outcome'] ?? null) === 'failed' && $resolutionSequence !== null) {
            $failure = $flatFailures[$resolutionSequence - $baseSequence] ?? null;

            return $failure instanceof \Throwable ? $failure : null;
        }

        $cursor = 0;
        foreach ($this->operations as $index => $operation) {
            $size = $operation instanceof self ? $operation->leafCount() : 1;
            if ($index === $memberIndex) {
                for ($offset = 0; $offset < $size; ++$offset) {
                    if (($flatFailures[$cursor + $offset] ?? null) instanceof \Throwable) {
                        return $flatFailures[$cursor + $offset];
                    }
                }

                return null;
            }
            $cursor += $size;
        }

        return null;
    }

    private static function operationKind(DeferredWorkflowOperation|self $operation): string
    {
        if ($operation instanceof self) {
            return 'group';
        }

        return match ($operation->command->historyShape) {
            'activity' => 'activity',
            'child_workflow' => 'child',
            'timer' => 'timer',
            'condition_wait' => 'condition',
            default => $operation->command->historyShape,
        };
    }
}
