<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Exception\DurableOperationCancelled;
use Throwable;

/**
 * A member of a select() that another member had already won when it began, so it was never started.
 *
 * @internal
 */
final class UnstartedOperation
{
    private bool $cancelled = false;

    private bool $ended = false;

    private mixed $value = null;

    private ?Throwable $failure = null;

    /** @param Closure(): mixed $start */
    public function __construct(private readonly Closure $start)
    {
    }

    /** Awaiting the member starts it, once. */
    public function await(DurableOperationHandle $handle): mixed
    {
        if ($this->cancelled) {
            throw new DurableOperationCancelled($handle->selectionGroupId, $handle->key, $handle->index, $handle->kind, $handle->identity);
        }
        if (!$this->ended) {
            try {
                $this->value = ($this->start)();
            } catch (Throwable $failure) {
                $this->failure = $failure;
            }
            $this->ended = true;
        }
        if ($this->failure !== null) {
            throw $this->failure;
        }

        return $this->value;
    }

    public function cancel(): void
    {
        $this->cancelled = $this->cancelled || !$this->ended;
    }
}
