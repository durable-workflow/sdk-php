<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Fiber;
use LogicException;
use Throwable;
use WeakReference;

/**
 * Runs the workflow of a replay, but doesn't keep its Fiber in memory. Only {@see Replayer::replay()} does, so PHP
 * frees the Fiber when that method ends.
 *
 * PHP's garbage collector can't do it: it doesn't see an error that waits for a suspended `finally` block, nor the
 * argument of Fiber::suspend(). Both can lead back to the Fiber, the error through its trace, which has the arguments
 * of every call. So nothing but that method may hold the Fiber.
 *
 * @internal
 */
final class ReplayFiber
{
    /** @var WeakReference<Fiber<mixed, mixed, mixed, mixed>> */
    private readonly WeakReference $fiber;

    /** @param Fiber<mixed, mixed, mixed, mixed> $fiber */
    public function __construct(Fiber $fiber)
    {
        $this->fiber = WeakReference::create($fiber);
    }

    public function start(): mixed
    {
        return $this->fiber()->start();
    }

    public function resume(mixed $value): mixed
    {
        return $this->fiber()->resume($value);
    }

    public function throw(Throwable $failure): mixed
    {
        return $this->fiber()->throw($failure);
    }

    public function isTerminated(): bool
    {
        return $this->fiber()->isTerminated();
    }

    /** @return Fiber<mixed, mixed, mixed, mixed> */
    private function fiber(): Fiber
    {
        return $this->fiber->get() ?? throw new LogicException('The replay has ended.');
    }
}
