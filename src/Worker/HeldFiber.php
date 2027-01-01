<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Fiber;

/**
 * The only reference that keeps a Fiber of workflow code. When it goes, PHP frees the Fiber and runs the `finally`
 * blocks around the call at which the code waits. {@see WorkflowFiberSuspension::run()} drops what they throw. Their
 * warnings, for example for a variable that has no value yet, belong to nobody either.
 *
 * An object that keeps its own generator stays when the Fiber is gone, until PHP collects cycles. PHP does that at any
 * later moment, and then the error of the generator's `finally` block would end whatever the worker does, for example
 * the activity of another run (sdk-php#1019). So the collector runs here, outside of any Fiber: inside one, two such
 * errors can crash PHP.
 *
 * @internal
 */
final class HeldFiber
{
    /** @param Fiber<mixed, mixed, mixed, mixed>|null $fiber */
    public function __construct(private ?Fiber $fiber)
    {
    }

    /** @return Fiber<mixed, mixed, mixed, mixed> */
    public function fiber(): Fiber
    {
        return $this->fiber ?? throw new \LogicException('The Fiber has ended.');
    }

    public function __destruct()
    {
        set_error_handler(static fn (): bool => true);
        try {
            $this->fiber = null;
            gc_collect_cycles();
        } catch (\Throwable) { // @phpstan-ignore catch.neverThrown (the destructors that the collector runs can throw)
            // If an object of other code is collected at this moment and its destructor fails, that error is dropped too.
        } finally {
            restore_error_handler();
        }
    }
}
