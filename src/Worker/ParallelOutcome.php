<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Throwable;

/** A member's value or failure from a parallel group using the settle policy. */
final class ParallelOutcome
{
    public function __construct(
        public readonly mixed $value,
        public readonly ?Throwable $failure = null,
    ) {
    }

    public function succeeded(): bool
    {
        return $this->failure === null;
    }

    public function result(): mixed
    {
        if ($this->failure !== null) {
            throw $this->failure;
        }

        return $this->value;
    }
}
