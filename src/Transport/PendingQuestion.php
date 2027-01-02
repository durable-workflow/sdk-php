<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use Closure;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use Fiber;

/**
 * @internal A question to the Server that doesn't hold up the one who asks it. While the answer is outstanding, or during the
 * pause before the question is repeated, {@see goOn()} returns, and the caller can look after an activity that runs in another
 * process. A question that nobody needs any more is given up with this object.
 *
 * Only the SDK's own HTTP client can wait like that. With any other one, goOn() returns when the question is over.
 */
final class PendingQuestion
{
    /** @var Fiber<mixed, mixed, mixed, mixed>|null the one that goes on right now */
    private static ?Fiber $asking = null;
    /** @var Fiber<mixed, mixed, mixed, mixed> */
    private Fiber $fiber;

    /** @param Closure(): mixed $question */
    public function __construct(Closure $question)
    {
        $this->fiber = new Fiber(ExecutionTelemetry::bind($question));
    }

    /** Whether the question is over. What it throws comes out here. */
    public function goOn(): bool
    {
        $before = self::$asking;
        self::$asking = $this->fiber;
        try {
            $this->fiber->isStarted() ? $this->fiber->resume() : $this->fiber->start();
        } finally {
            self::$asking = $before;
        }

        return $this->fiber->isTerminated();
    }

    public function answer(): mixed
    {
        return $this->fiber->getReturn();
    }

    /** Whether the code that runs now belongs to such a question, and so has to call {@see wait()} again and again instead of blocking. */
    public static function isAsking(): bool
    {
        return self::$asking !== null && Fiber::getCurrent() === self::$asking;
    }

    public static function wait(): void
    {
        Fiber::suspend();
    }
}
