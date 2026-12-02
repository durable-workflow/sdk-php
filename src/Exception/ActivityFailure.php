<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use InvalidArgumentException;
use Throwable;

/** An application failure raised by an activity and classified by a portable type. */
final class ActivityFailure extends DurableWorkflowException
{
    public function __construct(
        public readonly string $failureType,
        string $message,
        public readonly mixed $details = null,
        public readonly bool $nonRetryable = false,
        ?Throwable $previous = null,
    ) {
        if ($failureType === '' || trim($failureType) !== $failureType || strlen($failureType) > 255
            || preg_match('//u', $failureType) !== 1) {
            throw new InvalidArgumentException('Activity failure types must be nonempty UTF-8 strings, at most 255 bytes, with no surrounding whitespace.');
        }

        parent::__construct($message, previous: $previous);
    }

    public static function nonRetryable(
        string $failureType,
        string $message,
        mixed $details = null,
        ?Throwable $previous = null,
    ): self {
        return new self($failureType, $message, $details, nonRetryable: true, previous: $previous);
    }
}
