<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use InvalidArgumentException;

/** An application failure raised by an activity and classified by a portable type. */
final class ActivityFailure extends DurableWorkflowException
{
    /** @param array<string, mixed>|null $details */
    public function __construct(
        public readonly string $failureType,
        string $message,
        public readonly ?array $details = null,
        public readonly bool $nonRetryable = false,
    ) {
        if ($failureType === '' || trim($failureType) !== $failureType || strlen($failureType) > 255
            || preg_match('//u', $failureType) !== 1) {
            throw new InvalidArgumentException('Activity failure types must be nonempty UTF-8 strings, at most 255 bytes, with no surrounding whitespace.');
        }

        parent::__construct($message);
    }

    /** @param array<string, mixed>|null $details */
    public static function nonRetryable(string $failureType, string $message, ?array $details = null): self
    {
        return new self($failureType, $message, $details, nonRetryable: true);
    }
}
