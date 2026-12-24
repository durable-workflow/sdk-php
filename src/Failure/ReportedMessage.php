<?php

declare(strict_types=1);

namespace DurableWorkflow\Failure;

/** @internal The message of a reported error. The Server refuses a report whose message is empty or only spaces. */
final class ReportedMessage
{
    public static function of(string $message, string $type): string
    {
        return trim($message) === '' ? "{$type} was thrown without a message." : $message;
    }
}
