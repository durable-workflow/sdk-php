<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\ActivityFailure;
use RuntimeException;
use Throwable;

final class ApplicationFailureFixture
{
    /** @return iterable<string, array{Throwable, array<string, mixed>}> */
    public static function cases(): iterable
    {
        // Verbatim from durable-workflow/.github at ad1301b9d8d5c9ae8c1b66a20f44ca0906a57f15.
        $fixture = json_decode((string) file_get_contents(__DIR__.'/../fixtures/failure-envelope-v1.json'),
            true, flags: JSON_THROW_ON_ERROR);
        foreach ($fixture['application_cases'] as $case) {
            $inner = $case['input'];
            $error = self::classified($inner);
            foreach ($inner['wrappers'] as $message) {
                $error = new RuntimeException($message, previous: $error);
            }
            foreach ($inner['classified_wrappers'] ?? [] as $wrapper) {
                $error = self::classified($wrapper, $error);
            }

            yield $case['id'] => [$error, $case['expected']];
        }
    }

    /** @param array<string, mixed> $definition */
    private static function classified(array $definition, ?Throwable $previous = null): ActivityFailure
    {
        $details = match ($definition['details_golden_case']) {
            null => null,
            'long_7' => 7,
            default => throw new RuntimeException('Add the new Avro case to the PHP fixture adapter.'),
        };

        return new ActivityFailure(
            $definition['exception_type'],
            $definition['message'],
            $details,
            $definition['non_retryable'],
            $previous,
        );
    }
}
