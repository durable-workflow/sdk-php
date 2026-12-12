<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use RuntimeException;

/** @internal Failure metadata returned by an isolated activity callback. */
final class ActivityExecutionFailure extends RuntimeException
{
    /**
     * @param array<string, mixed>|null $originalDiagnostics
     * @param array{codec: 'avro', blob: string}|null $localFailureDetails
     * @param list<\DurableWorkflow\Exception\ActivityFailureCause> $causes Portable causes, immediate first.
     */
    public function __construct(
        string $message,
        public readonly string $originalType,
        public readonly bool $duringEncoding = false,
        public readonly bool $cancelled = false,
        public readonly bool $invalidReport = false,
        public readonly ?string $timeoutKind = null,
        public readonly bool $storageAdmissionFailure = false,
        public readonly ?string $originalStackTrace = null,
        public readonly ?array $originalDiagnostics = null,
        public readonly bool $nonRetryable = false,
        public readonly mixed $details = null,
        public readonly ?array $localFailureDetails = null,
        public readonly array $causes = [],
    ) {
        parent::__construct($message);
    }
}
