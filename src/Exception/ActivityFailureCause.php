<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use JsonException;
use UnexpectedValueException;

/** An application-authored cause recorded with a remote activity failure. */
final class ActivityFailureCause
{
    public function __construct(
        public readonly string $failureType,
        public readonly string $message,
    ) {
    }

    /**
     * @internal
     * @return list<self>
     */
    public static function fromRecordedException(mixed $exception): array
    {
        if (!is_array($exception) || !array_key_exists('causes', $exception)) {
            return [];
        }
        $records = $exception['causes'];
        if (!is_array($records) || !array_is_list($records) || $records === [] || count($records) > 8) {
            throw new UnexpectedValueException('Invalid recorded activity failure causes.');
        }
        $causes = [];
        foreach ($records as $record) {
            if (!is_array($record) || count($record) !== 2
                || !is_string($record['type'] ?? null) || $record['type'] === '' || strlen($record['type']) > 128
                || !is_string($record['message'] ?? null) || $record['message'] === '' || strlen($record['message']) > 2048) {
                throw new UnexpectedValueException('Invalid recorded activity failure causes.');
            }
            $causes[] = new self($record['type'], $record['message']);
        }
        try {
            $encoded = json_encode($records,
                JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_LINE_TERMINATORS | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR);
        } catch (JsonException $error) {
            throw new UnexpectedValueException('Invalid recorded activity failure causes.', previous: $error);
        }
        if (strlen($encoded) > 16_384) {
            throw new UnexpectedValueException('Recorded activity failure causes exceed 16,384 bytes.');
        }

        return $causes;
    }
}
