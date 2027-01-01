<?php

declare(strict_types=1);

namespace DurableWorkflow\Failure;

use DurableWorkflow\Exception\FailureReportRefused;

/** @internal Bounds failure text without requiring an optional Unicode extension. */
final class FailureText
{
    /** @return array{value: string, changed: bool, original_bytes: int, retained_bytes: int} */
    public static function bound(string $original, int $limit, string $field, bool $forceMarker = false, ?int $originalBytes = null): array
    {
        $bytes = strlen($original);
        if (!$forceMarker && $bytes <= $limit && preg_match('//u', $original) === 1) {
            return ['value' => $original, 'changed' => false, 'original_bytes' => $bytes, 'retained_bytes' => $bytes];
        }
        $marker = self::marker($original, $field, $originalBytes);
        $available = $limit - strlen($marker);
        if ($available < 0) {
            throw new FailureReportRefused($limit);
        }
        $prefix = substr($original, 0, $available);
        $candidate = $prefix;
        // A cut through a valid UTF-8 code point needs at most three bytes of retreat.
        for ($retreat = 0; $retreat < 3 && preg_match('//u', $candidate) !== 1; ++$retreat) {
            $candidate = substr($candidate, 0, -1);
        }
        if (preg_match('//u', $candidate) !== 1) {
            // Repair only the bounded prefix, never allocate an escaped copy of
            // an arbitrarily large original just to retain its first 64 KiB.
            $candidate = json_decode(json_encode($prefix,
                JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE | JSON_UNESCAPED_UNICODE), true, flags: JSON_THROW_ON_ERROR);
            $candidate = substr($candidate, 0, $available);
            while (preg_match('//u', $candidate) !== 1) {
                $candidate = substr($candidate, 0, -1);
            }
        }

        return ['value' => $candidate.$marker, 'changed' => true,
            'original_bytes' => $bytes, 'retained_bytes' => strlen($candidate)];
    }

    /**
     * PostgreSQL stores no NUL character, so the Server could never record such a report. The name of an anonymous
     * class has one, followed by the path of its file: "RuntimeException@anonymous\0/app/orders.php:12$0".
     * The name of a class needn't be UTF-8, and JSON holds nothing else. Messages and stack traces are repaired where their
     * length is limited.
     *
     * @param array<string, mixed> $report
     * @return array<string, mixed>
     */
    public static function storable(array $report): array
    {
        foreach (['message', 'type', 'class', 'exception_type', 'stack_trace'] as $field) {
            if (is_string($report[$field] ?? null) && str_contains($report[$field], "\0")) {
                $text = preg_replace('/(?<=@anonymous)\0[^\0]{0,4096}?:\d+\$[0-9a-f]+/', '', $report[$field]) ?? $report[$field];
                $report[$field] = str_replace("\0", '', $text);
            }
            if (in_array($field, ['type', 'class', 'exception_type'], true) && is_string($report[$field] ?? null)) {
                $report[$field] = json_decode((string) json_encode($report[$field], JSON_INVALID_UTF8_SUBSTITUTE));
            }
        }
        if (is_array($report['exception'] ?? null)) {
            $report['exception'] = self::storable($report['exception']);
        }
        if (is_array($report['attempts'] ?? null)) {
            $report['attempts'] = array_map(static fn (mixed $attempt): mixed => is_array($attempt) ? self::storable($attempt) : $attempt, $report['attempts']);
        }

        return $report;
    }

    public static function minimumBytes(string $original, string $field): int
    {
        return strlen(self::marker($original, $field));
    }

    private static function marker(string $original, string $field, ?int $originalBytes = null): string
    {
        $bytes = $originalBytes ?? strlen($original);
        return "\n[truncated failure report; original {$field} {$bytes} bytes]";
    }

}
