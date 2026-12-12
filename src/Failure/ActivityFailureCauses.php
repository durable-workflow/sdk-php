<?php

declare(strict_types=1);

namespace DurableWorkflow\Failure;

use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Exception\FailureCause;
use Throwable;

/**
 * @internal Projects a PHP `previous` chain to the portable v1 cause list.
 *
 * The deterministic rule (identical in every SDK): walk from the immediate
 * cause of the reported failure and keep each {@see FailureCause}, in order.
 * Stop at the first link that is not a portable cause, at a repeated link, or
 * after `max_causes` entries. Stop at, and exclude, the first cause whose type
 * or message is blank (Server's top-level message whitespace set), contains
 * U+0000, is not valid UTF-8, or is longer than `max_type_bytes` or
 * `max_message_bytes`. Stop before the first cause that would make the compact
 * JSON list exceed `max_encoded_bytes`. Strings are never trimmed or
 * truncated. An empty result omits the list.
 */
final class ActivityFailureCauses
{
    public const CAPABILITY = 'activity_failure_cause_chain';
    public const READER_CAPABILITY = 'activity_failure_cause_chain_reader';
    public const READER_UNAVAILABLE = 'activity_failure_causes_reader_unavailable';
    public const READER_REQUIRED = 'activity_failure_causes_reader_required';
    public const INVALID = 'invalid_activity_failure_causes';

    /** The v1 contract's ceilings. A descriptor cannot raise them. */
    public const V1_BOUNDS = [
        'max_causes' => 8,
        'max_encoded_bytes' => 16_384,
        'max_type_bytes' => 128,
        'max_message_bytes' => 2_048,
    ];

    /** Laravel `Str::trim`'s set, which the Server uses for a blank message. */
    private const BLANK = '/\A[\x{0}\x{9}-\x{d}\x{20}\x{85}\x{a0}\x{ad}\x{34f}\x{61c}\x{115f}\x{1160}\x{1680}\x{17b4}\x{17b5}'
        .'\x{180e}\x{2000}-\x{200f}\x{2028}\x{2029}\x{202f}\x{205f}\x{2060}-\x{2065}\x{206a}-\x{206f}\x{2800}'
        .'\x{3000}\x{3164}\x{feff}\x{ffa0}\x{1d159}\x{1d173}-\x{1d17a}\x{e0020}]*\z/u';

    private const JSON_FLAGS = JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_LINE_TERMINATORS;

    /**
     * The bounds of a version-1 descriptor in `server_capabilities`, or null
     * when the member is absent, another version, or malformed.
     *
     * @return array{max_causes: int, max_encoded_bytes: int, max_type_bytes: int, max_message_bytes: int}|null
     */
    public static function descriptor(mixed $serverCapabilities): ?array
    {
        if (!is_array($serverCapabilities)) {
            return null;
        }
        $descriptor = $serverCapabilities[self::CAPABILITY] ?? null;
        if (!is_array($descriptor) || array_is_list($descriptor) || ($descriptor['version'] ?? null) !== 1) {
            return null;
        }
        $bounds = [];
        foreach (self::V1_BOUNDS as $name => $ceiling) {
            $value = $descriptor[$name] ?? null;
            if (!is_int($value) || $value < 1) {
                return null;
            }
            $bounds[$name] = min($value, $ceiling);
        }

        return $bounds;
    }

    /**
     * The portable causes below `$reported`, immediate cause first, before bounding.
     *
     * @return list<ActivityFailureCause>
     */
    public static function chain(Throwable $reported): array
    {
        $causes = [];
        $seen = [spl_object_id($reported) => true];
        for ($link = $reported->getPrevious(); $link instanceof FailureCause; $link = $link->getPrevious()) {
            if (isset($seen[spl_object_id($link)]) || count($causes) >= self::V1_BOUNDS['max_causes']) {
                break;
            }
            $seen[spl_object_id($link)] = true;
            $causes[] = new ActivityFailureCause($link->failureType, $link->getMessage());
        }

        return $causes;
    }

    /**
     * The longest prefix of `$causes` that fits `$bounds`, in wire form.
     *
     * @param list<ActivityFailureCause> $causes
     * @param array{max_causes: int, max_encoded_bytes: int, max_type_bytes: int, max_message_bytes: int} $bounds
     * @return list<array{type: string, message: string}>
     */
    public static function bound(array $causes, array $bounds = self::V1_BOUNDS): array
    {
        $list = [];
        foreach ($causes as $cause) {
            if (count($list) >= $bounds['max_causes']
                || !self::representable($cause->failureType, $bounds['max_type_bytes'])
                || !self::representable($cause->message, $bounds['max_message_bytes'])) {
                break;
            }
            $candidate = [...$list, ['type' => $cause->failureType, 'message' => $cause->message]];
            if (self::encodedBytes($candidate) > $bounds['max_encoded_bytes']) {
                break;
            }
            $list = $candidate;
        }

        return $list;
    }

    /** @param list<array{type: string, message: string}> $list */
    public static function encodedBytes(array $list): int
    {
        $encoded = json_encode($list, self::JSON_FLAGS);

        return $encoded === false ? PHP_INT_MAX : strlen($encoded);
    }

    /**
     * Read the wire form back, refusing anything a bound list cannot be.
     *
     * @return list<ActivityFailureCause>|null
     */
    public static function fromWire(mixed $list): ?array
    {
        if (!is_array($list) || !array_is_list($list) || count($list) > self::V1_BOUNDS['max_causes']) {
            return null;
        }
        $causes = [];
        foreach ($list as $entry) {
            if (!is_array($entry) || count($entry) !== 2
                || !is_string($entry['type'] ?? null) || !is_string($entry['message'] ?? null)) {
                return null;
            }
            $causes[] = new ActivityFailureCause($entry['type'], $entry['message']);
        }

        return $causes;
    }

    private static function representable(string $text, int $maxBytes): bool
    {
        return strlen($text) <= $maxBytes
            && !str_contains($text, "\0")
            && preg_match('//u', $text) === 1
            && preg_match(self::BLANK, $text) !== 1;
    }
}
