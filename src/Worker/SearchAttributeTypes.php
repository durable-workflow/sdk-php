<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use InvalidArgumentException;

/** @internal Canonical, explicitly authored search-attribute type identity. */
final class SearchAttributeTypes
{
    private const TYPES = ['string', 'keyword', 'keyword_list', 'int', 'float', 'bool', 'datetime'];

    /**
     * Null values are deletions and need no declaration. A declaration for a
     * deletion is retained because the Server records explicitly supplied types.
     *
     * @param array<array-key, mixed> $attributes
     * @return array<string, string>
     */
    public static function canonical(array $attributes, mixed $types): array
    {
        if ($attributes === [] || count($attributes) > 100) {
            throw new InvalidArgumentException('A typed search-attribute update requires between one and 100 attributes.');
        }
        foreach ($attributes as $key => $_) {
            if (!is_string($key) || preg_match('/\A[A-Za-z0-9_.:-]{1,64}\z/', $key) !== 1) {
                throw new InvalidArgumentException('Search attributes require portable string keys.');
            }
        }
        $canonical = self::typeMap($attributes, $types);
        foreach ($attributes as $key => $value) {
            if ($value !== null && !array_key_exists($key, $canonical)) {
                throw new InvalidArgumentException("Search attribute [{$key}] needs an explicit type; use null to delete it.");
            }
        }
        ksort($canonical, SORT_STRING);

        return $canonical;
    }

    /**
     * What goes to the Server. It records texts as they are sent, counts the spaces at their ends, and takes no
     * date with them. Until 3.76, it trimmed texts itself and removed an attribute whose text was empty.
     *
     * @template T of array<array-key, mixed>|null
     * @param T $attributes
     * @return T
     */
    public static function toSend(?array $attributes, mixed $types = null): ?array
    {
        foreach ($attributes ?? [] as $key => $value) {
            $type = is_array($types) ? ($types[$key] ?? null) : null;
            $attributes[$key] = is_array($value)
                ? array_map(static fn (mixed $item): mixed => self::withinLimit($item, 255), $value)
                : self::textToSend($value, $type);
        }

        return $attributes;
    }

    private static function textToSend(mixed $value, mixed $type): mixed
    {
        if (is_string($value) && trim($value) === '' && in_array($type, ['int', 'float', 'bool', 'datetime', 'keyword_list'], true)) {
            return null;
        }
        if (is_string($value) && in_array($type, [null, 'datetime'], true) && self::dateTime($value)) {
            return trim($value);
        }

        return self::withinLimit($value, $type === 'keyword' ? 255 : 2048);
    }

    private static function withinLimit(mixed $text, int $bytes): mixed
    {
        return is_string($text) && strlen($text) > $bytes && strlen(trim($text)) <= $bytes ? trim($text) : $text;
    }

    /**
     * @param array<array-key, mixed> $attributes
     * @return array<string, string>
     */
    private static function typeMap(array $attributes, mixed $types): array
    {
        if (!is_array($types)) {
            throw new InvalidArgumentException('Search-attribute types must be a canonical type map.');
        }
        $canonical = [];
        foreach ($types as $key => $type) {
            if (!is_string($key) || !array_key_exists($key, $attributes)) {
                throw new InvalidArgumentException('A declared search-attribute type has no corresponding attribute.');
            }
            if (!is_string($type) || !in_array($type, self::TYPES, true)) {
                throw new InvalidArgumentException("Search attribute [{$key}] must declare a canonical type name.");
            }
            if (!self::accepts($type, $attributes[$key])) {
                throw new InvalidArgumentException("Search attribute [{$key}] has a value incompatible with its declared type.");
            }
            $canonical[$key] = $type;
        }
        return $canonical;
    }

    private static function accepts(string $type, mixed $value): bool
    {
        if ($value === null) {
            return true;
        }

        return match ($type) {
            'string' => self::stringValue($value, 2048, allowBlank: true),
            'keyword' => self::stringValue($value, 255, allowBlank: true),
            'keyword_list' => self::keywordList($value),
            'int' => is_int($value),
            'float' => is_int($value) || (is_float($value) && is_finite($value)),
            'bool' => is_bool($value),
            'datetime' => self::dateTime($value),
            default => false,
        };
    }

    private static function stringValue(mixed $value, int $limit, bool $allowBlank = false): bool
    {
        if (!is_string($value) || (!$allowBlank && trim($value) === '')) {
            return false;
        }
        $length = preg_match_all('/./su', trim($value));

        return $length !== false && $length <= $limit;
    }

    private static function keywordList(mixed $value): bool
    {
        if (!is_array($value) || !array_is_list($value)) {
            return false;
        }
        foreach ($value as $item) {
            if (!self::stringValue($item, 255, allowBlank: true)) {
                return false;
            }
        }

        return true;
    }

    private static function dateTime(mixed $value): bool
    {
        if (!is_string($value) || !self::stringValue($value, 2048)
            || preg_match('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)\z/i', trim($value)) !== 1) {
            return false;
        }
        $parsed = date_parse(trim($value));

        return $parsed['warning_count'] === 0 && $parsed['error_count'] === 0;
    }
}
