<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;

/**
 * Compare a step's arguments with the recorded ones (.github#879). All SDKs share the rules:
 * the order of map keys doesn't matter, a null field equals a missing one, and numbers are
 * equal when their exact values are.
 *
 * @internal
 */
final class ArgumentComparison
{
    private const SHOWN_VALUE = 120;
    private const SHOWN_DIFFERENCES = 5;

    /** @param list<array{path: string, recorded: string, current: string}> $differences */
    private function __construct(public readonly array $differences)
    {
    }

    /** Compare two encoded argument lists. */
    public static function between(string $recorded, string $current): self
    {
        $found = [];
        self::compare(AvroPayloadCodec::decodeValueDatum($recorded, PHP_INT_MAX), AvroPayloadCodec::decodeValueDatum($current, PHP_INT_MAX), '', $found);

        return new self($found);
    }

    /** The places that differ, without any value. */
    public function paths(): string
    {
        return implode(', ', array_column(array_slice($this->differences, 0, self::SHOWN_DIFFERENCES), 'path'))
            .($this->more() > 0 ? " and {$this->more()} more" : '');
    }

    /** The places that differ, with the recorded and the current value. */
    public function values(): string
    {
        $lines = array_map(
            static fn (array $found): string => "  {$found['path']}: {$found['recorded']} -> {$found['current']}",
            array_slice($this->differences, 0, self::SHOWN_DIFFERENCES),
        );

        return implode("\n", $this->more() > 0 ? [...$lines, "  and {$this->more()} more"] : $lines);
    }

    private function more(): int
    {
        return max(0, count($this->differences) - self::SHOWN_DIFFERENCES);
    }

    /** @param list<array{path: string, recorded: string, current: string}> $found */
    private static function compare(mixed $recorded, mixed $current, string $path, array &$found): void
    {
        [$kind, $old] = self::branch($recorded);
        [$otherKind, $new] = self::branch($current);
        if ($kind === 'entries' && $otherKind === 'entries') {
            $old = self::fields($old);
            $new = self::fields($new);
            $names = array_map(strval(...), array_keys($old + $new));
            sort($names, SORT_STRING);
            foreach ($names as $name) {
                self::compare($old[$name] ?? null, $new[$name] ?? null, $path.self::step($name), $found);
            }

            return;
        }
        if ($kind === 'items' && $otherKind === 'items' && is_array($old) && is_array($new)) {
            for ($index = 0, $count = max(count($old), count($new)); $index < $count; ++$index) {
                $here = "{$path}[{$index}]";
                if (isset($old[$index], $new[$index])) {
                    self::compare($old[$index], $new[$index], $here, $found);
                } else {
                    $found[] = ['path' => $here,
                        'recorded' => isset($old[$index]) ? self::shown($old[$index]) : 'nothing',
                        'current' => isset($new[$index]) ? self::shown($new[$index]) : 'nothing'];
                }
            }

            return;
        }
        $same = match (true) {
            is_int($old) && is_float($new) => self::sameNumber($old, $new),
            is_float($old) && is_int($new) => self::sameNumber($new, $old),
            is_float($old) && is_float($new) => $old == $new,
            default => $kind === $otherKind && $old === $new,
        };
        if (!$same) {
            $found[] = ['path' => $path, 'recorded' => self::shown($recorded), 'current' => self::shown($current)];
        }
    }

    /** @return array{string, mixed} the kind of a decoded Avro Value, and its content */
    private static function branch(mixed $datum): array
    {
        $value = is_array($datum) ? $datum['value'] ?? null : null;

        return is_array($value) ? [(string) array_key_first($value), reset($value)] : ['null', null];
    }

    /** @return array<array-key, mixed> */
    private static function fields(mixed $entries): array
    {
        return $entries instanceof AvroMapValue ? array_column($entries->pairs, 1, 0) : (array) $entries;
    }

    /** An integer above 2^53 can differ from the nearest float, so a cast to float isn't enough. */
    private static function sameNumber(int $integer, float $float): bool
    {
        return $float >= -9.2233720368547758E18 && $float < 9.2233720368547758E18
            && floor($float) === $float && (int) $float === $integer;
    }

    private static function step(string $name): string
    {
        return preg_match('/\A[A-Za-z_][A-Za-z0-9_]*\z/', $name) === 1
            ? ".{$name}"
            : '['.json_encode($name, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR).']';
    }

    private static function shown(mixed $datum): string
    {
        $text = (string) json_encode(self::readable($datum),
            JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_PRESERVE_ZERO_FRACTION);

        return mb_strlen($text) <= self::SHOWN_VALUE ? $text : mb_substr($text, 0, self::SHOWN_VALUE).'…';
    }

    private static function readable(mixed $datum): mixed
    {
        [$kind, $value] = self::branch($datum);

        return match ($kind) {
            'items' => array_map(self::readable(...), (array) $value),
            'entries' => (object) array_map(self::readable(...), self::fields($value)),
            'bytes' => (object) ['bytes' => bin2hex(is_string($value) ? $value : '')],
            default => $value,
        };
    }
}
