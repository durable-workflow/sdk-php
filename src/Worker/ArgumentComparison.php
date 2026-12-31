<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\AvroBinaryValue;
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
        self::compare(AvroPayloadCodec::read($recorded, PHP_INT_MAX), AvroPayloadCodec::read($current, PHP_INT_MAX), '', $found);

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
            static fn (array $found): string => '  '.($found['path'] === '' ? '' : "{$found['path']}: ")."{$found['recorded']} -> {$found['current']}",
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
        $kind = self::kind($recorded);
        if ($kind === 'entries' && self::kind($current) === 'entries') {
            $old = self::fields($recorded);
            $new = self::fields($current);
            $names = array_map(strval(...), array_keys($old + $new));
            sort($names, SORT_STRING);
            foreach ($names as $name) {
                self::compare($old[$name] ?? null, $new[$name] ?? null, $path.self::step($name), $found);
            }

            return;
        }
        if ($kind === 'items' && self::kind($current) === 'items') {
            $old = (array) $recorded;
            $new = (array) $current;
            for ($index = 0, $count = max(count($old), count($new)); $index < $count; ++$index) {
                $here = "{$path}[{$index}]";
                if ($index < count($old) && $index < count($new)) {
                    self::compare($old[$index], $new[$index], $here, $found);
                } else {
                    $found[] = ['path' => $here,
                        'recorded' => $index < count($old) ? self::shown($old[$index]) : 'nothing',
                        'current' => $index < count($new) ? self::shown($new[$index]) : 'nothing'];
                }
            }

            return;
        }
        $same = match (true) {
            is_int($recorded) && is_float($current) => self::sameNumber($recorded, $current),
            is_float($recorded) && is_int($current) => self::sameNumber($current, $recorded),
            is_float($recorded) && is_float($current) => $recorded == $current,
            $recorded instanceof AvroBinaryValue && $current instanceof AvroBinaryValue => $recorded->bytes === $current->bytes,
            default => $recorded === $current,
        };
        if (!$same) {
            $found[] = ['path' => $path, 'recorded' => self::shown($recorded), 'current' => self::shown($current)];
        }
    }

    /** Whether a value is a list ('items'), a map ('entries') or neither. */
    private static function kind(mixed $value): string
    {
        return match (true) {
            $value instanceof AvroMapValue => 'entries',
            is_array($value) => array_is_list($value) ? 'items' : 'entries',
            default => 'neither',
        };
    }

    /** @return array<array-key, mixed> */
    private static function fields(mixed $entries): array
    {
        return $entries instanceof AvroMapValue ? $entries->toArray() : (array) $entries;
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

    private static function shown(mixed $value): string
    {
        $text = (string) json_encode(self::readable($value),
            JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_PRESERVE_ZERO_FRACTION);

        return mb_strlen($text) <= self::SHOWN_VALUE ? $text : mb_substr($text, 0, self::SHOWN_VALUE).'…';
    }

    private static function readable(mixed $value): mixed
    {
        return match (true) {
            $value instanceof AvroBinaryValue => (object) ['bytes' => bin2hex($value->bytes)],
            self::kind($value) === 'items' => array_map(self::readable(...), (array) $value),
            self::kind($value) === 'entries' => (object) array_map(self::readable(...), self::fields($value)),
            default => $value,
        };
    }
}
