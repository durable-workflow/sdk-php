<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use InvalidArgumentException;

/**
 * @internal Refuses a value that no Server can accept, in the line where the workflow writes it. The Server would refuse
 * the whole task for it, or record it differently, so that the replay finds another step.
 */
final class StepValue
{
    /** What the Server removes at the ends of a text. */
    private const PADDING = '[\x00\x09-\x0D\x20\x{85}\x{A0}\x{AD}\x{34F}\x{61C}\x{115F}\x{1160}\x{1680}\x{17B4}\x{17B5}\x{180E}'
        .'\x{2000}-\x{200F}\x{2028}\x{2029}\x{202F}\x{205F}\x{2060}-\x{2065}\x{206A}-\x{206F}\x{2800}\x{3000}\x{3164}\x{FEFF}'
        .'\x{FFA0}\x{1D159}\x{1D173}-\x{1D17A}\x{E0020}]';

    /** A name that history has to show as the workflow writes it. */
    public static function name(string $name, string $what): string
    {
        return self::unpadded(self::notEmpty($name, $what), $what);
    }

    public static function notEmpty(string $text, string $what): string
    {
        if (preg_match('/\A'.self::PADDING.'*\z/u', $text) === 1) {
            throw new InvalidArgumentException(ucfirst($what).' must not be empty.');
        }

        return $text;
    }

    public static function unpadded(string $text, string $what): string
    {
        if (preg_match('/\A'.self::PADDING.'|'.self::PADDING.'\z/u', $text) === 1) {
            throw new InvalidArgumentException(ucfirst($what).' must not begin or end with a space. It is '
                .json_encode($text, JSON_UNESCAPED_SLASHES | JSON_PARTIAL_OUTPUT_ON_ERROR).'.');
        }

        return $text;
    }

    /** A number from the options of a step. Null isn't set. */
    public static function atLeast(int $minimum, mixed $value, string $what): ?int
    {
        if ($value === null || (is_int($value) && $value >= $minimum)) {
            return $value;
        }

        throw new InvalidArgumentException(ucfirst($what)." must be a whole number of at least {$minimum}. It is "
            .json_encode($value, JSON_UNESCAPED_SLASHES | JSON_PARTIAL_OUTPUT_ON_ERROR).'.');
    }
}
