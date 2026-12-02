<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;

/** An optional binding for an activity's recorded result. */
enum ActivityResultKind: string
{
    case NullValue = 'null';
    case Boolean = 'boolean';
    case Long = 'long';
    case Double = 'double';
    case Text = 'string';
    case Binary = 'bytes';
    case ListValue = 'array';
    case Map = 'map';

    /** @internal */
    public static function forValue(mixed $value): ?self
    {
        return match (true) {
            $value === null => self::NullValue,
            is_bool($value) => self::Boolean,
            is_int($value) => self::Long,
            is_float($value) => self::Double,
            is_string($value) => self::Text,
            $value instanceof AvroBinaryValue => self::Binary,
            $value instanceof AvroMapValue => self::Map,
            is_array($value) => array_is_list($value) ? self::ListValue : self::Map,
            default => null,
        };
    }
}
