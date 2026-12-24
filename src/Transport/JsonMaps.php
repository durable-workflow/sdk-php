<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Codec\AvroMapValue;
use stdClass;

/** @internal Heartbeat details travel as JSON. A map in them stays a map, also one that a PHP array would show as a list. */
final class JsonMaps
{
    /** What json_encode() writes as the same maps and lists. */
    public static function encodable(mixed $value): mixed
    {
        if ($value instanceof AvroMapValue) {
            return (object) array_map(self::encodable(...), $value->toArray());
        }

        return is_array($value) ? array_map(self::encodable(...), $value) : $value;
    }

    /** Decode JSON to arrays. A map that would look like a list becomes an {@see AvroMapValue}. */
    public static function decode(string $json): mixed
    {
        return self::read(json_decode($json, flags: JSON_THROW_ON_ERROR));
    }

    /**
     * Put the heartbeat details of an activity poll in again, as they were sent.
     *
     * @param array<array-key, mixed> $response the decoded response
     * @return array<array-key, mixed>
     */
    public static function withHeartbeatDetails(array $response, string $rawBody): array
    {
        if (!is_array($response['task'] ?? null) || !is_array($response['task']['last_heartbeat_details'] ?? null)) {
            return $response;
        }
        $body = json_decode($rawBody, flags: JSON_THROW_ON_ERROR);
        $task = ($body->body ?? $body)->task;
        // heartbeat() takes an array, so the details themselves stay one.
        $response['task']['last_heartbeat_details'] = array_map(self::read(...), (array) $task->last_heartbeat_details);

        return $response;
    }

    private static function read(mixed $value): mixed
    {
        if (!is_array($value) && !$value instanceof stdClass) {
            return $value;
        }
        $entries = array_map(self::read(...), (array) $value);
        if (is_array($value) || !array_is_list($entries)) {
            return $entries;
        }

        return AvroMapValue::fromPairs(array_map(static fn (int $key): array => [(string) $key, $entries[$key]], array_keys($entries)));
    }
}
