<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Transport\UniqueJson;
use JsonException;
use stdClass;
use UnexpectedValueException;

/** @internal Admission of signed or checksummed revision-1 offline histories. */
final class PortableReplayHistory
{
    private const SCHEMA = 'durable-workflow.portable.history-export';

    /**
     * @return array{events: list<array<string, mixed>>, input: list<mixed>, task: array<string, mixed>, queue: ?string}
     */
    public static function read(string $json, PayloadCodec $codec, ?string $signingKey): array
    {
        [$body, $decoded] = self::verifiedBody($json, $signingKey);
        $workflow = self::completeWorkflow($body);
        $events = self::historyEvents($body, $workflow, $decoded);
        $task = [
            'workflow_type' => self::requiredText($workflow->workflow_type ?? null),
            'workflow_id' => self::requiredText($workflow->instance_id ?? null),
            'run_id' => self::requiredText($workflow->run_id ?? null),
            'last_history_sequence' => count($events),
        ] + self::closedTurns($body, $decoded);

        return [
            // An export holds one run, so its events don't name their namespace. A history with scopes is checked for a
            // single one.
            'events' => array_map(static fn (array $event): array => $event + ['namespace' => 'export'], $events),
            'input' => self::input($body, $decoded, $codec),
            'task' => $task,
            'queue' => isset($workflow->queue) ? self::requiredText($workflow->queue) : null,
        ];
    }

    /**
     * Verify the four-member envelope, its revision and its outer integrity.
     * A signature is checked when a key is given; replay still requires the
     * key for a signed export.
     */
    public static function verifyEnvelope(string $json, ?string $signingKey): void
    {
        self::verifiedBody($json, $signingKey, requireKeyForSignature: false);
    }

    /** @return array{stdClass, array<string, mixed>} */
    private static function verifiedBody(string $json, ?string $signingKey, bool $requireKeyForSignature = true): array
    {
        try {
            // Preserve objects through verification, including empty objects
            // and maps whose keys are consecutive numbers.
            $envelope = UniqueJson::decode($json, false);
        } catch (JsonException $error) {
            throw new UnexpectedValueException('Invalid portable history JSON.', previous: $error);
        }
        if (!$envelope instanceof stdClass || count(get_object_vars($envelope)) !== 4
            || ($envelope->schema ?? null) !== self::SCHEMA || ($envelope->schema_version ?? null) !== 1
            || !($envelope->integrity ?? null) instanceof stdClass
            || !($envelope->replay_body ?? null) instanceof stdClass) {
            throw new UnexpectedValueException('Expected a revision-1 portable history export.');
        }

        $integrity = $envelope->integrity;
        unset($envelope->integrity);
        try {
            $canonical = self::canonical(self::ordered($envelope));
            if (hash('sha256', $canonical) !== ($integrity->checksum ?? null)) {
                $canonical = self::canonical(self::orderedArrays($envelope));
            }
        } catch (JsonException $error) {
            throw new UnexpectedValueException('Could not canonicalize portable history.', previous: $error);
        }
        self::verify($canonical, $integrity, $signingKey, $requireKeyForSignature);

        return [$envelope->replay_body, json_decode($canonical, true, 512, JSON_THROW_ON_ERROR)['replay_body']];
    }

    private static function completeWorkflow(stdClass $body): stdClass
    {
        $workflow = $body->workflow ?? null;
        $redaction = $body->redaction ?? null;
        if (!$workflow instanceof stdClass || ($body->history_complete ?? null) !== true
            || ($workflow->details_state ?? null) === 'pruned'
            || ($redaction !== null && (!$redaction instanceof stdClass
                || ($redaction->applied ?? false) !== false || ($redaction->paths ?? []) !== []))) {
            throw new UnexpectedValueException('Portable replay requires complete, unredacted history.');
        }
        foreach (['schema', 'schema_version', 'integrity', 'workflow_task_open_turn'] as $field) {
            if (property_exists($body, $field)) {
                throw new UnexpectedValueException('Portable replay requires an unframed body with closed turns.');
            }
        }

        return $workflow;
    }

    /**
     * @param array<string, mixed> $decoded
     * @return list<mixed>
     */
    private static function input(stdClass $body, array $decoded, PayloadCodec $codec): array
    {
        $payloads = $body->payloads ?? null;
        $arguments = $payloads instanceof stdClass ? ($payloads->arguments ?? null) : null;
        if (!$payloads instanceof stdClass || ($payloads->codec ?? null) !== 'avro' || $codec->name() !== 'avro'
            || !$arguments instanceof stdClass || ($arguments->available ?? null) !== true
            || !isset($arguments->data)) {
            throw new UnexpectedValueException('Portable replay requires recorded Avro arguments.');
        }
        $data = $decoded['payloads']['arguments']['data'];
        if (!is_string($data) && !is_array($data)) {
            throw new UnexpectedValueException('Portable replay has invalid Avro arguments.');
        }
        $input = $codec->decodeEnvelope($data);
        if (!is_array($input) || !array_is_list($input)) {
            throw new UnexpectedValueException('Portable replay requires a list of workflow arguments.');
        }

        return $input;
    }

    /**
     * @param array<string, mixed> $decoded
     * @return list<array<string, mixed>>
     */
    private static function historyEvents(stdClass $body, stdClass $workflow, array $decoded): array
    {
        $events = $body->history_events ?? null;
        if (!is_array($events) || $events === [] || ($workflow->last_history_sequence ?? null) !== count($events)) {
            throw new UnexpectedValueException('Portable replay requires a complete ordered event stream.');
        }
        foreach ($events as $index => $event) {
            if (!$event instanceof stdClass || ($event->sequence ?? null) !== $index + 1
                || !($event->payload ?? null) instanceof stdClass
                || property_exists($event, 'type') === property_exists($event, 'event_type')) {
                throw new UnexpectedValueException('Portable replay requires ordered event objects.');
            }
            $type = self::requiredText($event->type ?? $event->event_type ?? null);
            if (in_array($type, ['ActivityFailed', 'ActivityRetryScheduled'], true)) {
                $exception = $event->payload->exception ?? null;
                if ($exception instanceof stdClass && property_exists($exception, 'causes') && !is_array($exception->causes)) {
                    throw new UnexpectedValueException('Invalid recorded activity failure causes.');
                }
                ActivityFailureCause::fromRecordedException($decoded['history_events'][$index]['payload']['exception'] ?? null);
            }
        }

        return $decoded['history_events'];
    }

    /**
     * @param array<string, mixed> $decoded
     * @return array<string, mixed>
     */
    private static function closedTurns(stdClass $body, array $decoded): array
    {
        if (!property_exists($body, 'workflow_task_turns') && !property_exists($body, 'workflow_task_turn_inputs')) {
            return [];
        }

        if (!is_array($body->workflow_task_turns ?? null) || !is_array($body->workflow_task_turn_inputs ?? null)) {
            throw new UnexpectedValueException('Portable tracked replay requires turn and input streams.');
        }
        foreach ($body->workflow_task_turns as $turn) {
            if (!$turn instanceof stdClass || !is_int($turn->history_end_sequence ?? null)) {
                throw new UnexpectedValueException('Portable tracked replay requires closed turns.');
            }
        }

        return [
            'workflow_task_turns' => $decoded['workflow_task_turns'],
            'workflow_task_turn_inputs' => $decoded['workflow_task_turn_inputs'],
        ];
    }

    private static function verify(string $canonical, stdClass $integrity, ?string $key, bool $requireKeyForSignature = true): void
    {
        $checksum = $integrity->checksum ?? null;
        if (($integrity->canonicalization ?? null) !== 'json-recursive-ksort-v1'
            || ($integrity->checksum_algorithm ?? null) !== 'sha256'
            || !is_string($checksum) || !hash_equals(hash('sha256', $canonical), $checksum)) {
            throw new UnexpectedValueException('Portable history checksum verification failed.');
        }
        if (isset($integrity->key_id)) {
            self::requiredText($integrity->key_id);
        }
        $algorithm = $integrity->signature_algorithm ?? null;
        $signature = $integrity->signature ?? null;
        if ($key === null && (($algorithm === null && $signature === null) || !$requireKeyForSignature)) {
            return;
        }
        if ($algorithm !== 'hmac-sha256' || !is_string($signature) || $key === null || $key === ''
            || !hash_equals(hash_hmac('sha256', $canonical, $key), $signature)) {
            throw new UnexpectedValueException('Portable history signature verification failed.');
        }
    }

    private static function requiredText(mixed $value): string
    {
        if (!is_string($value) || trim($value) === '') {
            throw new UnexpectedValueException('Portable history is missing required text metadata.');
        }

        return $value;
    }

    private static function canonical(mixed $value): string
    {
        return json_encode($value, JSON_UNESCAPED_SLASHES | JSON_PRESERVE_ZERO_FRACTION | JSON_THROW_ON_ERROR);
    }

    /**
     * What Servers 3.0 to 3.76.0 compute the checksum over, wrongly: an empty map is a list there, and so is a map
     * with the keys "0", "1" and so on, although the file shows maps.
     *
     * Delete this in the first release after the one for Server 3.77.0. Then no supported Server writes such files.
     */
    private static function orderedArrays(mixed $value): mixed
    {
        $value = $value instanceof stdClass ? get_object_vars($value) : $value;
        if (!is_array($value)) {
            return $value;
        }
        if (!array_is_list($value)) {
            ksort($value, SORT_STRING);
        }

        return array_map(self::orderedArrays(...), $value);
    }

    private static function ordered(mixed $value): mixed
    {
        if ($value instanceof stdClass) {
            $fields = get_object_vars($value);
            ksort($fields, SORT_STRING);

            return (object) array_map(self::ordered(...), $fields);
        }

        return is_array($value) ? array_map(self::ordered(...), $value) : $value;
    }
}
