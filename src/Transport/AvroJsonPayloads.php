<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Codec\AvroJsonCodec;
use DurableWorkflow\Codec\AvroJsonException;
use DurableWorkflow\Worker\ActivityDelivery;
use Throwable;

/**
 * @internal Avro JSON payloads at the Client's HTTP boundary (server#1598).
 *
 * A Client built with `avroJson: true` sends an inline binary payload as Avro
 * JSON only on a route whose Server switch is advertised, and only in the
 * members that route admits. Every other payload stays binary. Every answer is
 * normalized back to binary before other SDK code reads it, so replay,
 * history and the payload decoders see binary Avro only.
 *
 * A worker asks for Avro JSON workflow-task responses only under
 * `avro_json_workflow_task_responses_v2` (server#1794), which promises that
 * maps arrive in their stored order. The normalizer writes each map's entries
 * in the order the members arrived, so the result is the stored frame and the
 * worker sees what a binary worker sees for the same history. The v1 flag is
 * never listed: a Server that advertises only v1 (Native 3.56.0 or older)
 * stored Avro JSON input with its maps in UTF-8 key order.
 *
 * Likewise a worker with activities asks for Avro JSON activity arguments only
 * under `avro_json_activity_arguments_v2`, and only together with provisional
 * delivery (`activity_delivery_release_v1`), the only deliveries that carry
 * them. The confirmed registration's token goes on its ordinary activity polls.
 *
 * The route table follows the Server contract `avro-json-ingress.md`. Each
 * route converts only its listed members, under its own discovery member:
 *
 * - keyed current-run signal: `input` (`avro_json_signal_input_v1`);
 * - keyed selected-run signal: `input` (`avro_json_selected_run_signal_input_v1`);
 * - signal-with-start: `signal_input` only (`avro_json_signal_with_start_input_v1`);
 * - keyed update, either route: `input` (`avro_json_update_input_v1`);
 * - message-stream append: `input` (`avro_json_message_stream_input_v1`);
 * - activity complete, fail and heartbeat: `result`, `failure.details` and
 *   `details` (`avro_json_activity_worker_input_v1`);
 * - workflow-task complete and checkpoint, activity continuation and query
 *   completion: each command's payload members and `result_envelope`
 *   (`avro_json_workflow_worker_input_v1`).
 *
 * Two kinds of member stay binary although the Server admits them, because
 * workflow code already holds their value before the Server stores it: the
 * `result` of `record_side_effect` and `record_local_activity`, and the
 * continuation `result` the worker replayed speculatively. PHP arrays keep key
 * order. Native 3.56.0 and older store an Avro JSON payload with its map
 * entries in UTF-8 key order, and the ingress discovery members do not say
 * whether the answering Server still does, so a later replay could see
 * another order than the first run. Binary is stored as sent on every Server.
 *
 * Start input, query arguments, run-scoped stream items and schedules have no
 * Server gate and always stay binary.
 */
final class AvroJsonPayloads
{
    public const SIGNAL_INPUT = 'avro_json_signal_input_v1';
    public const SELECTED_RUN_SIGNAL_INPUT = 'avro_json_selected_run_signal_input_v1';
    public const SIGNAL_WITH_START_INPUT = 'avro_json_signal_with_start_input_v1';
    public const UPDATE_INPUT = 'avro_json_update_input_v1';
    public const MESSAGE_STREAM_INPUT = 'avro_json_message_stream_input_v1';
    public const ACTIVITY_WORKER_INPUT = 'avro_json_activity_worker_input_v1';
    public const WORKFLOW_WORKER_INPUT = 'avro_json_workflow_worker_input_v1';
    /** W2 with maps in stored order (server#1794): the only response flag a worker lists. */
    public const WORKFLOW_TASK_RESPONSES = 'avro_json_workflow_task_responses_v2';
    public const WORKFLOW_TASK_RESPONSES_VERSION = 2;
    /** W2 as Native 3.55.0 to 3.56.0 advertise it; never listed, because those Servers sort Avro JSON input. */
    public const WORKFLOW_TASK_RESPONSES_V1 = 'avro_json_workflow_task_responses_v1';
    /**
     * Avro JSON arguments on provisional activity polls, with maps in stored
     * order (server#1794): the only arguments flag a worker lists. It needs
     * provisional delivery (`activity_delivery_release_v1`).
     */
    public const ACTIVITY_ARGUMENTS = 'avro_json_activity_arguments_v2';
    public const ACTIVITY_ARGUMENTS_VERSION = 2;
    /** The same projection as Native 3.43.0 to 3.56.0 advertise it; never listed, for the reason W2 v1 is not. */
    public const ACTIVITY_ARGUMENTS_V1 = 'avro_json_activity_arguments_v1';

    /** The Server's default DW_MAX_PAYLOAD_BYTES, used until discovery names one. */
    public const DEFAULT_PAYLOAD_LIMIT = 2 * 1024 * 1024;

    /** Payload members of each workflow command type (workflow-worker admission v1). */
    public const COMMAND_PAYLOAD_MEMBERS = [
        'complete_workflow' => ['result'],
        'schedule_activity' => ['arguments'],
        'start_child_workflow' => ['arguments'],
        'continue_as_new' => ['arguments'],
        'complete_update' => ['result'],
        'record_side_effect' => ['result'],
        'record_local_activity' => ['arguments', 'result'],
        'start_service_operation' => ['request_payload'],
        'upsert_memo' => ['entries'],
        'signal_external_workflow' => ['arguments'],
    ];

    /** Admitted members whose value workflow code reads back before the Server stores it; kept binary. */
    private const READ_BACK_MEMBERS = [
        'record_side_effect' => ['result'],
        'record_local_activity' => ['result'],
    ];

    private const SEGMENT = '[^/]+';
    private const ROUTES = [
        '~\A/workflows/'.self::SEGMENT.'/signal/'.self::SEGMENT.'\z~' => [self::SIGNAL_INPUT, 'request_id', [['input']]],
        '~\A/workflows/'.self::SEGMENT.'/runs/'.self::SEGMENT.'/signal/'.self::SEGMENT.'\z~'
            => [self::SELECTED_RUN_SIGNAL_INPUT, 'request_id', [['input']]],
        '~\A/workflows/'.self::SEGMENT.'/signal-with-start/'.self::SEGMENT.'\z~'
            => [self::SIGNAL_WITH_START_INPUT, 'request_id', [['signal_input']]],
        '~\A/workflows/'.self::SEGMENT.'(?:/runs/'.self::SEGMENT.')?/update/'.self::SEGMENT.'\z~'
            => [self::UPDATE_INPUT, 'request_id', [['input']]],
        '~\A/workflows/'.self::SEGMENT.'/message-streams/'.self::SEGMENT.'/messages\z~'
            => [self::MESSAGE_STREAM_INPUT, 'message_id', [['input']]],
        '~\A/worker/activity-tasks/'.self::SEGMENT.'/complete\z~' => [self::ACTIVITY_WORKER_INPUT, null, [['result']]],
        '~\A/worker/activity-tasks/'.self::SEGMENT.'/fail\z~' => [self::ACTIVITY_WORKER_INPUT, null, [['failure', 'details']]],
        '~\A/worker/activity-tasks/'.self::SEGMENT.'/heartbeat\z~' => [self::ACTIVITY_WORKER_INPUT, null, [['details']]],
    ];
    private const WORKFLOW_COMMANDS = '~\A/worker/workflow-tasks/[^/]+/(?:complete|cancellation-scopes/checkpoint)\z~';
    private const CONTINUATION = '~\A/worker/activity-tasks/[^/]+/continuation/complete\z~';
    private const QUERY_COMPLETE = '~\A/worker/query-tasks/[^/]+/complete\z~';

    /** Requests that carry the Avro JSON registration's token (W2): polls and offers, and lease requests whose answer can carry a workflow task or history. */
    private const RESPONSE_POLLS = '~\A/worker/(?:workflow|query|update-validation)-tasks/(?:poll|offers)\z~';
    /** The poll that carries the Avro JSON arguments registration's token. */
    private const ARGUMENT_POLL = '/worker/activity-tasks/poll';
    private const RESPONSE_LEASE_REQUESTS = '~\A/worker/(?:workflow-tasks/[^/]+/(?:history|complete)'
        .'|activity-tasks/[^/]+/(?:complete|continuation/(?:complete|history)))\z~';

    private function __construct()
    {
    }

    /**
     * The Avro JSON route for a request: its discovery member and payload slots, or null to stay binary.
     *
     * @param array<string, mixed>|null $body
     * @return array{0: string, 1: list<list<int|string>>}|null
     */
    public static function route(string $method, string $path, ?array $body): ?array
    {
        if (strtoupper($method) !== 'POST' || $body === null) {
            return null;
        }
        foreach (self::ROUTES as $pattern => [$member, $key, $slots]) {
            if (preg_match($pattern, $path) === 1) {
                if ($key !== null && (!is_string($body[$key] ?? null) || $body[$key] === '')) {
                    return null;
                }

                return [$member, $slots];
            }
        }
        if (preg_match(self::WORKFLOW_COMMANDS, $path) === 1) {
            return [self::WORKFLOW_WORKER_INPUT, self::commandSlots($body['commands'] ?? null, ['commands'])];
        }
        if (preg_match(self::CONTINUATION, $path) === 1) {
            $continuation = $body['continuation'] ?? null;

            // The continuation `result` stays binary: its speculative replay already read the SDK's own bytes.
            return [self::WORKFLOW_WORKER_INPUT,
                self::commandSlots(is_array($continuation) ? ($continuation['commands'] ?? null) : null, ['continuation', 'commands'])];
        }
        if (preg_match(self::QUERY_COMPLETE, $path) === 1) {
            return [self::WORKFLOW_WORKER_INPUT, [['result_envelope']]];
        }

        return null;
    }

    /**
     * @param list<int|string> $prefix
     * @return list<list<int|string>>
     */
    private static function commandSlots(mixed $commands, array $prefix): array
    {
        if (!is_array($commands) || !array_is_list($commands)) {
            return [];
        }
        $slots = [];
        foreach ($commands as $index => $command) {
            $type = is_array($command) ? ($command['type'] ?? null) : null;
            $members = is_string($type)
                ? array_diff(self::COMMAND_PAYLOAD_MEMBERS[$type] ?? [], self::READ_BACK_MEMBERS[$type] ?? []) : [];
            foreach ($members as $member) {
                $slots[] = [...$prefix, $index, $member];
            }
        }

        return $slots;
    }

    /** Whether a discovery member is exactly `{"supported": true, "version": $version}`. */
    public static function advertised(mixed $descriptor, int $version = 1): bool
    {
        return is_array($descriptor) && ($descriptor['supported'] ?? null) === true
            && ($descriptor['version'] ?? null) === $version;
    }

    /** @param array<string, mixed>|null $info */
    public static function ingressAdvertised(?array $info, string $member): bool
    {
        $capabilities = $info['capabilities'] ?? null;

        return is_array($capabilities) && self::advertised($capabilities[$member] ?? null);
    }

    /**
     * Whether worker `server_capabilities` advertise Avro JSON workflow-task
     * responses in stored map order: `avro_json_workflow_task_responses_v2`
     * with version 2. The v1 member alone does not count.
     */
    public static function responsesAdvertised(mixed $serverCapabilities): bool
    {
        return is_array($serverCapabilities) && self::advertised(
            $serverCapabilities[self::WORKFLOW_TASK_RESPONSES] ?? null, self::WORKFLOW_TASK_RESPONSES_VERSION);
    }

    /** @param array<string, mixed>|null $info */
    public static function discoveryResponsesAdvertised(?array $info): bool
    {
        $protocol = $info['worker_protocol'] ?? null;

        return is_array($protocol) && self::responsesAdvertised($protocol['server_capabilities'] ?? null);
    }

    /**
     * Whether worker `server_capabilities` advertise Avro JSON activity
     * arguments in stored map order (`avro_json_activity_arguments_v2` with
     * version 2) together with provisional delivery, which the projection
     * applies to. The v1 member alone does not count.
     */
    public static function argumentsAdvertised(mixed $serverCapabilities): bool
    {
        return is_array($serverCapabilities)
            && self::advertised($serverCapabilities[self::ACTIVITY_ARGUMENTS] ?? null, self::ACTIVITY_ARGUMENTS_VERSION)
            && ActivityDelivery::advertised($serverCapabilities);
    }

    /** @param array<string, mixed>|null $info */
    public static function discoveryArgumentsAdvertised(?array $info): bool
    {
        $protocol = $info['worker_protocol'] ?? null;

        return is_array($protocol) && self::argumentsAdvertised($protocol['server_capabilities'] ?? null);
    }

    /**
     * The advertised `limits.max_payload_bytes`, else the Server default.
     *
     * @param array<string, mixed>|null $info
     */
    public static function payloadLimit(?array $info): int
    {
        $limits = $info['limits'] ?? null;
        $limit = is_array($limits) ? ($limits['max_payload_bytes'] ?? null) : null;

        return is_int($limit) && $limit > 0 ? $limit : self::DEFAULT_PAYLOAD_LIMIT;
    }

    /**
     * Return a copy of `$body` with each convertible payload as Avro JSON, and how many converted.
     *
     * Only exact inline `{"codec": "avro", "blob": …}` envelopes that decode to
     * one plain Value within the Server's bounds are converted. Protected
     * frames, external references and bare strings keep their form. The
     * original `$body` is unchanged, for a binary resend.
     *
     * @param array<string, mixed> $body
     * @param list<list<int|string>> $slots
     * @return array{0: array<string, mixed>, 1: int}
     */
    public static function convert(array $body, array $slots, int $limit): array
    {
        $converted = 0;
        foreach ($slots as $slot) {
            $datum = self::datum(self::get($body, $slot), $limit);
            if ($datum === null) {
                continue;
            }
            /** @var array<string, mixed> $body */
            $body = self::replace($body, $slot, ['codec' => AvroJsonCodec::CODEC, 'value' => $datum]);
            ++$converted;
        }

        return [$body, $converted];
    }

    /**
     * Whether a converted request stays sendable where its binary form is.
     *
     * Avro JSON is larger than base64 for most values. A converted request may
     * grow past `$limit` only if its binary form was already that large.
     *
     * @param array<string, mixed> $binary
     * @param array<string, mixed> $converted
     */
    public static function fits(array $binary, array $converted, int $limit): bool
    {
        $size = JsonDocument::size($converted);

        return $size <= $limit || $size <= JsonDocument::size($binary);
    }

    /**
     * Whether any slot holds an inline binary envelope, so the request is worth a discovery read.
     *
     * @param array<string, mixed> $body
     * @param list<list<int|string>> $slots
     */
    public static function hasCandidate(array $body, array $slots): bool
    {
        foreach ($slots as $slot) {
            if (AvroJsonCodec::isBinaryEnvelope(self::get($body, $slot))) {
                return true;
            }
        }

        return false;
    }

    /** @return array{value: mixed}|null */
    private static function datum(mixed $envelope, int $limit): ?array
    {
        if (!AvroJsonCodec::isBinaryEnvelope($envelope)) {
            return null;
        }
        /** @var array{codec: string, blob: string} $envelope */
        try {
            $datum = AvroJsonCodec::blobToDatum($envelope['blob']);
            if (JsonDocument::size(['codec' => AvroJsonCodec::CODEC, 'value' => $datum]) > $limit) {
                return null;
            }
        } catch (Throwable) {
            // Protected, not one plain Value, non-finite, or over the Server's bounds.
            return null;
        }

        return $datum;
    }

    /** @param list<int|string> $slot */
    private static function get(mixed $value, array $slot): mixed
    {
        foreach ($slot as $step) {
            if (!is_array($value) || !array_key_exists($step, $value)) {
                return null;
            }
            $value = $value[$step];
        }

        return $value;
    }

    /**
     * @param array<array-key, mixed> $value
     * @param list<int|string> $slot
     * @return array<array-key, mixed>
     */
    private static function replace(array $value, array $slot, mixed $replacement): array
    {
        $head = array_shift($slot);
        $child = $value[$head] ?? null;
        $value[$head] = $slot === [] || !is_array($child) ? $replacement : self::replace($child, $slot, $replacement);

        return $value;
    }

    /**
     * Whether a refusal means the answering instance has the route's switch off.
     *
     * Native answers `422` with `reason: unsupported_payload_codec` on activity
     * and query-task routes, and a `validation_failed` whose message or errors
     * start with `unsupported_payload_codec` on control routes and workflow-task
     * completions. Either refusal wrote nothing, so a binary resend under the
     * same key or lease is the first write.
     */
    public static function refusedCodec(?int $status, mixed $details): bool
    {
        if ($status !== 422 || !is_array($details)) {
            return false;
        }
        $reason = $details['reason'] ?? null;
        if ($reason === 'unsupported_payload_codec') {
            return true;
        }
        if ($reason !== 'validation_failed') {
            return false;
        }
        $messages = [$details['message'] ?? null];
        foreach (['errors', 'validation_errors'] as $key) {
            $errors = $details[$key] ?? null;
            if (!is_array($errors)) {
                continue;
            }
            foreach ($errors as $value) {
                array_push($messages, ...(is_array($value) ? array_values($value) : [$value]));
            }
        }
        foreach ($messages as $message) {
            if (is_string($message) && str_starts_with($message, 'unsupported_payload_codec')) {
                return true;
            }
        }

        return false;
    }

    /**
     * Replace each Avro JSON envelope in an answer with binary.
     *
     * Each map's entries are written in the order its members arrived, not
     * sorted. Under v2 the Server projects maps in stored order, so the result
     * is the frame the Server stores (server#1794). Binary envelopes and every
     * other member are returned unchanged.
     *
     * @throws AvroJsonException for an Avro JSON payload that is not one valid Value
     */
    public static function normalize(mixed $value): mixed
    {
        if (!is_array($value)) {
            return $value;
        }
        if (($value['codec'] ?? null) === AvroJsonCodec::CODEC) {
            if (count($value) !== 2 || !array_key_exists('value', $value)) {
                throw new AvroJsonException('invalid_datum');
            }

            return ['codec' => AvroJsonCodec::BINARY_CODEC, 'blob' => AvroJsonCodec::datumToBlob($value['value'])];
        }
        foreach ($value as $key => $item) {
            if (is_array($item)) {
                $value[$key] = self::normalize($item);
            }
        }

        return $value;
    }

    /**
     * Attach the Avro JSON registration's token where the W2 contract lists it.
     *
     * The registration is named by the request's `worker_id`, else its
     * `lease_owner`. A request that already carries a token keeps it.
     *
     * @param array<string, mixed> $body
     * @param array<string, string> $tokens
     * @param array<string, string> $argumentTokens registrations confirmed for Avro JSON activity arguments,
     *        whose token goes only on that worker's ordinary activity polls
     * @return array<string, mixed>
     */
    public static function withRegistrationToken(string $method, string $path, array $body, array $tokens, array $argumentTokens = []): array
    {
        if (strtoupper($method) !== 'POST' || array_key_exists('registration_token', $body)) {
            return $body;
        }
        if ($path === self::ARGUMENT_POLL) {
            $owner = $body['worker_id'] ?? null;
            $token = is_string($owner) ? ($argumentTokens[$owner] ?? null) : null;
            if ($token !== null) {
                $body['registration_token'] = $token;
            }

            return $body;
        }
        if ($tokens === []
            || (preg_match(self::RESPONSE_POLLS, $path) !== 1 && preg_match(self::RESPONSE_LEASE_REQUESTS, $path) !== 1)) {
            return $body;
        }
        $owner = $body['worker_id'] ?? null;
        if (!is_string($owner)) {
            $owner = $body['lease_owner'] ?? null;
        }
        $token = is_string($owner) ? ($tokens[$owner] ?? null) : null;
        if ($token !== null) {
            $body['registration_token'] = $token;
        }

        return $body;
    }

    /**
     * The token of a registration the Server confirmed for Avro JSON workflow-task responses.
     *
     * The receipt must advertise the v2 descriptor with version 2 and, when it
     * echoes `capabilities`, list the v2 flag.
     *
     * @param array<array-key, mixed> $ack
     */
    public static function registrationToken(array $ack, string $workerId): ?string
    {
        if (($ack['worker_id'] ?? null) !== $workerId || ($ack['registered'] ?? null) !== true
            || !self::responsesAdvertised($ack['server_capabilities'] ?? null)) {
            return null;
        }
        $flags = $ack['capabilities'] ?? null;
        if (is_array($flags) && !in_array(self::WORKFLOW_TASK_RESPONSES, $flags, true)) {
            return null;
        }
        $token = $ack['registration_token'] ?? null;

        return is_string($token) && preg_match('/\A[a-f0-9]{32}\z/', $token) === 1 ? $token : null;
    }

    /**
     * The token of a registration the Server confirmed for Avro JSON activity
     * arguments: the receipt advertises the v2 descriptor with version 2 and
     * provisional delivery and, when it echoes `capabilities`, lists both flags.
     *
     * @param array<array-key, mixed> $ack
     */
    public static function argumentsRegistrationToken(array $ack, string $workerId): ?string
    {
        if (($ack['worker_id'] ?? null) !== $workerId || ($ack['registered'] ?? null) !== true
            || !self::argumentsAdvertised($ack['server_capabilities'] ?? null)) {
            return null;
        }
        $flags = $ack['capabilities'] ?? null;
        if (is_array($flags) && (!in_array(self::ACTIVITY_ARGUMENTS, $flags, true)
            || !in_array(ActivityDelivery::CAPABILITY, $flags, true))) {
            return null;
        }
        $token = $ack['registration_token'] ?? null;

        return is_string($token) && preg_match('/\A[a-f0-9]{32}\z/', $token) === 1 ? $token : null;
    }
}
