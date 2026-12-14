<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DateTimeZone;
use DurableWorkflow\Exception\ServerException;

/**
 * @internal Native's optional split between reserving and starting an activity
 * (`activity_delivery_release_v1`).
 *
 * A registration that lists the flag, and whose receipt advertises version 1,
 * gets ordinary activity polls as provisional reservations marked
 * `admission_required: true`. The worker admits a reservation before invoking
 * the activity, or releases it while draining. Until then heartbeats, lease
 * renewal and outcomes cannot act on it, and an abandoned reservation returns
 * to its queue when its provisional lease expires, without a retry.
 */
final class ActivityDelivery
{
    public const CAPABILITY = 'activity_delivery_release_v1';

    private function __construct()
    {
    }

    /** Whether worker `server_capabilities` advertise exactly `{"supported": true, "version": 1}`. */
    public static function advertised(mixed $serverCapabilities): bool
    {
        $descriptor = is_array($serverCapabilities) ? ($serverCapabilities[self::CAPABILITY] ?? null) : null;

        return is_array($descriptor) && ($descriptor['supported'] ?? null) === true
            && ($descriptor['version'] ?? null) === 1;
    }

    /**
     * The registration token of an incarnation that acknowledged provisional
     * delivery, or null when the receipt does not advertise it.
     *
     * @param array<array-key, mixed> $receipt
     * @throws ServerException when the receipt advertises it but does not belong to this registration
     */
    public static function confirmedToken(array $receipt, string $workerId, string $namespace, string $queue): ?string
    {
        if (!self::advertised($receipt['server_capabilities'] ?? null)) {
            return null;
        }
        $token = $receipt['registration_token'] ?? null;
        if (($receipt['registered'] ?? null) !== true || ($receipt['worker_id'] ?? null) !== $workerId
            || ($receipt['namespace'] ?? null) !== $namespace || ($receipt['task_queue'] ?? null) !== $queue
            || !is_string($token) || preg_match('/\A[a-f0-9]{32}\z/', $token) !== 1) {
            throw new ServerException('The activity delivery registration receipt is invalid.', 200,
                'invalid_activity_delivery_registration');
        }

        return $token;
    }

    /** @param array<array-key, mixed> $task */
    public static function required(array $task): bool
    {
        return ($task['admission_required'] ?? null) === true;
    }

    /**
     * The reservation's fence: task, attempt ID, lease owner and proposed attempt number.
     *
     * @param array<array-key, mixed> $task
     * @return array{string, string, string, int}
     */
    public static function fence(array $task, string $workerId): array
    {
        $text = static fn (string $key): ?string => is_string($task[$key] ?? null) && $task[$key] !== '' ? $task[$key] : null;
        $taskId = $text('task_id');
        $attemptId = $text('activity_attempt_id');
        $owner = $text('lease_owner');
        $attempt = $task['attempt_number'] ?? null;
        if ($taskId === null || $attemptId === null || $owner !== $workerId || !is_int($attempt) || $attempt < 1) {
            throw new ServerException('The provisional activity delivery is invalid.', 200, 'invalid_provisional_activity_delivery');
        }

        return [$taskId, $attemptId, $owner, $attempt];
    }

    /**
     * Whether an admit or release receipt answers this exact reservation.
     *
     * @param array<array-key, mixed> $receipt
     */
    public static function answers(array $receipt, string $outcome, string $taskId, string $attemptId, string $owner): bool
    {
        return ($receipt['outcome'] ?? null) === $outcome && ($receipt['task_id'] ?? null) === $taskId
            && ($receipt['activity_attempt_id'] ?? null) === $attemptId && ($receipt['lease_owner'] ?? null) === $owner;
    }

    /**
     * Whether an admission grant confirms the proposed attempt with a lease and deadlines.
     *
     * @param array<array-key, mixed> $receipt
     */
    public static function validGrant(array $receipt, int $attempt): bool
    {
        if (($receipt['attempt_number'] ?? null) !== $attempt || !is_array($receipt['deadlines'] ?? null)) {
            return false;
        }
        try {
            ActivityLeaseAuthority::timestamp($receipt['lease_expires_at'] ?? null);
        } catch (\UnexpectedValueException) {
            return false;
        }

        return true;
    }

    /**
     * Local monotonic seconds at which the provisional lease ends: the poll
     * was sent at $requested, before the Server stamped `server_time`, so this
     * is never later than the Server's expiry. Null when either time is invalid.
     */
    public static function reservationDeadline(mixed $serverTime, mixed $leaseExpiresAt, float $requested): ?float
    {
        try {
            $lease = ActivityLeaseAuthority::timestamp($leaseExpiresAt) - ActivityLeaseAuthority::timestamp($serverTime);
        } catch (\UnexpectedValueException) {
            return null;
        }

        return $lease > 0 && $lease <= 86400 ? $requested + $lease : null;
    }

    /**
     * A Server time no earlier than admission, rounded up to the claim's six
     * digits: the poll's `server_time` (stamped after the poll was sent at
     * $requested) advanced by the local time until the admission receipt
     * arrived at $arrived. Admission starts a fresh heartbeat interval, so
     * activity lease maintenance is anchored here rather than at the poll.
     */
    public static function admittedBy(mixed $pollServerTime, float $requested, float $arrived): ?string
    {
        try {
            ActivityLeaseAuthority::timestamp($pollServerTime);
        } catch (\UnexpectedValueException) {
            return null;
        }
        /** @var string $pollServerTime */
        $polled = DateTimeImmutable::createFromFormat('!Y-m-d\TH:i:s.u\Z', $pollServerTime, new DateTimeZone('UTC'));
        if ($polled === false || $arrived < $requested) {
            return null;
        }
        $micros = (int) $polled->format('U') * 1_000_000 + (int) $polled->format('u')
            + (int) ceil(round(($arrived - $requested) * 1e6, 3)) + 1;
        $bound = DateTimeImmutable::createFromFormat('U.u',
            sprintf('%d.%06d', intdiv($micros, 1_000_000), $micros % 1_000_000), new DateTimeZone('UTC'));

        return $bound === false ? null : $bound->format('Y-m-d\TH:i:s.u\Z');
    }
}
