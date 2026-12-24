<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use Throwable;

/**
 * @internal Which error of a claimed task ends a managed Worker (.github#881).
 *
 * An error that concerns one task fails or skips that task, and the Worker
 * polls again. Only an error about the Worker itself ends run(): refused
 * credentials (401, 403), a registration the Server no longer accepts, and a
 * refused protocol version.
 */
final class TaskFaults
{
    /**
     * A refused request can quote any text, and the Server blocks a run whose
     * failure text looks like a replay failure. This reason tells it to retry
     * the task instead, with its growing delay.
     */
    public const REFUSED = 'workflow_task_refused';

    /** The Server has a different result for the same activity attempt. */
    public const CONFLICT = 'conflicting_completion';

    private const REGISTRATION_REASONS = ['stale_worker_registration', 'worker_registration_fenced',
        'worker_registration_superseded', 'worker_registration_lost_authority', 'worker_not_registered', 'worker_not_found', 'lease_credential_mismatch'];
    private const PROTOCOL_REASONS = ['unsupported_protocol_version', 'missing_protocol_version'];
    /** Runs whose last task could not be settled. Beyond this many, the oldest is forgotten. */
    private const TRACKED_RUNS = 256;

    /** @var array<string, int> unsettled tasks in a row, by run */
    private array $unsettled = [];

    public static function stopsWorker(Throwable $error): bool
    {
        for ($cause = $error; $cause !== null; $cause = $cause->getPrevious()) {
            [$status, $reason] = match (true) {
                $cause instanceof ServerException => [$cause->status, $cause->reason],
                $cause instanceof TransportException => [$cause->status, $cause->response['reason'] ?? null],
                default => [null, null],
            };
            if (in_array($status, [401, 403], true) || in_array($reason, self::REGISTRATION_REASONS, true)
                || in_array($reason, self::PROTOCOL_REASONS, true)) {
                return true;
            }
        }

        return false;
    }

    /** Another process has registered this worker's ID. */
    public static function workerIdTaken(Throwable $error): bool
    {
        for ($cause = $error; $cause !== null; $cause = $cause->getPrevious()) {
            if ($cause instanceof ServerException && $cause->status === 409 && $cause->reason === 'lease_credential_mismatch') {
                return true;
            }
        }

        return false;
    }

    /**
     * The Server already has an outcome for this activity attempt.
     *
     * @phpstan-assert-if-true ServerException $error
     */
    public static function attemptSettled(Throwable $error): bool
    {
        return $error instanceof ServerException && $error->status === 409
            && in_array($error->reason, [self::CONFLICT, 'stale_attempt'], true);
    }

    /** What the Server refused and why, for a log line and the task's failure. */
    public static function describe(ServerException $refusal): string
    {
        $text = sprintf('The Server refused the task (HTTP %d%s): %s', $refusal->status,
            $refusal->reason === null || $refusal->reason === '' ? '' : ' '.$refusal->reason, $refusal->getMessage());
        $errors = $refusal->details['errors'] ?? null;
        foreach (is_array($errors) ? array_slice($errors, 0, 5) : [] as $field => $messages) {
            $message = is_array($messages) ? reset($messages) : $messages;
            if (is_string($message)) {
                $text .= " {$field}: {$message}";
            }
        }

        return $text;
    }

    /** Count another unsettled task of this run and return how many there were in a row. */
    public function unsettled(string $run): int
    {
        $count = ($this->unsettled[$run] ?? 0) + 1;
        unset($this->unsettled[$run]);
        $this->unsettled[$run] = $count;
        if (count($this->unsettled) > self::TRACKED_RUNS) {
            unset($this->unsettled[array_key_first($this->unsettled)]);
        }

        return $count;
    }

    public function settled(string $run): void
    {
        unset($this->unsettled[$run]);
    }
}
