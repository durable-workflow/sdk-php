<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\RequestBudget;
use Throwable;

/**
 * @internal The worker sessions that a worker holds. It renews each lease at half its length while a workflow that has used
 * the session is open, also between the session's activities. A request without an answer is repeated. Only the Server says that
 * a session is over.
 *
 * @phpstan-type Held array{lease: int, due: float, ends: float, workflows: array<string, array{string, string}>}
 */
final class HeldWorkerSessions
{
    private const RETRY_SECONDS = 1.0;
    private const REQUEST_SECONDS = 2;

    /** @var array<string, Held> with the task and the attempt of each workflow's latest activity in the session, by workflow ID */
    private array $held = [];

    /**
     * @param Closure(): float $clock
     * @param Closure(string, Throwable): void $lost
     */
    public function __construct(private readonly Closure $clock, private readonly Closure $lost)
    {
    }

    /**
     * With a task, the Server has just renewed the lease. That doesn't move the end of the TTL. Without one, the application
     * renews the session itself.
     * @param array<string, mixed> $task
     */
    public function hold(WorkerSessionOptions $options, array $task = []): void
    {
        $now = ($this->clock)();
        $before = $this->held[$options->sessionId] ?? ['ends' => $now + $options->ttlSeconds, 'workflows' => []];
        $attempt = $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null;
        if (is_string($task['workflow_id'] ?? null) && is_string($task['task_id'] ?? null) && is_string($attempt)) {
            unset($before['workflows'][$task['workflow_id']]); // The latest one goes to the end.
            $before['workflows'][$task['workflow_id']] = [$task['task_id'], $attempt];
        }
        $this->held[$options->sessionId] = ['lease' => $options->leaseSeconds, 'ends' => $before['ends'], 'workflows' => $before['workflows'],
            'due' => $before['workflows'] === [] ? $before['ends'] : $now + self::period($options->leaseSeconds)];
    }

    /** @return list<string> */
    public function ids(): array
    {
        return array_map(strval(...), array_keys($this->held));
    }

    public function clear(): void
    {
        $this->held = [];
    }

    /** Seconds until the next renewal. */
    public function dueIn(): float
    {
        return $this->held === [] ? INF : min(array_column($this->held, 'due')) - ($this->clock)();
    }

    /**
     * For another process, whose clock can count from another point. The running activity renews its own session. The message
     * has to stay small: the first 50 sessions that are due, each with its latest workflows. One open workflow is enough to keep it.
     * @return array<string, Held>
     */
    public function export(?string $running = null): array
    {
        $held = self::shifted(array_diff_key($this->held, [(string) $running => true]), -($this->clock)());
        uasort($held, static fn (array $a, array $b): int => $a['due'] <=> $b['due']);

        return array_map(static fn (array $one): array => ['workflows' => array_slice($one['workflows'], -3, null, true)] + $one, array_slice($held, 0, 50, true));
    }

    /** @param array<string, Held> $held */
    public function import(array $held): void
    {
        $this->held = self::shifted($held, ($this->clock)());
    }

    /** Never throws: a session that can't be renewed is no reason to stop other work. */
    public function renewDue(Client $client, string $workerId, ?RequestBudget $budget = null): void
    {
        foreach ($this->held as $id => $one) {
            $now = ($this->clock)();
            if ($now >= $one['ends']) {
                unset($this->held[$id]);
            } elseif ($now >= $one['due'] && !$this->renew($client, $workerId, (string) $id, $budget)) {
                return; // The Server can't be reached. The others would only wait too.
            }
        }
    }

    /** @return bool whether the Server answered */
    private function renew(Client $client, string $workerId, string $id, ?RequestBudget $budget): bool
    {
        $now = ($this->clock)();
        $budget ??= $client->supportsBoundedWorkerRequests() ? new RequestBudget(self::REQUEST_SECONDS) : null;
        try {
            while (self::hasEnded($client, $workerId, end($this->held[$id]['workflows']), $budget)) {
                array_pop($this->held[$id]['workflows']);
                if ($this->held[$id]['workflows'] === []) {
                    unset($this->held[$id]);

                    return true;
                }
            }
            $client->renewWorkerSession($workerId, $id, $this->held[$id]['lease'], $budget);
            $this->held[$id]['due'] = $now + self::period($this->held[$id]['lease']);
        } catch (Throwable $error) {
            if (!$error instanceof ServerException || !in_array($error->status, [404, 409, 412], true)) {
                $this->held = array_map(static fn (array $one): array => ['due' => max($one['due'], $now + self::RETRY_SECONDS)] + $one, $this->held);

                return false;
            }
            unset($this->held[$id]);
            if (($error->details['session']['status'] ?? null) !== 'closed') {
                ($this->lost)($id, $error);
            }
        }

        return true;
    }

    /**
     * Whether the workflow of this activity has ended, or the Server doesn't know it any more. It hasn't if it continues as new, or if the
     * activity waits for its retry.
     * @param array{string, string} $activity
     */
    private static function hasEnded(Client $client, string $workerId, array $activity, ?RequestBudget $budget): bool
    {
        try {
            $status = $client->activityTaskStatus($activity[0], $activity[1], $workerId, $budget);
        } catch (ServerException $error) {
            if (!ActivityLeaseMaintainer::unknownActivity($error) && $error->status !== 409) {
                throw $error;
            }
            $status = $error->status === 404 ? ['run_closed_at' => ''] : $error->details;
        }

        return isset($status['run_closed_at']) && ($status['run_closed_reason'] ?? null) !== 'continued';
    }

    /** The Server cuts the end of a lease to whole seconds. */
    private static function period(int $lease): float
    {
        return max(0.25, ($lease - 1) / 2);
    }

    /**
     * @param array<string, Held> $held
     * @return array<string, Held>
     */
    private static function shifted(array $held, float $seconds): array
    {
        return array_map(static fn (array $one): array => ['due' => $one['due'] + $seconds, 'ends' => $one['ends'] + $seconds] + $one, $held);
    }
}
