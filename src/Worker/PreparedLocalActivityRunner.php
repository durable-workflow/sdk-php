<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DateTimeImmutable;
use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\ActivityCodecError;
use DurableWorkflow\Exception\ActivityResultTooLarge;
use DurableWorkflow\Exception\InvalidLocalActivityReport;
use DurableWorkflow\Exception\LocalActivityTimedOut;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\RequestBudget;
use Throwable;

/** @internal Executes one durably admitted callback. Native owns retries and timeouts. */
final class PreparedLocalActivityRunner
{
    private const LIMITS = ['schedule_to_close' => 'schedule_to_close_deadline_at', 'heartbeat' => 'heartbeat_deadline_at',
        'start_to_close' => 'start_to_close_deadline_at'];

    /** Until when the worker holds its task. Before that, the function has to be stopped. */
    private float $authorityDeadline = INF;
    /** How long the Server's last answer gave it the task for. */
    private float $leaseSeconds = 5.0;
    /** @var array<string, array{?string, float}> The function's limits: the Server's time, and when it is here. */
    private array $limits = [];
    private float $nextControl;
    private bool $heartbeatSent = false;
    private CancellationContext|ScopedCancellationContext|null $stopRequest = null;
    private bool $stopAcknowledged = false;

    /**
     * @param array<string, mixed> $admission
     * @param Closure(): bool $shutdown
     * @param Closure(array<string, mixed>): void $observeCancellation
     * @param Closure(int, int): void $started
     * @param Closure(RequestBudget): void $keepAlive
     * @param Closure(string, Closure(): array<string, mixed>): array<string, mixed> $send Repeats a request during an outage.
     */
    public function __construct(
        private readonly Client $client,
        private readonly PreparedLocalActivityAttempt $attempt,
        array $admission,
        float $requestStartedAt,
        private readonly Closure $shutdown,
        private readonly Closure $observeCancellation,
        private readonly Closure $started,
        private readonly Closure $keepAlive,
        private readonly Closure $send,
    ) {
        $this->acceptDeadlines($admission, $requestStartedAt);
        $this->nextControl = hrtime(true) / 1e9 + 1;
    }

    /**
     * @param Closure(Closure(array<array-key, mixed>): mixed): mixed $callback
     * @param ?WorkflowLeaseHelper $lease Runs the callback in this process, while this helper renews the lease. Without it, the
     *     callback gets a process of its own.
     * @return array<string, mixed> The Server's receipt, never the callback's in-memory result.
     */
    public function execute(Closure $callback, ?WorkflowLeaseHelper $lease = null): array
    {
        try {
            $result = $lease !== null ? $this->runInThisProcess($callback, $lease)
                : (new CooperativeActivityExecutor($this->client->payloadCodec()))->execute(
                    $callback,
                    $this->heartbeat(...),
                    $this->assertMayGoOn(...), $this->ask(...), $this->started, $this->acknowledgeJoinedStop(...),
                );
        } catch (CooperativeCancellationObserved|ScopedActivityCancellationObserved $error) {
            // A cancellation check may fence an admitted attempt before any
            // fork. No application code ran, or the executor already joined it.
            $this->acknowledgeJoinedStop();
            throw $error;
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (LocalActivityTimedOut) {
            return $this->publish(['outcome' => 'timed_out']);
        } catch (ActivityExecutionFailure $error) {
            return $this->publishResult(null, $error);
        } catch (Throwable $error) {
            // Supervisor/transport failures cannot become application failures.
            throw new WorkflowClaimAborted('Prepared local execution lost trustworthy callback authority.', previous: $error);
        }

        return $this->publishResult($result, null);
    }

    /** @param Closure(Closure(array<array-key, mixed>): mixed): mixed $callback */
    private function runInThisProcess(Closure $callback, WorkflowLeaseHelper $lease): mixed
    {
        $this->assertMayGoOn();
        /** @var ?Throwable $lost */
        $lost = null;
        $lease->hold($this->attempt->taskId, $this->attempt->leaseOwner, $this->attempt->workflowTaskAttempt, $this->attempt->attemptId);
        try {
            return $callback(function (array $progress) use (&$lost): array {
                try {
                    $this->trustTheHelper();

                    return $this->heartbeat($progress);
                } catch (Throwable $error) {
                    $lost = $error;
                    throw $error instanceof CooperativeCancellationObserved || $error instanceof ScopedActivityCancellationObserved
                        ? new ActivityCancelled('The workflow requested local activity cancellation.', previous: $error) : $error;
                }
            });
        } catch (Throwable $error) {
            $failure = (new CooperativeActivityExecutor($this->client->payloadCodec()))->failureOf($error);
        } finally {
            $lease->release();
            $this->trustTheHelper();
            if ($lost !== null) {
                // Whatever the activity made of it: this attempt has ended.
                throw $lost;
            }
        }

        throw $failure;
    }

    /** The helper renewed the lease meanwhile, and only the Server knows until when. Its next answer says so. */
    private function trustTheHelper(): void
    {
        $this->authorityDeadline = max($this->authorityDeadline, hrtime(true) / 1e9 + $this->leaseSeconds);
    }

    /** @param array<array-key, mixed> $progress
     * @return array<string, mixed>
     */
    private function heartbeat(array $progress): array
    {
        $this->assertMayGoOn();
        $started = hrtime(true) / 1e9;
        $this->heartbeatSent = true;
        try {
            $reply = $this->operation('heartbeat', ['progress' => $progress === [] ? [] : ['details' => $progress]]);
        } catch (WorkflowClaimAborted $error) {
            $cause = $error->getPrevious();
            return ($cause instanceof ServerException ? ActivityContext::detailsRefused($cause, $progress) : null) ?? throw $error;
        } finally {
            $this->heartbeatSent = false;
        }
        $this->attempt->validateObservation($reply);
        $this->acceptControl($reply, $started);

        return $reply;
    }

    /** @return array<string, mixed> */
    private function publishResult(mixed $result, ?ActivityExecutionFailure $error): array
    {
        $value = null;
        try {
            $value = $error === null ? $this->client->payloadCodec()->envelope($result) : null;
        } catch (Throwable $encoding) {
            $error = new ActivityExecutionFailure(UnencodableStep::ofResult($encoding), InvalidLocalActivityReport::class, duringEncoding: true);
        }
        $why = $value === null ? null : $this->client->payloadLimits()?->inlineRefusal(strlen($value['blob']));
        if ($why !== null) {
            $tooLarge = new ActivityResultTooLarge($why);
            $error = new ActivityExecutionFailure($tooLarge->getMessage(), $tooLarge->failureType, nonRetryable: true);
        }
        if ($error === null) {
            $report = ['outcome' => 'completed', 'result' => $value, 'payload_codec' => $this->client->payloadCodec()->name()];
        } else {
            if ($error->storageAdmissionFailure) {
                throw new WorkflowClaimAborted('The prepared callback received a storage admission refusal.', previous: $error);
            }
            $invalid = $error->duringEncoding || $error->invalidReport || $error->cancelled || $error->timeoutKind !== null;
            $report = ['outcome' => 'failed', 'message' => $error->getMessage(),
                'exception_type' => match (true) {
                    $error->duringEncoding => ActivityCodecError::FAILURE_TYPE,
                    $invalid => InvalidLocalActivityReport::class,
                    default => $error->originalType,
                },
                'non_retryable' => $invalid || $error->nonRetryable];
        }

        return $this->publish($report);
    }

    /** @param array<string, mixed> $report
     * @return array<string, mixed>
     */
    private function publish(array $report): array
    {
        try {
            // Nothing is asked before: a result that is ready in time has to reach the Server in time.
            try {
                $reply = $this->operation('outcome', ['report' => $report]);
            } catch (WorkflowClaimAborted $refused) {
                $cause = $refused->getPrevious();
                if ($cause instanceof ServerException && $cause->status === 409) {
                    // A cancellation may have arrived. If so, this check ends the attempt as cancelled.
                    $this->checkCancellation();
                    $token = $cause->details['history_refresh_page_token'] ?? null;
                    if ($this->endedByTheServer($cause->reason) && is_string($token)) {
                        return ['claim_released' => false, 'history_refresh_page_token' => $token];
                    }
                    if ($cause->reason === 'local_activity_timeout_not_due') {
                        // The Server's clock was set back. The function has stopped, so only the report waits.
                        usleep(500_000);

                        return $this->publish($report);
                    }
                }
                if ($report['outcome'] !== 'completed' || !$cause instanceof ServerException || !ActivityResultTooLarge::matches($cause)) {
                    throw $refused;
                }

                $tooLarge = ActivityResultTooLarge::refused($cause);

                return $this->publishResult(null, new ActivityExecutionFailure($tooLarge->getMessage(), $tooLarge->failureType, nonRetryable: true));
            }
            $this->attempt->validateOutcome($reply);

            return $reply;
        } catch (CooperativeCancellationObserved|ScopedActivityCancellationObserved $error) {
            $this->acknowledgeJoinedStop();
            throw $error;
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (Throwable $error) {
            // The outcome may already be committed. Never execute the callback again here.
            throw new WorkflowClaimAborted('Prepared local outcome lacks a trustworthy canonical receipt.', previous: $error);
        }
    }

    /** The Server decides whether a report came in time. */
    private function checkCancellation(): void
    {
        try {
            $this->control();
        } catch (LocalActivityTimedOut) {
        }
    }

    private function ask(): void
    {
        if (hrtime(true) / 1e9 >= $this->nextControl) {
            $this->control();
        }
        ($this->keepAlive)($this->budget());
    }

    private function control(): void
    {
        $this->assertNotStopped();
        $started = hrtime(true) / 1e9;
        $reply = $this->operation('control', ['renew_lease' => true]);
        $this->attempt->validateObservation($reply);
        $this->acceptControl($reply, $started);
        $this->nextControl = hrtime(true) / 1e9 + 1;
        $this->assertMayGoOn();
    }

    private function assertNotStopped(): void
    {
        if (($this->shutdown)()) {
            throw new WorkflowClaimRevoked('worker_shutdown', 'Worker stopped the prepared local callback.');
        }
        $this->budget()->remainingSeconds();
    }

    private function assertMayGoOn(): void
    {
        $this->assertNotStopped();
        if ($this->isOverTime($this->heartbeatSent)) {
            throw $this->timedOut(waiting: $this->heartbeatSent);
        }
    }

    /**
     * @param bool $waiting While the function waits for the answer to a heartbeat, it can't send another one, so that limit doesn't count.
     * @return array{string, float} Which limit ends first, and when.
     */
    private function firstLimit(bool $waiting = false): array
    {
        $first = ['start_to_close', INF];
        foreach ($this->limits as $kind => [, $until]) {
            $first = $until < $first[1] && !($kind === 'heartbeat' && $waiting) ? [$kind, $until] : $first;
        }

        return $first;
    }

    private function isOverTime(bool $waiting = false): bool
    {
        return hrtime(true) / 1e9 >= $this->firstLimit($waiting)[1];
    }

    /** The Server ends an attempt at its limit too. If it came first, the attempt isn't the current one any more. */
    private function endedByTheServer(?string $reason): bool
    {
        return $reason === 'stale_activity_attempt' && $this->isOverTime();
    }

    private function timedOut(?Throwable $refusal = null, bool $waiting = false): LocalActivityTimedOut
    {
        [$kind] = $this->firstLimit($waiting);

        return new LocalActivityTimedOut($kind, 'Local activity '.str_replace('_', '-', $kind).' timeout elapsed.', $refusal);
    }

    /** @param array<string, mixed> $reply */
    private function acceptControl(array $reply, float $started): void
    {
        if (!$reply['active']) {
            $reason = $reply['reason'] ?? null;
            if (in_array($reason, ['cancellation_scope_requested', 'cancellation_scope_deadline_expired'], true)) {
                try {
                    $request = $this->attempt->scopedCancellation($reply);
                } catch (Throwable $error) {
                    throw new WorkflowClaimAborted('Prepared stop lacks a trustworthy original scope fence.', previous: $error);
                }
                if ($this->stopRequest !== null && (!$this->stopRequest instanceof ScopedCancellationContext
                    || $this->stopRequest->toArray() !== $request->toArray())) {
                    throw new WorkflowClaimAborted('Prepared scope stop replaced its accepted cancellation request.');
                }
                $this->stopRequest = $request;
                // A scope observation must not install a whole-run cancellation
                // context or withdraw surviving siblings' original authority.
                throw new ScopedActivityCancellationObserved($request, $reply['history_refresh_page_token']);
            }
            if (in_array($reason, ['cancellation_requested', 'cancellation_deadline_expired'], true)) {
                $snapshot = $reply['cancellation_request'] ?? null;
                if (!is_array($snapshot)) {
                    throw new WorkflowClaimAborted('Prepared stop lacks its canonical cancellation context.');
                }
                $request = CancellationContext::fromArray($snapshot);
                $last = $request->lineage[count($request->lineage) - 1];
                if ($last['workflow_run_id'] !== $this->attempt->runId
                    || ($reply['fenced'] ?? null) !== true
                    || !is_string($reply['cancellation_history_event_id'] ?? null)
                    || trim($reply['cancellation_history_event_id']) === '') {
                    throw new WorkflowClaimAborted('Prepared stop does not fence this original callback.');
                }
                ($this->observeCancellation)([...$request->toArray(),
                    'history_refresh_page_token' => $reply['history_refresh_page_token'] ?? null]);
                $this->stopRequest = $request;
                // Join and acknowledge before workflow replay can deliver this request.
                throw new CooperativeCancellationObserved('The admitted local callback observed cooperative cancellation.');
            }
            throw new WorkflowClaimRevoked(is_string($reason) ? $reason : 'local_activity_stopped', 'Prepared local callback lost its original authority.');
        }
        $this->acceptDeadlines($reply, $started);
        $this->budget()->remainingSeconds();
    }

    private function acknowledgeJoinedStop(): void
    {
        if ($this->stopRequest === null || $this->stopAcknowledged) {
            return;
        }
        // Stopping is already proved locally. This report grants no callback or claim authority.
        try {
            $request = ['request_id' => $this->stopRequest->requestId];
            $reply = ($this->send)('acknowledge-cancellation', fn (): array => $this->client->preparedLocalActivityOperation(
                $this->attempt->taskId, $this->attempt->leaseOwner, $this->attempt->workflowTaskAttempt,
                'acknowledge-cancellation', $request, $this->attempt->attemptId,
            ));
            if (($reply['acknowledged'] ?? null) !== true || !is_bool($reply['duplicate'] ?? null)
                || !array_key_exists('reason', $reply) || $reply['reason'] !== null
                || !is_string($reply['history_event_id'] ?? null) || trim($reply['history_event_id']) === '') {
                throw new \UnexpectedValueException('Malformed joined-stop receipt.');
            }
            $this->stopAcknowledged = true;
        } catch (Throwable $error) {
            throw new WorkflowClaimAborted('Joined prepared callback stop was not acknowledged.', previous: $error);
        }
    }

    /** @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    private function operation(string $operation, array $body): array
    {
        $repeated = false;
        try {
            return ($this->send)($operation, function () use ($operation, $body, &$repeated): array {
                if ($repeated && $operation !== 'outcome' && $this->isOverTime()) {
                    throw $this->timedOut();
                }
                if ($repeated && $operation === 'heartbeat') {
                    $this->ask(); // A heartbeat doesn't renew the lease, so the lease can't wait until it gets through.
                }
                $repeated = true;

                return $this->client->preparedLocalActivityOperation($this->attempt->taskId, $this->attempt->leaseOwner,
                    $this->attempt->workflowTaskAttempt, $operation, $body, $this->attempt->attemptId, $this->budget());
            });
        } catch (LocalActivityTimedOut|WorkflowClaimAborted $error) {
            throw $error;
        } catch (Throwable $error) {
            $reason = $error instanceof ServerException ? $error->reason : null;
            if ($operation !== 'outcome' && ($reason === 'local_activity_deadline_expired' || $this->endedByTheServer($reason))) {
                throw $this->timedOut($error);
            }
            throw new WorkflowClaimAborted('Prepared local '.$operation.' could not prove its original authority'
                .($reason === null ? '.' : ': '.$reason.'.'), previous: $error);
        }
    }

    private function budget(): RequestBudget
    {
        return new RequestBudget(5, is_finite($this->authorityDeadline) ? $this->authorityDeadline : null);
    }

    /** @param array<string, mixed> $receipt */
    private function acceptDeadlines(array $receipt, float $started): void
    {
        $seconds = static fn (?string $at): float => $at === null ? INF : (float) (new DateTimeImmutable($at))->format('U.u');
        $server = $seconds($receipt['server_time']);
        // The date of a cancelled scope doesn't limit its cleanup (server#2054).
        $cleanup = isset($receipt['cancellation_cleanup']['scope_id']) ? INF : $seconds($receipt['cancellation_cleanup']['cleanup_deadline_at'] ?? null);
        $this->authorityDeadline = INF;
        foreach (['lease_expires_at', 'workflow_lease_expires_at'] as $field) {
            $epoch = $seconds($receipt[$field] ?? null);
            // A lease that lasts until the cancelled run closes needs no reserve: no other worker gets the task after it.
            if ($epoch < $cleanup) {
                // Count the entire request's elapsed time. Clock skew on this host grants no extra budget.
                $this->authorityDeadline = min($this->authorityDeadline, $started + $epoch - $server);
                $this->leaseSeconds = $this->authorityDeadline - $started;
            }
        }
        // A limit counts from the answer, so it is never over before the Server's own. The newest answer decides which ones there are.
        $received = hrtime(true) / 1e9;
        foreach (self::LIMITS as $kind => $field) {
            $at = $receipt[$field] ?? null;
            [$known, $until] = $this->limits[$kind] ?? [null, INF];
            $this->limits[$kind] = [$at, min($received + $seconds($at) - $server, $at === $known ? $until : INF)];
        }
    }
}
