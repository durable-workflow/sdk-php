<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested;
use DurableWorkflow\Version;
use Throwable;

/**
 * @internal Worker side of deadline-triggered timeout cleanup (server#1201, workflow#863).
 *
 * A worker that delivers cooperative cancellation advertises `timeout_cleanup`
 * version 1, so the Server admits starts that reserve cleanup time on its
 * queue. When the engine's timeout request reaches workflow code as
 * {@see WorkflowTimeoutCleanupRequested} and the workflow lets it escape, the
 * `fail_workflow` command carries `failure.interruption: "timeout_cleanup"`.
 * The Server then records the cleanup as completed, and the run still closes
 * as timed out. A workflow that waits in a scope gets the request there, and
 * that counts too (durable-workflow/.github#985). Any other failure, including
 * one that wraps the interruption, is reported as an ordinary failure, which
 * the Server records as failed cleanup. The marker never starts cleanup; the
 * Server accepts it only while the run's own engine timeout request is active.
 *
 * A run that was asked to cancel has the same marker with the value
 * `cancellation` (durable-workflow/server#2195).
 */
final class TimeoutCleanup
{
    public const CAPABILITY = 'timeout_cleanup';
    public const INTERRUPTION = 'timeout_cleanup';
    private const CANCELLATION = 'cancellation';

    /** @var \WeakMap<WorkflowCancelled, true>|null Interruptions the runtime raised into workflow code. */
    private static ?\WeakMap $delivered = null;

    /** @return array{supported: true, minimum_protocol_version: string, version: 1} */
    public static function manifestEntry(): array
    {
        return [
            'supported' => true,
            'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
            'version' => 1,
        ];
    }

    /**
     * @internal Records an interruption the runtime raises into workflow code,
     * so only that exact object can carry the marker.
     *
     * @template T of WorkflowCancelled
     * @param T $interruption
     * @return T
     */
    public static function delivered(WorkflowCancelled $interruption): WorkflowCancelled
    {
        self::$delivered ??= new \WeakMap();
        self::$delivered[$interruption] = true;

        return $interruption;
    }

    /**
     * The marker for a workflow that ended with the interruption of its own run, or null if it ended with another error.
     * Without it, the Server records a failed cleanup.
     *
     * Only the exact object that the runtime raised counts, and only if it carries the request of this run: at the run
     * itself, or in a scope that the request reached. A scope that the workflow cancelled itself has a request of its
     * own. If the cleanup ends with that one, it didn't finish.
     *
     * @return array{interruption: string}|null
     */
    public static function marker(Throwable $failure, ?string $runId, ?CancellationHistory $run): ?array
    {
        return self::failureMarker($failure, $runId) ?? self::cancellationMarker($failure, $run);
    }

    /**
     * The time limit of the run `$runId`. The context names it.
     *
     * @return array{interruption: string}|null
     */
    public static function failureMarker(Throwable $failure, ?string $runId = null): ?array
    {
        if (!$failure instanceof WorkflowCancelled || !isset(self::$delivered[$failure])) {
            return null;
        }
        $context = $failure->context;
        $run = $context instanceof ScopedCancellationContext ? $context->rootContext : $context;
        if ($context?->isTimeout() !== true || $failure->requestId !== $context->requestId
            || $run->parentRequestId !== null || $runId === null || $run->rootWorkflowRunId !== $runId) {
            return null;
        }

        return ['interruption' => self::INTERRUPTION];
    }

    /**
     * The cancellation of the run. A context doesn't say whose it is, so it's compared with the run's request.
     *
     * @return array{interruption: string}|null
     */
    private static function cancellationMarker(Throwable $failure, ?CancellationHistory $run): ?array
    {
        $request = $run?->request;
        if ($request === null || $request->context?->isTimeout() === true
            || !$failure instanceof WorkflowCancelled || !isset(self::$delivered[$failure])) {
            return null;
        }
        $requests = $failure->context instanceof ScopedCancellationContext ? self::runRequests($failure->context) : [$failure->requestId];

        return in_array($request->requestId, $requests, true) ? ['interruption' => self::CANCELLATION] : null;
    }

    /**
     * The requests of runs that led to a scope's cancellation which the runtime raised: this error's own, or that of an
     * error it names as its cause.
     *
     * @return list<string>
     */
    public static function runRequestsBehind(Throwable $failure): array
    {
        // A chain of causes can't be a circle in PHP.
        for ($error = $failure; $error !== null; $error = $error->getPrevious()) {
            if ($error instanceof WorkflowCancelled && isset(self::$delivered[$error]) && $error->context instanceof ScopedCancellationContext) {
                return self::runRequests($error->context);
            }
        }

        return [];
    }

    /**
     * A scope names every request that led to its cancellation. The one of a run has the scope `root`.
     *
     * @return list<string>
     */
    private static function runRequests(ScopedCancellationContext $context): array
    {
        return array_column(array_filter($context->lineage, static fn (array $entry): bool => $entry['scope_id'] === 'root'), 'request_id');
    }

    private function __construct()
    {
    }
}
