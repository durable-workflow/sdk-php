<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\RequestBudget;
use Throwable;

/** @internal Says why a scope couldn't be settled, so that the log tells a refusal from a Server that didn't answer. */
final class ScopeRefusal
{
    public static function message(string $message, Throwable $error, ?RequestBudget $budget = null): string
    {
        if ($error instanceof ServerException && $error->reason === 'cancellation_scope_authority_expired') {
            return $message." The scope's cleanup time is over, so the Server no longer accepts its cancellation ({$error->reason}).";
        }
        if ($error instanceof ServerException && $error->reason !== null) {
            return "{$message} The Server answered {$error->reason}".(str_contains($error->getMessage(), $error->reason) ? '.' : ": {$error->getMessage()}");
        }
        $transient = $error instanceof ServerException
            ? $error->isTransientConnectionFailure() || $error->isTransientUpstreamFailure()
            : $error instanceof TransportException && ($error->transientConnectionFailure
                || ($error->status === null && $budget?->endedBeforeItsAuthority() === true));

        return $transient
            ? "{$message} The Server didn't answer in time, or it wasn't available. The next attempt of this task continues." : $message;
    }
}
