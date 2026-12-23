<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** A payload could not be protected or opened at its authoritative boundary. */
final class PayloadProtectionException extends DurableWorkflowException
{
    private const UNCOVERED_STEPS = [
        'record_local_activity' => ['local activities', 'run one'],
        'signal_external_workflow' => ['signals to other workflows', 'send one'],
        'start_service_operation' => ['Nexus operations', 'start one'],
        'workflow_stream' => ['workflow streams', 'write to one'],
        'message_stream' => ['message streams', 'read from one'],
    ];

    private bool $namesStep = false;

    /**
     * @internal The error that ends a run at a new step whose payload would leave the worker unprotected, or null for
     * any other step. The text holds nothing from the workflow, so it can be recorded.
     */
    public static function uncoveredStep(string $step): ?self
    {
        if (!isset(self::UNCOVERED_STEPS[$step])) {
            return null;
        }
        [$steps, $action] = self::UNCOVERED_STEPS[$step];
        $exception = new self("Payload protection doesn't cover {$steps}, so this workflow can't {$action} while protection is on.");
        $exception->namesStep = true;

        return $exception;
    }

    /** @internal Whether the message is one of {@see uncoveredStep()} and can be recorded. */
    public function namesStep(): bool
    {
        return $this->namesStep;
    }
}
