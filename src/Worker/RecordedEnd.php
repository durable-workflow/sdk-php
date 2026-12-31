<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\PayloadProtection;
use Throwable;

/**
 * How a run ended, for a replay test to compare. A run that the Server closed, or that was cancelled, has nothing to
 * compare: the workflow didn't decide its end alone.
 *
 * @internal
 */
final class RecordedEnd
{
    private const ENDS = ['WorkflowCompleted' => 'completed', 'WorkflowFailed' => 'failed', 'WorkflowContinuedAsNew' => 'continued as new'];

    private function __construct(
        private readonly string $end,
        private readonly ?string $failureType = null,
        private readonly ?string $result = null,
    ) {
    }

    /** @param list<array<string, mixed>> $history */
    public static function read(array $history, PayloadCodec $codec, ?PayloadProtection $protection, string $namespace, ArgumentCheck $check): ?self
    {
        foreach ($history as $event) {
            $end = self::ENDS[$event['event_type'] ?? $event['type'] ?? ''] ?? null;
            if ($end === null) {
                continue;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $type = $payload['exception_type'] ?? null;

            return new self($end, is_string($type) ? $type : null,
                $end === 'completed' ? self::result($payload, $codec, $protection, $namespace, $check) : null);
        }

        return null;
    }

    public function compare(ReplayResult $replay, bool $continued): void
    {
        if ($replay->terminalFailure !== null) {
            $this->compareFailure($replay->terminalFailure);
            $this->assertNoNewSteps($replay->commands);

            return;
        }
        $last = $replay->commands === [] ? [] : $replay->commands[array_key_last($replay->commands)];
        $end = match (true) {
            $continued => 'continued as new',
            ($last['type'] ?? null) === 'complete_workflow' => 'completed',
            default => 'still waiting',
        };
        $this->assertEnd($end);
        $this->assertNoNewSteps($replay->commands);
        if ($this->result === null) {
            return;
        }
        $found = ArgumentComparison::between($this->result, $last['result']['blob']);
        if ($found->differences !== []) {
            throw self::difference("The workflow's result differs from the recorded one (recorded -> now):\n".$found->values()
                ."\nIf you changed it on purpose, record a new history.",
                'the recorded result', 'a different result');
        }
    }

    public function compareFailure(Throwable $failure): void
    {
        if ($failure instanceof NonDeterministicWorkflow || $failure instanceof ActivityResultTypeMismatch
            || $failure instanceof HistoryPayloadTypeMismatch || $failure instanceof ReplayClockUnavailable
            || $failure instanceof StepNeverStarted || $failure instanceof WorkflowClaimAborted) {
            return; // The replay itself failed, not the workflow.
        }
        $this->assertEnd('failed', $failure);
        if ($this->failureType !== null && $this->failureType !== $failure::class) {
            throw self::difference("The workflow failed with {$this->failureType} in the history, and now with ".self::shown($failure).'.',
                $this->failureType, $failure::class, $failure);
        }
    }

    /** @param list<array<string, mixed>> $commands */
    private function assertNoNewSteps(array $commands): void
    {
        $new = array_diff(array_column($commands, 'type'), ['complete_workflow', 'continue_as_new']);
        if ($new !== []) {
            throw self::difference("The workflow {$this->end} in the history, and now it takes more steps before that: ".implode(', ', $new).'.',
                'no further step', implode(', ', $new));
        }
    }

    private function assertEnd(string $end, ?Throwable $failure = null): void
    {
        if ($end !== $this->end) {
            throw self::difference("The workflow {$this->end} in the history, and now it "
                .match ($end) {
                    'still waiting' => 'still waits',
                    'failed' => 'fails with '.($failure === null ? 'an error' : self::shown($failure)),
                    'completed' => 'completes',
                    default => 'continues as new',
                }.'.', $this->end, $end, $failure);
        }
    }

    private static function shown(Throwable $failure): string
    {
        return $failure::class.($failure->getMessage() === '' ? '' : ": {$failure->getMessage()}");
    }

    private static function difference(string $message, string $expected, string $actual, ?Throwable $previous = null): NonDeterministicWorkflow
    {
        return new NonDeterministicWorkflow($message, null, $expected, $actual, 'workflow_end_mismatch', $previous);
    }

    /** @param array<string, mixed> $payload */
    private static function result(array $payload, PayloadCodec $codec, ?PayloadProtection $protection, string $namespace, ArgumentCheck $check): ?string
    {
        if (!array_key_exists('output', $payload)) {
            return null;
        }
        $recorded = $payload['output'];
        try {
            return $codec->encode(match (true) {
                $recorded === null => null,
                $protection !== null => $protection->openEnvelope($recorded, new PayloadProtectionContext($namespace, 'workflow_result')),
                default => $codec->decodeEnvelope($recorded),
            });
        } catch (Throwable $error) {
            $check->cannotCompare('the result of the workflow: '.$error::class);

            return null;
        }
    }
}
