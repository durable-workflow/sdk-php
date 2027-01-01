<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

final class NonDeterministicWorkflow extends DurableWorkflowException
{
    /** @var array{function: string, file: string, line: int}|null */
    private ?array $workflowSource = null;

    /** @param string|null $withoutValues {@see withoutValues()}, if the message can quote a value */
    public function __construct(
        string $message,
        public readonly ?int $sequence = null,
        public readonly ?string $expected = null,
        public readonly ?string $actual = null,
        public readonly string $reason = 'workflow_nondeterministic',
        ?\Throwable $previous = null,
        private ?string $withoutValues = null,
    ) {
        parent::__construct($message, previous: $previous);
    }

    /**
     * @internal The message for the Server with payload protection. It names steps, kinds, activities, signals and handlers,
     * and no value and no key of a map.
     */
    public function withoutValues(): string
    {
        return $this->withoutValues ?? $this->message;
    }

    /** @return array{function: string, file: string, line: int}|null */
    public function workflowSource(): ?array
    {
        return $this->workflowSource;
    }

    /**
     * @internal Record diagnostics while the offending workflow is suspended.
     * @param array{function: string, file: string, line: int} $source
     */
    public function recordWorkflowSource(array $source): void
    {
        if ($this->workflowSource !== null) {
            return;
        }

        $this->workflowSource = $source;
        $authored = sprintf(' Authored at %s (%s:%d).', $source['function'], $source['file'], $source['line']);
        $this->message .= $authored;
        if ($this->withoutValues !== null) {
            $this->withoutValues .= $authored;
        }
    }
}
