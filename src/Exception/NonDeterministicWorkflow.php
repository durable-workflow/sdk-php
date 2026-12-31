<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

final class NonDeterministicWorkflow extends DurableWorkflowException
{
    /** Update it with each release that stops reading the runs of an earlier one. */
    private const OLDER_RUN = ' If this run began with an SDK before 3.70.0, it has to finish with 3.70.0: https://php.durable-workflow.com/operate/upgrading/';

    /** @var array{function: string, file: string, line: int}|null */
    private ?array $workflowSource = null;

    public function __construct(
        string $message,
        public readonly ?int $sequence = null,
        public readonly ?string $expected = null,
        public readonly ?string $actual = null,
        public readonly string $reason = 'workflow_nondeterministic',
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message.self::OLDER_RUN, previous: $previous);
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
        $this->message = substr($this->message, 0, -strlen(self::OLDER_RUN))
            .sprintf(' Authored at %s (%s:%d).', $source['function'], $source['file'], $source['line']).self::OLDER_RUN;
    }
}
