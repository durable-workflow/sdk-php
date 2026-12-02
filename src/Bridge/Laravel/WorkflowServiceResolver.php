<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Bridge\ServiceConfiguration;
use InvalidArgumentException;
use ReflectionAttribute;
use ReflectionClass;

/** @internal Resolves configured Laravel workflow services to protocol types. */
final class WorkflowServiceResolver
{
    public function __construct(
        private readonly ServiceConfiguration $configuration,
        private readonly ?HandlerRegistry $registry = null,
    ) {
    }

    /** @throws InvalidArgumentException If the type or service is invalid or unregistered. */
    public function startType(string $workflowService, ?string $override = null): string
    {
        if (str_contains($workflowService, '\\') || class_exists($workflowService)) {
            return $this->workflowType($workflowService, $override);
        }
        if (!$this->validType($workflowService)) {
            throw new InvalidArgumentException('The Laravel workflow type must be non-empty without surrounding whitespace.');
        }

        return $this->typeOverride($workflowService, $override);
    }

    public function workflowType(string $workflowService, ?string $override = null): string
    {
        if (!class_exists($workflowService)) {
            throw new InvalidArgumentException("Laravel workflow service {$workflowService} does not exist.");
        }
        if (!in_array($workflowService, $this->configuration->handlers, true)
            && !in_array($workflowService, $this->registry?->registered() ?? [], true)
        ) {
            $message = "Laravel workflow service {$workflowService} is not registered. Add it to durable-workflow.handlers or configure its directory in durable-workflow.discover.";
            if ($this->registry?->usingCache() === true) {
                $message .= ' A handler cache is active. Run php artisan durable-workflow:clear in development'
                    .' or php artisan durable-workflow:cache in production, then restart long-running PHP processes.';
            }
            throw new InvalidArgumentException($message);
        }

        $types = [];
        foreach ((new ReflectionClass($workflowService))->getMethods() as $method) {
            foreach ($method->getAttributes(Workflow::class, ReflectionAttribute::IS_INSTANCEOF) as $attribute) {
                $types[] = $attribute->newInstance()->name;
            }
        }
        if (count($types) !== 1 || !$this->validType($types[0])) {
            throw new InvalidArgumentException(
                "Laravel workflow service {$workflowService} must declare exactly one non-empty #[Workflow] type.",
            );
        }

        return $this->typeOverride($types[0], $override);
    }

    private function typeOverride(string $type, ?string $override): string
    {
        if ($override !== null && !$this->validType($override)) {
            throw new InvalidArgumentException(
                'The Laravel workflow type override must be non-empty without surrounding whitespace.',
            );
        }

        return $override ?? $type;
    }

    private function validType(string $type): bool
    {
        return $type !== '' && trim($type) === $type;
    }
}
