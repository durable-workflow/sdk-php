<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use Throwable;

/** @internal Retains a handler contract separately from its invocation lifetime. */
final class HandlerDefinition
{
    /** @var Closure(): Closure */
    private readonly Closure $resolver;

    /** @param Closure(): Closure $resolver */
    private function __construct(
        private readonly Closure $contract,
        Closure $resolver,
    ) {
        $this->resolver = $resolver;
    }

    public static function shared(callable $handler): self
    {
        $contract = Closure::fromCallable($handler);

        return new self($contract, static fn (): Closure => $contract);
    }

    public static function replaySafe(object $prototype, string $method, WorkflowFactory $factory): self
    {
        $contract = Closure::fromCallable([$prototype, $method]);

        return new self(
            $contract,
            static function () use ($factory, $method): Closure {
                try {
                    $handler = $factory->create();
                } catch (Throwable $exception) {
                    throw new NonDeterministicWorkflow(
                        'Workflow instance construction failed: '.$exception->getMessage(),
                        reason: 'workflow_instance_factory_invalid',
                        withoutValues: 'Workflow instance construction failed with '.$exception::class.'.',
                    );
                }

                return Closure::fromCallable([$handler, $method]);
            },
        );
    }

    public function contract(): Closure
    {
        return $this->contract;
    }

    private function resolve(): Closure
    {
        return ($this->resolver)();
    }

    public function __invoke(mixed ...$arguments): mixed
    {
        if (array_is_list($arguments)) {
            $arguments = WorkflowEntryArguments::bindMaps($this->contract, $arguments);
        }

        return ($this->resolve())(...$arguments);
    }
}
