<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Exception\WorkflowEntryArgumentsMismatch;
use ReflectionClass;
use ReflectionFunction;
use ReflectionIntersectionType;
use ReflectionNamedType;
use ReflectionParameter;
use ReflectionType;
use ReflectionUnionType;

/** @internal Bind Avro maps and match strict PHP entry invocation without executing the handler. */
final class WorkflowEntryArguments
{
    /**
     * @param list<mixed> $input
     * @return list<mixed>
     */
    public static function bindMaps(Closure $handler, array $input): array
    {
        $maps = array_filter($input, static fn (mixed $value): bool => $value instanceof AvroMapValue);
        if ($maps === []) {
            return $input;
        }

        $parameters = (new ReflectionFunction($handler))->getParameters();
        $last = $parameters[count($parameters) - 1] ?? null;
        $variadic = $last?->isVariadic() ? $last : null;
        foreach ($maps as $index => $map) {
            $input[$index] = self::bindValue($map, ($parameters[$index] ?? $variadic)?->getType());
        }

        return $input;
    }

    /**
     * @param list<mixed> $input
     * @return list<mixed>
     */
    public static function validate(callable $handler, array $input, string $workflowType, bool $hasContext = true): array
    {
        $contract = $handler instanceof HandlerDefinition ? $handler->contract() : Closure::fromCallable($handler);
        $entry = new ReflectionFunction($contract);
        $parameters = $entry->getParameters();
        if (($parameters[0] ?? null)?->isVariadic()) {
            $hasContext = false;
        }
        foreach ($hasContext ? array_slice($parameters, 1) : $parameters as $index => $parameter) {
            if ($parameter->isVariadic()) {
                foreach (array_slice($input, $index, preserve_keys: true) as $position => $value) {
                    $input[$position] = self::bindAndValidateValue($parameter, $value, $entry, $workflowType);
                }

                return $input;
            }
            if (!array_key_exists($index, $input)) {
                if (!$parameter->isOptional()) {
                    throw new WorkflowEntryArgumentsMismatch(
                        $workflowType,
                        'required_argument_missing',
                        $parameter->getName(),
                        $parameter->getType() === null ? 'mixed' : (string) $parameter->getType(),
                        'missing',
                    );
                }
                continue;
            }
            $input[$index] = self::bindAndValidateValue($parameter, $input[$index], $entry, $workflowType);
        }
        // PHP permits extra trailing positional arguments. Preserve that contract.
        return $input;
    }

    private static function bindValue(mixed $value, ?ReflectionType $type): mixed
    {
        if ($value instanceof AvroMapValue && $type instanceof ReflectionNamedType && $type->getName() === 'array') {
            return $value->toArray();
        }

        return $value;
    }

    private static function bindAndValidateValue(ReflectionParameter $parameter, mixed $value, ReflectionFunction $entry, string $workflowType): mixed
    {
        $type = $parameter->getType();
        $value = self::bindValue($value, $type);
        if ($type !== null && !self::matches($type, $value, $entry->getClosureScopeClass())) {
            throw new WorkflowEntryArgumentsMismatch($workflowType, 'argument_type_mismatch', $parameter->getName(), (string) $type, get_debug_type($value));
        }

        return $value;
    }

    /** @param ReflectionClass<object>|null $scope */
    private static function matches(ReflectionType $type, mixed $value, ?ReflectionClass $scope): bool
    {
        return match (true) {
            $value === null && $type->allowsNull() => true,
            $type instanceof ReflectionUnionType => self::matchesUnion($type, $value, $scope),
            $type instanceof ReflectionIntersectionType => self::matchesIntersection($type, $value, $scope),
            $type instanceof ReflectionNamedType => self::matchesNamed($type, $value, $scope),
            default => false,
        };
    }

    /** @param ReflectionClass<object>|null $scope */
    private static function matchesUnion(ReflectionUnionType $type, mixed $value, ?ReflectionClass $scope): bool
    {
        foreach ($type->getTypes() as $member) {
            if (self::matches($member, $value, $scope)) {
                return true;
            }
        }

        return false;
    }

    /** @param ReflectionClass<object>|null $scope */
    private static function matchesIntersection(ReflectionIntersectionType $type, mixed $value, ?ReflectionClass $scope): bool
    {
        foreach ($type->getTypes() as $member) {
            if (!self::matches($member, $value, $scope)) {
                return false;
            }
        }

        return true;
    }

    /** @param ReflectionClass<object>|null $scope */
    private static function matchesNamed(ReflectionNamedType $type, mixed $value, ?ReflectionClass $scope): bool
    {
        if (!$type->isBuiltin()) {
            $parent = $scope?->getParentClass();
            $name = match ($type->getName()) {
                'self', 'static' => $scope?->getName(),
                'parent' => $parent === false ? null : $parent?->getName(),
                default => $type->getName(),
            };

            return is_string($name) && $value instanceof $name;
        }

        return match ($type->getName()) {
            'mixed' => true,
            'int' => is_int($value),
            'float' => is_float($value) || is_int($value),
            'string' => is_string($value),
            'bool' => is_bool($value),
            'true' => $value === true,
            'false' => $value === false,
            'null' => $value === null,
            'array' => is_array($value),
            'object' => is_object($value),
            'callable' => is_callable($value),
            'iterable' => is_iterable($value),
            default => false,
        };
    }
}
