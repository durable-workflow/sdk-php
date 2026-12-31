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

    /**
     * Like {@see validate()}, for an update. The Server refuses more arguments than its handler takes.
     *
     * @param list<mixed> $input
     */
    public static function validateExactly(callable $handler, array $input, string $name): void
    {
        $parameters = (new ReflectionFunction($handler instanceof HandlerDefinition ? $handler->contract() : Closure::fromCallable($handler)))->getParameters();
        $last = $parameters[count($parameters) - 1] ?? null;
        if ($last?->isVariadic() !== true && count($input) > count($parameters) - 1) {
            throw new WorkflowEntryArgumentsMismatch($name, 'argument_count_mismatch', 'arguments');
        }
        self::validate($handler, $input, $name);
    }

    /**
     * Compare a signal's arguments with its declared signature by the Server's rule, so that a signal which the Server
     * accepts always fits here. PHP itself is stricter, but it never calls the signature.
     *
     * @param list<mixed> $input
     */
    public static function validateSignal(callable $signature, array $input, string $name): void
    {
        foreach ((new ReflectionFunction($signature(...)))->getParameters() as $parameter) {
            $values = $parameter->isVariadic() ? $input : array_slice($input, 0, 1);
            $input = array_slice($input, count($values));
            if ($values === [] && !$parameter->isOptional()) {
                throw new WorkflowEntryArgumentsMismatch($name, 'required_argument_missing', $parameter->getName());
            }
            foreach ($values as $value) {
                if (!self::canFit($parameter->getType(), $value)) {
                    throw new WorkflowEntryArgumentsMismatch($name, 'argument_type_mismatch', $parameter->getName());
                }
            }
        }
        if ($input !== []) {
            throw new WorkflowEntryArgumentsMismatch($name, 'argument_count_mismatch', 'arguments');
        }
    }

    /** `matches_type` of the Server. A class, an enum or a callable may take any value, and a map is an array or an object. */
    private static function canFit(?ReflectionType $type, mixed $value): bool
    {
        if ($type === null || $value === null) {
            return $type?->allowsNull() ?? true;
        }
        if ($type instanceof ReflectionUnionType) {
            foreach ($type->getTypes() as $member) {
                if (self::canFit($member, $value)) {
                    return true;
                }
            }

            return false;
        }
        if (!$type instanceof ReflectionNamedType || !$type->isBuiltin() || $type->getName() === 'callable') {
            return true;
        }
        $map = ActivityResultKind::forValue($value) === ActivityResultKind::Map;

        return $map ? in_array($type->getName(), ['array', 'iterable', 'object', 'mixed'], true) : self::matchesNamed($type, $value, null);
    }

    private static function bindValue(mixed $value, ?ReflectionType $type): mixed
    {
        $types = $type instanceof ReflectionUnionType ? $type->getTypes() : [$type];
        foreach ($value instanceof AvroMapValue ? $types : [] as $member) {
            if ($member instanceof ReflectionNamedType && $member->getName() === 'array') {
                return $value->toArray();
            }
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

    /**
     * Whether a signature leaves open what a workflow reads its first argument as. `array` doesn't say whether that is a
     * list or a map, and no PHP type names the fields of a record.
     *
     * @param list<mixed> $arguments
     * @param ActivityResultKind|array<string, ActivityResultKind> $kind
     */
    public static function leavesOpen(callable $signature, array $arguments, ActivityResultKind|array $kind): bool
    {
        $type = ((new \ReflectionFunction($signature(...)))->getParameters()[0] ?? null)?->getType();
        if ($type === null || (string) $type === 'mixed') {
            return true;
        }
        if ($arguments === []) {
            return false;
        }
        $value = ActivityResultKind::forValue($arguments[0]);
        if (is_array($kind) && $value === ActivityResultKind::Map) {
            return true;
        }
        $shapes = [ActivityResultKind::Map, ActivityResultKind::ListValue];

        return in_array($value, $shapes, true) && (is_array($kind) || in_array($kind, $shapes, true))
            && preg_match('/\b(array|iterable)\b/', (string) $type) === 1;
    }
}
