<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge;

/** @internal Reads the worker commands' options that end the process after a while. */
final class WorkerRunLimits
{
    /** Laravel's command signature names the same options. */
    public const OPTIONS = [
        'max-tasks' => 'Stop after this many tasks',
        'max-time' => 'Stop after this many seconds',
        'memory' => 'Stop when the process uses this many megabytes after a task',
    ];

    /**
     * @param callable(string): mixed $option
     * @return array{maxTasks: int|null, maxSeconds: int|null, maxMemoryMegabytes: int|null}
     */
    public static function fromOptions(callable $option): array
    {
        return [
            'maxTasks' => self::limit('max-tasks', $option('max-tasks')),
            'maxSeconds' => self::limit('max-time', $option('max-time')),
            'maxMemoryMegabytes' => self::limit('memory', $option('memory')),
        ];
    }

    private static function limit(string $name, mixed $value): ?int
    {
        if ($value === null || $value === '') {
            return null;
        }
        if (!is_string($value) || !ctype_digit($value) || (int) $value < 1) {
            throw new \InvalidArgumentException("The --{$name} option must be an integer of at least 1.");
        }

        return (int) $value;
    }
}
