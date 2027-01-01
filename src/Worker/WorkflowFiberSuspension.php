<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use Fiber;
use ReflectionFiber;
use Throwable;

/** @internal The common suspension boundary for workflow commands and handles. */
final class WorkflowFiberSuspension
{
    public static function suspend(mixed $command): mixed
    {
        return Fiber::suspend($command);
    }

    /**
     * Runs the code of a Fiber. If the Fiber is no longer needed while the code waits, PHP runs the `finally` blocks
     * around that call. What they throw then belongs to nobody, so it's dropped.
     *
     * @template T
     * @param Closure(): T $code
     * @param Closure(): bool $needed
     * @return T|null
     */
    public static function run(Closure $code, Closure $needed): mixed
    {
        try {
            return $code();
        } catch (Throwable $error) {
            return $needed() ? throw $error : null;
        }
    }

    /**
     * @param Fiber<mixed, mixed, mixed, mixed> $fiber
     * @return array{function: string, file: string, line: int}|null
     */
    public static function workflowSource(Fiber $fiber): ?array
    {
        if (!$fiber->isSuspended()) {
            return null;
        }

        $trace = (new ReflectionFiber($fiber))->getTrace(DEBUG_BACKTRACE_IGNORE_ARGS);
        $sdkDirectory = str_replace('\\', '/', dirname(__DIR__)).'/';
        foreach ($trace as $index => $frame) {
            // A frame gives the location of the call. The next frame names its caller.
            $source = self::sourceFromFrame($frame, $trace[$index + 1] ?? [], $sdkDirectory);
            if ($source !== null) {
                return $source;
            }
        }

        return null;
    }

    /**
     * @param array<string, mixed> $frame
     * @param array<string, mixed> $caller
     * @return array{function: string, file: string, line: int}|null
     */
    private static function sourceFromFrame(array $frame, array $caller, string $sdkDirectory): ?array
    {
        $file = $frame['file'] ?? null;
        $line = $frame['line'] ?? 0;
        if (!is_string($file) || !is_int($line) || $line < 1) {
            return null;
        }
        $file = str_replace('\\', '/', $file);
        if (str_starts_with($file, $sdkDirectory)) {
            return null;
        }
        $file = basename($file);
        if (!str_ends_with($file, '.php') || preg_match('/[[:cntrl:]]/', $file) !== 0) {
            return null;
        }

        $function = $caller['function'] ?? '';
        if (!is_string($function) || $function === '') {
            return null;
        }
        if (str_contains($function, '{closure')) {
            $function = strstr($function, '{closure', true).'{closure}';
        }
        $class = $caller['class'] ?? '';
        if (!is_string($class) || str_contains($class, '@anonymous')) {
            $class = '{anonymous class}';
        }

        return ['function' => $class === '' ? $function : $class.'::'.$function, 'file' => $file, 'line' => $line];
    }
}
