<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Workflow;
use FilesystemIterator;
use InvalidArgumentException;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use ReflectionClass;
use ReflectionMethod;
use Throwable;

/** @internal Find unregistered PSR-4 handlers without instantiating services. */
final class UnregisteredHandlerFinder
{
    /**
     * @param list<mixed> $directories
     * @param list<string> $registered
     * @return list<string>
     */
    public static function find(string $appPath, string $namespace, array $directories, array $registered): array
    {
        $root = realpath($appPath);
        if ($root === false) {
            return [];
        }

        $prefix = $root.DIRECTORY_SEPARATOR;
        $listed = array_fill_keys(array_map(static fn (string $class): string => strtolower(ltrim($class, '\\')), $registered), true);
        $unregistered = [];
        foreach ($directories as $directory) {
            if (!is_string($directory) || trim($directory) === '') {
                throw new InvalidArgumentException('Handler warning directories must be nonempty app-relative paths.');
            }
            $path = realpath($prefix.$directory);
            if ($path === false || !is_dir($path) || ($path !== $root && !str_starts_with($path, $prefix))) {
                continue;
            }
            $files = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($path, FilesystemIterator::SKIP_DOTS));
            foreach ($files as $file) {
                if (!$file->isFile() || $file->getExtension() !== 'php') {
                    continue;
                }
                $suffix = substr($file->getPathname(), strlen($prefix), -4);
                $class = rtrim($namespace, '\\').'\\'.str_replace(DIRECTORY_SEPARATOR, '\\', $suffix);
                if (!isset($listed[strtolower($class)]) && !isset($unregistered[$class]) && self::isHandler($class)) {
                    $unregistered[$class] = true;
                }
            }
        }

        $names = array_keys($unregistered);
        sort($names, SORT_STRING);

        return $names;
    }

    private static function isHandler(string $class): bool
    {
        try {
            $reflection = class_exists($class) ? new ReflectionClass($class) : null;
        } catch (Throwable) {
            // A class that cannot be autoloaded cannot affect configured registration.
            return false;
        }
        if ($reflection === null || !$reflection->isInstantiable()) {
            return false;
        }
        foreach ($reflection->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            if (!$method->isStatic() && ($method->getAttributes(Workflow::class) !== [] || $method->getAttributes(Activity::class) !== [])) {
                return true;
            }
        }

        return false;
    }
}
