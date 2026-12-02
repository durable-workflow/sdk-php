<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Workflow;
use FilesystemIterator;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use ReflectionClass;
use ReflectionMethod;
use SplFileInfo;

/** @internal Finds conventional PSR-4 handlers without constructing application services. */
final class HandlerClassFinder
{
    /**
     * @param list<string> $directories
     * @return list<class-string>
     */
    public static function find(string $appPath, string $namespace, array $directories): array
    {
        $root = realpath($appPath);
        if ($root === false) {
            return [];
        }

        $prefix = $root.DIRECTORY_SEPARATOR;
        $classes = [];
        foreach ($directories as $directory) {
            $path = realpath($directory);
            if ($path === false || !is_dir($path) || ($path !== $root && !str_starts_with($path, $prefix))) {
                continue;
            }
            $files = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($path, FilesystemIterator::SKIP_DOTS));
            foreach ($files as $file) {
                if (!$file instanceof SplFileInfo || $file->isLink() || !$file->isFile() || $file->getExtension() !== 'php') {
                    continue;
                }
                $suffix = substr($file->getPathname(), strlen($prefix), -4);
                $class = rtrim($namespace, '\\').'\\'.str_replace(DIRECTORY_SEPARATOR, '\\', $suffix);
                if (!isset($classes[$class]) && self::isHandler($class, $file->getPathname())) {
                    $classes[$class] = true;
                }
            }
        }

        $names = array_keys($classes);
        sort($names, SORT_STRING);

        /** @var list<class-string> $names */
        return $names;
    }

    private static function isHandler(string $class, string $file): bool
    {
        if (!class_exists($class)) {
            return false;
        }
        $reflection = new ReflectionClass($class);
        if ($reflection->getFileName() !== $file || !$reflection->isInstantiable()) {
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
