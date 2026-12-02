<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Bridge\ServiceConfiguration;
use Illuminate\Foundation\Application;
use InvalidArgumentException;
use JsonException;
use RuntimeException;

/** @internal Shares discovered classes between the Laravel client and worker. */
final class HandlerRegistry
{
    /** @var array{discovered: list<string>, unregistered: list<string>}|null */
    private ?array $inventory = null;
    private bool $usingCache = false;

    public function __construct(
        private readonly Application $app,
        private readonly ServiceConfiguration $configuration,
    ) {
    }

    /** @return list<string> */
    public function registered(): array
    {
        return [...$this->configuration->handlers, ...$this->inventory()['discovered']];
    }

    /** @return list<string> */
    public function unregistered(): array
    {
        return $this->inventory()['unregistered'];
    }

    public function usingCache(): bool
    {
        return $this->usingCache;
    }

    public function cache(): void
    {
        $options = $this->options();
        if ($options === [[], []]) {
            $this->clear();

            return;
        }

        $inventory = $this->scan(...$options);
        $this->writeCache(json_encode(['configuration' => $this->fingerprint($options)] + $inventory, JSON_THROW_ON_ERROR));
        $this->inventory = $inventory;
        $this->usingCache = true;
    }

    public function clear(): void
    {
        $path = $this->cachePath();
        if ((file_exists($path) || is_link($path)) && !unlink($path)) {
            throw new RuntimeException('Unable to delete the Durable Workflow handler cache.');
        }
        $this->inventory = null;
        $this->usingCache = false;
    }

    /** @return array{discovered: list<string>, unregistered: list<string>} */
    private function inventory(): array
    {
        if ($this->inventory !== null) {
            return $this->inventory;
        }
        $options = $this->options();
        if ($options === [[], []]) {
            return $this->inventory = ['discovered' => [], 'unregistered' => []];
        }

        $cached = $this->readCache($this->fingerprint($options));
        if ($cached !== null) {
            $this->usingCache = true;

            return $this->inventory = $cached;
        }
        if ($this->app->bound('env') && $this->app->environment('production')) {
            throw new RuntimeException(
                'Durable Workflow handler discovery needs a current cache in production. Run php artisan durable-workflow:cache or php artisan optimize.',
            );
        }

        return $this->inventory = $this->scan(...$options);
    }

    /** @return array{list<string>, list<string>} */
    private function options(): array
    {
        return [$this->directories('discover'), $this->directories('warn_unregistered_handlers_in')];
    }

    /** @return list<string> */
    private function directories(string $key): array
    {
        $values = $this->app->make('config')->get('durable-workflow.'.$key, []);
        if (!is_array($values) || !array_is_list($values)) {
            throw new InvalidArgumentException("durable-workflow.{$key} must be a list of application directories.");
        }

        $paths = [];
        foreach ($values as $directory) {
            if (!is_string($directory) || $directory === '' || trim($directory) !== $directory) {
                throw new InvalidArgumentException("durable-workflow.{$key} must contain nonempty application directories.");
            }
            $absolute = str_starts_with($directory, DIRECTORY_SEPARATOR)
                || (DIRECTORY_SEPARATOR === '\\' && ($directory[1] ?? null) === ':');
            $paths[] = $absolute ? $directory : $this->app->path($directory);
        }

        return $paths;
    }

    /**
     * @param list<string> $discover
     * @param list<string> $warn
     * @return array{discovered: list<string>, unregistered: list<string>}
     */
    private function scan(array $discover, array $warn): array
    {
        $root = $this->app->path();
        $namespace = $this->app->getNamespace();
        $discovered = HandlerClassFinder::find($root, $namespace, $discover);
        $warned = HandlerClassFinder::find($root, $namespace, $warn);
        $listed = array_fill_keys(array_map(
            static fn (string $class): string => strtolower(ltrim($class, '\\')),
            $this->configuration->handlers,
        ), true);
        $discovered = array_values(array_filter($discovered, static fn (string $class): bool => !isset($listed[strtolower($class)])));
        $registered = $listed + array_fill_keys(array_map(strtolower(...), $discovered), true);

        return [
            'discovered' => $discovered,
            'unregistered' => array_values(array_filter($warned, static fn (string $class): bool => !isset($registered[strtolower($class)]))),
        ];
    }

    /** @param array{list<string>, list<string>} $options */
    private function fingerprint(array $options): string
    {
        return hash('sha256', json_encode([1, $options, $this->configuration->handlers], JSON_THROW_ON_ERROR));
    }

    /** @return array{discovered: list<string>, unregistered: list<string>}|null */
    private function readCache(string $fingerprint): ?array
    {
        $path = $this->cachePath();
        if (is_link($path) || !is_file($path)) {
            return null;
        }

        $json = file_get_contents($path);
        if ($json === false) {
            return null;
        }
        try {
            $cache = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return null;
        }
        if (!is_array($cache) || ($cache['configuration'] ?? null) !== $fingerprint
            || !self::isClassList($cache['discovered'] ?? null)
            || !self::isClassList($cache['unregistered'] ?? null)
        ) {
            return null;
        }

        return ['discovered' => $cache['discovered'], 'unregistered' => $cache['unregistered']];
    }

    /** @phpstan-assert-if-true list<string> $value */
    private static function isClassList(mixed $value): bool
    {
        return is_array($value) && array_is_list($value) && array_filter($value, 'is_string') === $value;
    }

    private function writeCache(string $json): void
    {
        $path = $this->cachePath();
        $temporary = tempnam(dirname($path), 'durable-workflow-handlers-');
        if ($temporary === false) {
            throw new RuntimeException('Unable to create the Durable Workflow handler cache.');
        }
        try {
            if (dirname($temporary) !== dirname($path)
                || file_put_contents($temporary, $json) !== strlen($json)
                || !chmod($temporary, 0666 & ~umask())
                || !rename($temporary, $path)) {
                throw new RuntimeException('Unable to write the Durable Workflow handler cache.');
            }
        } finally {
            if (is_file($temporary)) {
                unlink($temporary);
            }
        }
    }

    private function cachePath(): string
    {
        return $this->app->bootstrapPath('cache/durable-workflow-handlers.json');
    }
}
