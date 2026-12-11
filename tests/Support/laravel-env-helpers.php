<?php

declare(strict_types=1);

// Minimal stand-ins for Laravel's global helpers, loaded only in a separate test
// process to evaluate the published configuration without the framework.
// Like Laravel's env(), an unset variable returns the default and an empty one returns ''.

if (!function_exists('env')) {
    function env(string $key, mixed $default = null): mixed
    {
        $value = getenv($key);

        return $value === false ? $default : $value;
    }
}

if (!function_exists('app_path')) {
    function app_path(string $path = ''): string
    {
        return '/application/app'.($path === '' ? '' : '/'.$path);
    }
}
