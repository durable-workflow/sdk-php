<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

/** @internal PHP's memory_limit. */
final class MemoryLimit
{
    /** @return int|null null without a limit */
    public static function bytes(?string $memoryLimit = null): ?int
    {
        $limit = trim($memoryLimit ?? (string) ini_get('memory_limit'));
        if (preg_match('/\A(\d+)\s*([kmg]?)\z/i', $limit, $match) !== 1) {
            return null;
        }

        return (int) $match[1] * match (strtolower($match[2])) {
            'g' => 1024 ** 3, 'm' => 1024 ** 2, 'k' => 1024, default => 1,
        };
    }
}
