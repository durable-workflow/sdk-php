<?php

declare(strict_types=1);

namespace DurableWorkflow;

/** Protocol versions advertised to the standalone server. */
final class Version
{
    public const CONTROL_PLANE_PROTOCOL = '2';
    public const WORKER_PROTOCOL = '1.20';
    public const PORTABLE_WORKER_AFFINITY_MINIMUM_PROTOCOL = '1.18';
    public const COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL = '1.20';
    public const CONTINUE_AS_NEW_TARGET_BUILD_PROTOCOL = '1.21';
    public const TRACKED_WORKFLOW_TASK_PROTOCOL = '1.24';

    /** @internal A newer minor keeps the existing worker envelope and operations. */
    public static function supportsWorkerProtocol(mixed $actual, string $minimum): bool
    {
        [$major, $minor] = explode('.', $minimum);

        return is_string($actual) && preg_match('/\A(\d+)\.(\d+)\z/', $actual, $parts) === 1
            && (int) $parts[1] === (int) $major && (int) $parts[2] >= (int) $minor;
    }

    private function __construct()
    {
    }
}
