<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

/** What the Server answers when a worker registers and when it leaves. */
final class Registration
{
    public const TOKEN = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';

    /**
     * @param array<string, mixed> $more
     * @return array<string, mixed>
     */
    public static function accepted(array $more = []): array
    {
        return ['registered' => true, 'registration_token' => self::TOKEN, ...$more];
    }

    /** @return array{worker_id: string, registration_token: string, outcome: string, recovered_workflow_task_count: int} */
    public static function ended(string $uri): array
    {
        return ['worker_id' => rawurldecode(basename(dirname($uri))), 'registration_token' => self::TOKEN, 'outcome' => 'deregistered',
            'recovered_workflow_task_count' => 0];
    }
}
