<?php

declare(strict_types=1);

namespace DurableWorkflow\Model;

/** @internal Says that no worker can take a run's next task (durable-workflow/.github#921). */
final class WaitReason
{
    private const LISTED_TYPES = 10;

    /**
     * @param array<string, mixed> $run The run's description.
     * @param array<string, mixed> $queue The description of its task queue.
     */
    public static function describe(array $run, array $queue): ?string
    {
        $name = $run['task_queue'] ?? null;
        $coverage = $queue['stats']['type_coverage']['by_type'] ?? null;
        if (!is_string($name) || !is_array($coverage)) {
            return null;
        }
        $waitReason = is_string($run['wait_reason'] ?? null) ? preg_split('/\s+/', $run['wait_reason']) : [];
        foreach ($coverage as $entry) {
            $kind = $entry['task_kind'] ?? null;
            $type = $entry['type'] ?? null;
            $concerned = match ($kind) {
                'workflow' => ($run['wait_kind'] ?? null) === 'workflow-task' && $type === ($run['workflow_type'] ?? null),
                'activity' => is_string($type) && in_array($type, $waitReason ?: [], true),
                default => false,
            };
            if (!$concerned || !is_string($type)) {
                continue;
            }
            if (($entry['reason'] ?? null) === 'no_active_pollers') {
                return "no worker polls the task queue \"{$name}\" yet";
            }
            if (($entry['reason'] ?? null) === 'unsupported_type') {
                return "no worker on the task queue \"{$name}\" runs the {$kind} type \"{$type}\" yet; its workers run "
                    .self::types($queue['pollers'] ?? null, $kind);
            }
        }

        return null;
    }

    private static function types(mixed $pollers, string $kind): string
    {
        $types = [];
        foreach (is_array($pollers) ? $pollers : [] as $poller) {
            if (is_array($poller) && ($poller['status'] ?? null) === 'active') {
                $types = [...$types, ...array_filter((array) ($poller["supported_{$kind}_types"] ?? []), 'is_string')];
            }
        }
        $types = array_values(array_unique($types));
        if ($types === []) {
            return $kind === 'workflow' ? 'no workflows' : 'no activities';
        }
        sort($types, SORT_STRING);
        $more = count($types) - self::LISTED_TYPES;

        return implode(', ', array_map(static fn (string $type): string => "\"{$type}\"", array_slice($types, 0, self::LISTED_TYPES)))
            .($more > 0 ? " and {$more} more" : '');
    }
}
