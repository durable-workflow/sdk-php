<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

/**
 * Some runs in the fixtures were recorded before the run's cancellation arrived where the scope's error leaves the outermost scope
 * (durable-workflow/.github#904). This adds that event, as the Server writes it now. The steps after it move by one.
 */
final class ScopeExitDelivery
{
    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    public static function in(array $history): array
    {
        $type = static fn (array $event): string => $event['event_type'] ?? $event['type'];
        $request = array_values(array_filter($history, static fn (array $event): bool => $type($event) === 'CooperativeCancellationRequested'))[0];
        $result = [];
        $delivered = null;
        foreach ($history as $event) {
            if ($delivered !== null && isset($event['payload']['sequence'])) {
                ++$event['payload']['sequence'];
            }
            $result[] = $event;
            if ($type($event) === 'CancellationScopeDelivered') {
                $delivered = $event;
                $result[] = ['id' => $event['id'].'-run', 'event_type' => 'CooperativeCancellationDelivered', 'payload' => [
                    'workflow_command_id' => $request['payload']['workflow_command_id'], 'workflow_run_id' => $request['payload']['workflow_run_id'],
                    'sequence' => $event['payload']['sequence'] + ($event['payload']['sequence_span'] ?? 1), 'call_kind' => 'cancellation_scope',
                    'cancellation' => $request['payload']['cancellation'],
                ], 'workflow_command_id' => $request['payload']['workflow_command_id']] + $event;
            }
        }

        foreach ($result as $index => &$event) {
            $event['sequence'] = $index + 1;
        }

        return $result;
    }
}
