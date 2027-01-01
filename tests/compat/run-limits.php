<?php

declare(strict_types=1);

use DurableWorkflow\Bridge\WorkerRunLimits;
use DurableWorkflow\Transport\Transport;

/** A Server without work: every poll answers after a moment. */
final class IdleServerTransport implements Transport
{
    public int $polls = 0;
    public bool $deregistered = false;

    /** @return array<string, mixed> */
    public function send(string $method, string $uri, array $headers, ?array $body = null): array
    {
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.85.0'];
        }
        if (str_ends_with($uri, '/worker/register')) {
            return ['registered' => true, 'registration_token' => str_repeat('a', 32), 'heartbeat_interval_seconds' => 10];
        }
        if (str_ends_with($uri, '/deregister')) {
            $this->deregistered = true;

            return ['worker_id' => rawurldecode(basename(dirname($uri))), 'registration_token' => $body['registration_token'],
                'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
        }
        if (++$this->polls > 400) {
            return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
        }
        usleep(10_000);

        return ['task' => null, 'poll_status' => 'empty'];
    }
}

/**
 * sdk-php#796: the bridge's command passes its limits on, and ends with exit code 0.
 *
 * @param Closure(Transport, array<string, string>): int $runCommand
 */
function verifyWorkerCommandRunLimits(Closure $runCommand, string $bridge): void
{
    if (!class_exists(WorkerRunLimits::class)) {
        return; // An older SDK has no such options.
    }
    foreach ([['--max-time' => '1'], ['--max-tasks' => '1000', '--memory' => '1', '--max-time' => '60']] as $flags) {
        $transport = new IdleServerTransport();
        if ($runCommand($transport, $flags) !== 0 || !$transport->deregistered || $transport->polls > 400) {
            throw new RuntimeException("The {$bridge} worker command did not stop at ".json_encode($flags).'.');
        }
    }
    try {
        $runCommand(new IdleServerTransport(), ['--max-tasks' => '0']);
    } catch (Throwable $refused) {
        if (str_contains($refused->getMessage().$refused->getPrevious()?->getMessage(), '--max-tasks')) {
            return;
        }
    }
    throw new RuntimeException("The {$bridge} worker command accepted --max-tasks=0.");
}
