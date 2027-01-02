<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Composer\Autoload\ClassLoader;
use DurableWorkflow\Client;
use DurableWorkflow\Transport\RequestBudget;
use Throwable;

/** @internal One Worker's reusable helper. Activity authority is replaced only after confirmed finish. */
final class ActivityLeaseProcess
{
    public static function available(): bool
    {
        return PHP_SAPI === 'cli' && function_exists('proc_open');
    }

    /** Longer than the helper's two requests in a row, a heartbeat and a renewal of 5 seconds each. */
    private const ANSWER_SECONDS = 15;
    /** An idle helper answers within this time. One that waits for the Server would hold up an activity that runs or has ended. */
    private const IDLE_ANSWER_SECONDS = 0.1;
    /**
     * A request that check() just allowed gets at least this long, because a transport needs whole seconds.
     * The Server refuses it if the lease ends on the way.
     */
    public const REQUEST_SECONDS = 2;

    /** @var resource|null */
    private $process = null;
    /** @var array<int, resource> */
    private array $pipes = [];
    private string $buffer = '';
    private int $sequence = 0;
    private int $parentPid = 0;
    private float $lastTransferCheck = 0;
    private ?string $lostReason = null;
    private float $until = 0;
    private float $fixedUntil = 0;
    private bool $active = false;
    private string $configurationKey = '';
    /** @var array<string, string|int> */
    private array $identity = [];

    /** @param array<string, mixed> $task
     * @param array{registered: bool, heartbeat_interval: int, presence_due_in?: float, sessions?: array<string, mixed>, poll_started_at?: float|null} $presence
     */
    public function __construct(Client $client, array $task, string $owner, string $queue,
        mixed $serverTime, float $captured, array $presence)
    {
        $this->parentPid = getmypid();
        $this->start($client, $task, $owner, $queue, $serverTime, $captured, $presence);
    }

    /** @param array<string, mixed> $task
     * @param array{registered: bool, heartbeat_interval: int, presence_due_in?: float, sessions?: array<string, mixed>, poll_started_at?: float|null} $presence
     */
    public function start(Client $client, array $task, string $owner, string $queue,
        mixed $serverTime, float $captured, array $presence): void
    {
        if ($this->parentPid !== getmypid() || $this->active) {
            throw new ActivityLeaseMaintenanceException('Only the original idle Worker can start activity maintenance.');
        }
        $received = $captured;
        [$authority, $captured, $conservative] = ActivityLeaseAuthority::capturePollGrant($task, $client->namespace, $owner, $queue,
            $serverTime, $captured, $presence['poll_started_at'] ?? null);
        $this->identity = $authority->identity();
        $this->until = hrtime(true) / 1e9 + $authority->remaining();
        $this->fixedUntil = $authority->fixedBound();
        if (!self::available()) {
            throw new ActivityLeaseMaintenanceException('Activity lease maintenance needs PHP on the command line with proc_open().');
        }
        $configuration = $client->activityLeaseProcessConfiguration();
        $autoload = null;
        foreach (ClassLoader::getRegisteredLoaders() as $directory => $loader) {
            if (realpath((string) $loader->findFile(Client::class)) === realpath(__DIR__.'/../Client.php')) {
                $autoload = $directory.'/autoload.php';
                break;
            }
        }
        if ($autoload === null) {
            throw new ActivityLeaseMaintenanceException('Activity maintenance requires this SDK\'s Composer autoloader.');
        }
        $key = hash('sha256', json_encode([$configuration, $autoload], JSON_THROW_ON_ERROR));
        if (!$this->running() || $key !== $this->configurationKey) {
            $this->stop();
            $descriptors = [0 => ['pipe', 'r'], 1 => ['pipe', 'w'],
                2 => ['file', PHP_OS_FAMILY === 'Windows' ? 'NUL' : '/dev/null', 'w']];
            $this->process = proc_open([PHP_BINARY, '-d', 'auto_prepend_file=', '-d', 'auto_append_file=',
                __DIR__.'/activity-lease-maintainer.php', $autoload],
                $descriptors, $this->pipes, options: ['bypass_shell' => true]);
            if (!is_resource($this->process)) {
                throw new ActivityLeaseMaintenanceException('Could not start independent activity lease maintenance.');
            }
            array_walk($this->pipes, static fn ($pipe): bool => stream_set_blocking($pipe, false));
            $this->configurationKey = $key;
        }
        $this->lostReason = null;
        $this->lastTransferCheck = 0;
        $this->active = true;
        try {
            $this->exchange('start', ['client' => $configuration, 'task' => array_intersect_key($task,
                array_flip(['task_id', 'workflow_id', 'run_id', 'activity_execution_id', 'activity_attempt_id',
                    'attempt_number', 'lease_owner', 'task_queue', 'namespace', 'lease_expires_at',
                    'deadlines', 'retry_policy', 'worker_session'])),
                'server_time' => $serverTime, 'captured_at' => $captured, 'received_at' => $received,
                'conservative_poll_grant' => $conservative,
                'owner' => $owner, 'queue' => $queue,
                'parent_pid' => getmypid()] + $presence);
        } catch (Throwable $error) {
            $this->stop();
            throw $error;
        }
    }

    public function governs(string $path): bool
    {
        return $this->active && in_array($path, array_map(fn (string $action): string => '/worker/activity-tasks/'
            .rawurlencode((string) $this->identity['task_id']).'/'.$action,
            ['complete', 'fail', 'heartbeat', 'renew-lease']), true);
    }

    /** @param array<string, mixed>|null $body */
    public function checkRequest(?array $body): void
    {
        if (($body['activity_attempt_id'] ?? null) !== $this->identity['activity_attempt_id']
            || ($body['lease_owner'] ?? null) !== $this->identity['lease_owner']) {
            throw new WorkflowClaimRevoked('activity_identity_mismatch', 'Activity publication changed its original claim.');
        }
        $this->check();
    }

    public function check(): void
    {
        $this->exchange('check');
    }

    public function budget(): RequestBudget
    {
        return new RequestBudget(30, is_finite($this->fixedUntil) ? max($this->fixedUntil, hrtime(true) / 1e9 + self::REQUEST_SECONDS) : null);
    }

    public function publicationDeadline(): float
    {
        return min($this->until, $this->fixedUntil);
    }

    /** Without a word from the helper. */
    public function assertWithinItsLimits(): void
    {
        if (hrtime(true) / 1e9 >= $this->fixedUntil) {
            $this->refuse('activity_execution_budget_expired');
        }
    }

    public function checkTransfer(): void
    {
        $this->assertWithinItsLimits();
        $now = hrtime(true) / 1e9;
        // Streaming checks bound staleness without an IPC round trip per chunk.
        // Callback dispatch and terminal POSTs always obtain fresh proof.
        if ($this->lostReason !== null || $now >= $this->until || $now - $this->lastTransferCheck >= 1) {
            $this->check();
            $this->lastTransferCheck = $now;
        }
    }

    /** @param array<string, mixed> $reply */
    public function progress(array $reply, float $started, float $received): void
    {
        $this->exchange('progress', ['reply' => $reply, 'started' => $started, 'received' => $received]);
    }

    public function stop(): void
    {
        $this->active = false;
        $this->buffer = '';
        foreach ($this->pipes as $pipe) {
            if (is_resource($pipe)) {
                fclose($pipe);
            }
        }
        $this->pipes = [];
        if ($this->parentPid !== 0 && $this->parentPid !== getmypid()) {
            // An explicitly isolated callback may inherit descriptors, but may
            // never terminate or converse with its parent's maintenance helper.
            $this->process = null;

            return;
        }
        if (is_resource($this->process)) {
            $this->waitForStop();
            if ($this->running()) {
                // This stops maintenance only. It is never callback-stop proof.
                proc_terminate($this->process);
                $this->waitForStop();
                if ($this->running()) {
                    proc_terminate($this->process, 9);
                }
            }
            proc_close($this->process);
        }
        $this->process = null;
    }

    /** Stop this claim; retain the process only after an unambiguous idle acknowledgment. */
    public function finish(): void
    {
        if (!$this->active) {
            return;
        }
        if ($this->parentPid !== getmypid() || $this->lostReason !== null
            || $this->buffer !== '' || !$this->running()) {
            $this->stop();
            return;
        }
        try {
            $id = ++$this->sequence;
            $deadline = hrtime(true) / 1e9 + 1;
            $this->writeMessage(json_encode(['id' => $id, 'operation' => 'finish'], JSON_THROW_ON_ERROR)."\n", $deadline);
            $reply = $this->readReply($id, $deadline);
            if (!is_array($reply) || ($reply['id'] ?? null) !== $id
                || ($reply['finished'] ?? null) !== true || $this->buffer !== '') {
                $this->stop();
            }
        } catch (Throwable) {
            $this->stop();
        }
        $this->active = false;
    }

    private function waitForStop(): void
    {
        $until = hrtime(true) / 1e9 + 0.25;
        while ($this->running() && hrtime(true) / 1e9 < $until) {
            usleep(5000);
        }
    }

    /** @phpstan-impure Process status changes independently of this PHP process. */
    private function running(): bool
    {
        return is_resource($this->process) && proc_get_status($this->process)['running'];
    }

    public function __destruct()
    {
        $this->stop();
    }

    /** @param array<string, mixed> $body */
    private function exchange(string $operation, array $body = []): void
    {
        if ($this->parentPid !== getmypid()) {
            throw new WorkflowClaimRevoked('activity_supervisor_process_mismatch',
                'Only the original Worker process can use its activity maintenance channel.');
        }
        if (!$this->active) {
            $this->refuse('activity_maintenance_idle');
        }
        if ($this->lostReason !== null) {
            $this->refuse($this->lostReason);
        }
        $started = hrtime(true) / 1e9;
        if ($started >= $this->fixedUntil || ($operation === 'start' && $started >= $this->until)) {
            $this->refuse('activity_execution_budget_expired');
        }
        // The helper can renew a runtime grant while the inline callback is
        // blocked. Obtain current proof; immutable business/TTL bounds remain.
        // Its requests can keep it from answering for a while. As long as the proven grant
        // lasts, nobody waits for that: the Server decides about each report anyway.
        $deadline = min($this->fixedUntil, $operation === 'start'
            ? min($started + 5, $this->until) : max($started + self::ANSWER_SECONDS, $this->until));
        $id = ++$this->sequence;
        $line = json_encode(['id' => $id, 'operation' => $operation] + $body, JSON_THROW_ON_ERROR)."\n";
        if (strlen($line) > 65536) {
            $this->refuse('activity_maintenance_message_too_large');
        }
        try {
            $this->writeMessage($line, $deadline);
            $patience = $operation !== 'start' && $this->until > $started + self::IDLE_ANSWER_SECONDS
                ? $started + self::IDLE_ANSWER_SECONDS : INF;
            $reply = $this->readReply($id, $deadline, $patience);
            if ($reply !== null) {
                $this->acceptReply($reply, $id, $started, $deadline);
            }
        } catch (WorkflowClaimRevoked $error) {
            throw $error;
        } catch (Throwable $error) {
            $this->lostReason = 'activity_maintenance_unavailable';
            throw new WorkflowClaimRevoked($this->lostReason, 'Independent activity maintenance became unavailable.', previous: $error);
        }
    }

    private function writeMessage(string $line, float $deadline): void
    {
        $offset = 0;
        while ($offset < strlen($line)) {
            $written = fwrite($this->pipes[0], substr($line, $offset));
            if ($written === false || hrtime(true) / 1e9 >= $deadline) {
                $this->refuse('activity_maintenance_unavailable');
            }
            $offset += $written;
            if ($written === 0) {
                usleep(1000);
            }
        }
    }

    /** The answer to this message, past the ones that nobody waited for. Null if the patience ends first. */
    private function readReply(int $id, float $deadline, float $patience = INF): mixed
    {
        do {
            $line = $this->readLine($deadline, $patience);
            $reply = $line === null ? null : json_decode($line, true, 32, JSON_THROW_ON_ERROR);
        } while (is_array($reply) && is_int($reply['id'] ?? null) && $reply['id'] < $id);

        return $reply;
    }

    private function readLine(float $deadline, float $patience): ?string
    {
        while (!str_contains($this->buffer, "\n")) {
            $part = stream_get_contents($this->pipes[1], 65537 - strlen($this->buffer));
            if ($part === false || strlen($this->buffer) + strlen($part) > 65536) {
                $this->refuse('activity_maintenance_unavailable');
            }
            // Keep what was read before judging end of file: a helper that
            // writes its final reply and exits can report EOF on the same read
            // (PHP 8.1), and that reply must not be lost.
            $this->buffer .= $part;
            if (str_contains($this->buffer, "\n")) {
                break;
            }
            if (feof($this->pipes[1]) || hrtime(true) / 1e9 >= $deadline) {
                $this->refuse('activity_maintenance_unavailable');
            }
            if (hrtime(true) / 1e9 >= $patience) {
                return null;
            }
            usleep(1000);
        }
        [$line, $this->buffer] = explode("\n", $this->buffer, 2);

        return $line;
    }

    private function acceptReply(mixed $reply, int $id, float $started, float $deadline): void
    {
        $now = hrtime(true) / 1e9;
        if (!is_array($reply) || ($reply['id'] ?? null) !== $id || ($reply['can_continue'] ?? null) !== true
            || !is_numeric($reply['until'] ?? null) || !is_numeric($reply['monotonic'] ?? null)
            || $reply['monotonic'] < $started || $reply['monotonic'] > $now
            || $reply['until'] <= $now || $now >= $deadline) {
            $reason = is_array($reply) && is_string($reply['reason'] ?? null)
                ? $reply['reason'] : 'activity_maintenance_unconfirmed';
            $this->refuse($reason);
        }
        $this->until = (float) $reply['until'];
    }

    private function refuse(string $reason): never
    {
        $this->lostReason = $reason;
        throw new WorkflowClaimRevoked($reason, 'The original activity lease is unavailable.',
            taskId: (string) $this->identity['task_id']);
    }
}
