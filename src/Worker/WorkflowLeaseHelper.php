<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Composer\Autoload\ClassLoader;
use DurableWorkflow\Client;
use DurableWorkflow\Transport\RequestBudget;
use Throwable;

/**
 * @internal A process that renews the lease of a workflow task while a local activity keeps the worker busy.
 *
 * Otherwise the Server gives a task away whose local activity takes longer than a minute, and the activity runs
 * again and again. The Server decides who may complete the task. So this process answers nothing, and the worker
 * doesn't wait for it.
 *
 * The interval is a third of the shortest lease, the 10 seconds of a cancelled run (sdk-php#922). It doesn't follow the
 * lease of the task: a cancellation makes that shorter while the activity runs, and the next answer can come too late to
 * say so.
 */
final class WorkflowLeaseHelper
{
    private const START_SECONDS = 5;
    private const PRESENCE_SECONDS = 10;
    private const READY = "ready\n";

    /** @var resource|null */
    private $process = null;
    /** @var array<int, resource> */
    private array $pipes = [];
    private string $configuration = '';
    private int $parent;

    public function __construct(private readonly Client $client, private readonly ?HeldWorkerSessions $sessions = null, private readonly float $intervalSeconds = 3.0)
    {
        $this->parent = (int) getmypid();
    }

    /** @throws WorkflowClaimAborted if the process can't start */
    public function ensureStarted(): void
    {
        try {
            $configuration = json_encode($this->client->activityLeaseProcessConfiguration(), JSON_THROW_ON_ERROR);
        } catch (\InvalidArgumentException $error) {
            throw new WorkflowClaimAborted($error->getMessage(), previous: $error);
        }
        if (!is_resource($this->process) || !proc_get_status($this->process)['running'] || $configuration !== $this->configuration) {
            $this->stop();
            $this->start($configuration);
        }
    }

    /**
     * @param ?string $preparedAttempt a local activity that the Server recorded before it started, which has a lease of its own
     * @throws WorkflowClaimAborted before the activity starts, if nothing could renew the lease
     */
    public function hold(string $taskId, string $owner, int $attempt, ?string $preparedAttempt = null): void
    {
        $this->ensureStarted();
        $this->send(['task_id' => $taskId, 'owner' => $owner, 'attempt' => $attempt, 'prepared' => $preparedAttempt,
            'sessions' => $this->sessions?->export() ?? []]);
    }

    public function release(): void
    {
        $this->send(null);
    }

    public function stop(): void
    {
        [$process, $pipes, $this->process, $this->pipes] = [$this->process, $this->pipes, null, []];
        array_map(fclose(...), array_filter($pipes, is_resource(...)));
        // A forked child has copies of both, and the process isn't its own.
        if (is_resource($process) && $this->parent === getmypid()) {
            proc_terminate($process, 9);
            proc_close($process);
        }
    }

    public function __destruct()
    {
        $this->stop();
    }

    private function start(string $configuration): void
    {
        $autoload = null;
        foreach (ClassLoader::getRegisteredLoaders() as $directory => $loader) {
            if (realpath((string) $loader->findFile(Client::class)) === realpath(__DIR__.'/../Client.php')) {
                $autoload = $directory.'/autoload.php';
            }
        }
        $process = $autoload === null ? false : @proc_open([PHP_BINARY, '-d', 'auto_prepend_file=', '-d', 'auto_append_file=',
            __DIR__.'/activity-lease-maintainer.php', $autoload, 'workflow'],
            [['pipe', 'r'], ['pipe', 'w'], ['file', PHP_OS_FAMILY === 'Windows' ? 'NUL' : '/dev/null', 'w']],
            $pipes, options: ['bypass_shell' => true]);
        if ($process !== false) {
            [$this->process, $this->pipes, $this->configuration] = [$process, $pipes, $configuration];
            $this->send(['parent' => $this->parent, 'client' => $configuration, 'interval' => $this->intervalSeconds]);
            $until = hrtime(true) / 1e9 + self::START_SECONDS;
            do {
                $read = [$pipes[1]];
                $none = null;
                // A signal, such as the one that stops the worker, interrupts the wait.
                $ready = @stream_select($read, $none, $none, 1);
            } while ($ready !== 1 && hrtime(true) / 1e9 < $until);
            if ($ready === 1 && fgets($pipes[1]) === self::READY) {
                return;
            }
        }
        $this->stop();
        throw new WorkflowClaimAborted('The local activity was not started, because the PHP process that keeps its workflow task could not start. '
            .'The Server gives the task out again. An activity that is called with activity() needs no workflow task.');
    }

    /** @param array<string, mixed>|null $message */
    private function send(?array $message): void
    {
        if (isset($this->pipes[0])) {
            @fwrite($this->pipes[0], json_encode($message, JSON_THROW_ON_ERROR)."\n");
        }
    }

    /** The process itself. It ends with its worker. */
    public static function run(): void
    {
        $start = json_decode((string) fgets(STDIN), true, 64, JSON_THROW_ON_ERROR);
        $client = ActivityLeaseMaintainer::client(json_decode((string) $start['client'], true, 64, JSON_THROW_ON_ERROR))
            ->withBoundedWorkerRequests();
        echo self::READY;
        stream_set_blocking(STDIN, false);
        $task = $last = null;
        $sessions = new HeldWorkerSessions(static fn (): float => microtime(true), static function (): void {});
        $due = INF;
        $attempt = 0;
        $presence = 0.0;
        while (!feof(STDIN) && (!function_exists('posix_getppid') || posix_getppid() === $start['parent'])) {
            $held = $task;
            while (($line = fgets(STDIN)) !== false) {
                $task = json_decode($line, true, 8, JSON_THROW_ON_ERROR);
                if ($task !== null) {
                    $sessions->import($task['sessions']);
                    unset($task['sessions']);
                }
                if ($task !== null && $task !== $last) {
                    // The next activity of the same task doesn't start the time anew: many short ones take long too.
                    // A prepared one does, because the worker has just renewed the lease.
                    [$last, $due, $attempt] = [$task, microtime(true) + $start['interval'], 0];
                }
                // A very short activity has begun and ended before this process looks. It renews the lease too.
                $held = $task ?? $held;
            }
            // The Server has to hear from a busy worker, however often its activities change and whatever becomes of the lease.
            if ($task !== null && microtime(true) >= $presence) {
                try {
                    $client->heartbeatWorker($task['owner'], ['workflow_available' => 0, 'activity_available' => 0,
                        'session_available' => 0], new RequestBudget(5), $start['parent']);
                    $presence = microtime(true) + self::PRESENCE_SECONDS;
                } catch (Throwable) {
                    $presence = microtime(true) + $start['interval'];
                }
            }
            if ($held === null || microtime(true) < $due) {
                $read = [STDIN];
                $none = null;
                $wait = $task === null ? 1_000_000 : (int) (min(1.0, max(0.0, min($due, $presence) - microtime(true))) * 1_000_000);
                if (@stream_select($read, $none, $none, intdiv($wait, 1_000_000), $wait % 1_000_000) === false) {
                    usleep(100000);
                }
                continue;
            }
            try {
                if (($task['prepared'] ?? null) !== null) {
                    $client->preparedLocalActivityOperation($task['task_id'], $task['owner'], $task['attempt'], 'control',
                        ['renew_lease' => true], $task['prepared'], new RequestBudget(RequestBudget::secondsForTry($attempt)));
                }
                $client->heartbeatWorkflowTask($held['task_id'], $held['owner'], $held['attempt'], new RequestBudget(RequestBudget::secondsForTry($attempt)));
                $sessions->renewDue($client, $held['owner']);
                [$due, $attempt] = [microtime(true) + $start['interval'], 0];
            } catch (Throwable $error) {
                $due = TransientFailure::is($error) ? microtime(true) + TransientFailure::delay(++$attempt) : INF;
            }
        }
    }
}
