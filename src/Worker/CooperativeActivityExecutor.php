<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\FailureReportRefused;
use DurableWorkflow\Failure\FailureReportLimiter;
use DurableWorkflow\Failure\FailureReportLimits;
use DurableWorkflow\Failure\ActivityFailureClassification;
use DurableWorkflow\Failure\ActivityFailureCauses;
use DurableWorkflow\Failure\LocalActivityFailureDetails;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Exception\InvalidLocalActivityReport;
use DurableWorkflow\Exception\LocalActivityTimedOut;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\PendingQuestion;
use InvalidArgumentException;
use Throwable;

/**
 * @internal Keep the owning worker available while a fork-safe activity blocks.
 *
 * The owning worker alone observes the Server and renews leases. A relay watches its socket and kills the callback if the owner dies.
 * Forked processes stop without running inherited PHP shutdown/destructor hooks.
 */
final class CooperativeActivityExecutor
{
    private static bool $activityProcess = false;

    private const RELAY_BUFFER_BYTES = 65536;
    private const CHECK_INTERVAL_SECONDS = 0.1;
    /** For so long, heartbeats of the callback go before a question that is due. Then it gets its answer, however many follow. */
    private const HEARTBEATS_FIRST_SECONDS = 1;
    private const ENCODING_SECONDS = 10;
    /** How often to look for the Server's answer. */
    private const ANSWER_MICROSECONDS = 2000;
    private readonly int $maxFrameBytes;

    public function __construct(
        private readonly PayloadCodec $codec,
        int $maxPayloadBytes = 67108864,
        private readonly bool $local = false,
    ) {
        if ($maxPayloadBytes < 1 || $maxPayloadBytes > intdiv(min(PHP_INT_MAX, 4294967295) - 65536, 2)) {
            throw new InvalidArgumentException('Activity IPC payload bound must be positive and finite.');
        }
        $this->maxFrameBytes = $maxPayloadBytes * 2 + 65536;
    }

    public static function available(): bool
    {
        return PHP_SAPI === 'cli'
            && function_exists('pcntl_fork') && function_exists('pcntl_waitpid')
            && function_exists('pcntl_signal') && function_exists('posix_kill')
            && function_exists('posix_setpgid') && function_exists('stream_socket_pair');
    }

    /**
     * Handler-owned connections must be opened in the callback process.
     *
     * @param Closure(Closure(array<array-key, mixed>): mixed): mixed $callback
     * @param Closure(array<array-key, mixed>, float): mixed $heartbeat Gets the details, and how many seconds ago the callback sent them.
     * @param Closure(): void $watch Called again and again while the callback runs. It throws when the callback has to stop, and asks nobody.
     * @param Closure(): void $ask Asks the Server whether the callback may go on, if it's time to. The callback starts without that and
     *     ends without that, and while an answer is outstanding, its end and its limits still count at once.
     * @param (Closure(int, int): void)|null $started Receives relay and callback PIDs.
     * @param (Closure(): void)|null $stopped Called only after the callback is gone and the relay is joined.
     * @param-out ?float $endedAt When the callback returned, in seconds of hrtime(). The worker may hear of it much later.
     */
    public function execute(Closure $callback, Closure $heartbeat, Closure $watch, Closure $ask, ?Closure $started = null, ?Closure $stopped = null,
        ?float &$endedAt = null): mixed
    {
        $endedAt = null;
        if (!self::available()) {
            throw new InvalidArgumentException('Cooperative activity execution requires Unix CLI with pcntl and posix.');
        }
        $watch();
        [$owner, $relay] = $this->socketPair();
        $relayPid = pcntl_fork();
        if ($relayPid === -1) {
            fclose($owner);
            fclose($relay);
            throw new WorkflowClaimAborted('Could not start the activity relay.');
        }
        if ($relayPid === 0) {
            fclose($owner);
            $this->relay($relay, $callback);
        }
        fclose($relay);
        stream_set_blocking($owner, false);
        $buffer = '';
        $callbackPid = null;
        $nextCheck = hrtime(true) / 1e9;
        /** @var ?PendingQuestion $question */
        $question = null;
        /** @var ?array<string, mixed> $progress a heartbeat that the callback waits for */
        $progress = null;
        $asksForProgress = false;
        try {
            while (true) {
                $message = $this->takeFrame($buffer);
                if ($message === null) {
                    $read = [$owner];
                    $write = $except = [];
                    $ready = @stream_select($read, $write, $except, 0, match (true) {
                        $question !== null => self::ANSWER_MICROSECONDS,
                        $progress !== null => 0,
                        default => 50000,
                    });
                    if ($ready === false) {
                        continue; // A managed signal may interrupt select.
                    }
                    if ($ready === 0) {
                        $now = hrtime(true) / 1e9;
                        if ($endedAt !== null && $now < $endedAt + self::ENCODING_SECONDS) {
                            continue; // It ended in time, or the one who gets its result sees that it didn't.
                        }
                        $watch();
                        if ($question === null) {
                            $asksForProgress = $progress !== null && $now < $nextCheck + self::HEARTBEATS_FIRST_SECONDS;
                            $question = match (true) {
                                $asksForProgress => $this->report($progress, $heartbeat),
                                $now >= $nextCheck => new PendingQuestion($ask),
                                default => null,
                            };
                        }
                        if ($question?->goOn() === true) {
                            if ($asksForProgress) {
                                $watch();
                                $this->writeFrame($owner, ['kind' => 'heartbeat_reply', 'value' => $this->codec->envelope($question->answer())]);
                                $progress = null;
                            } else {
                                $nextCheck = hrtime(true) / 1e9 + self::CHECK_INTERVAL_SECONDS;
                            }
                            $question = null;
                        }
                        continue;
                    }
                    $chunk = fread($owner, 8192);
                    if ($chunk === false || ($chunk === '' && feof($owner))) {
                        throw new WorkflowClaimAborted('Activity IPC closed before a fenced result.');
                    }
                    $buffer .= $chunk;
                    if (strlen($buffer) > $this->receiveFrameBytes() + 4) {
                        throw new WorkflowClaimAborted('Activity IPC exceeded its finite frame bound.');
                    }
                    continue;
                }
                switch ($message['kind']) {
                    case 'started':
                        if (!is_int($message['callback_pid'] ?? null) || $message['callback_pid'] < 1) {
                            throw new WorkflowClaimAborted('Activity IPC returned an invalid callback PID.');
                        }
                        $callbackPid = $message['callback_pid'];
                        $started?->__invoke($relayPid, $callbackPid);
                        $this->writeFrame($owner, ['kind' => 'begin']);
                        break;
                    case 'heartbeat':
                        $progress = $message;
                        // The callback waits for this answer, so it goes first. After a second it's the other question's turn: a
                        // heartbeat of a local activity doesn't renew its lease.
                        $question = hrtime(true) / 1e9 < $nextCheck + self::HEARTBEATS_FIRST_SECONDS ? null : $question;
                        break;
                    case 'ended':
                        $endedAt = $this->sentAt($message);
                        $question = null;
                        break;
                    case 'result':
                        return $this->decode($message);
                    case 'report_refused':
                        throw new WorkflowClaimAborted('failure_report_refused: the original callback failure cannot be encoded.',
                            previous: new FailureReportRefused(FailureReportLimits::REQUEST_BYTES));
                    case 'failure':
                        throw $this->failure($message);
                    default:
                        throw new WorkflowClaimAborted('Activity IPC returned an unexpected message.');
                }
            }
        } finally {
            // Closing this socket also works when the owner is killed with SIGKILL.
            fclose($owner);
            $joined = $this->reap($relayPid);
            if (!$joined) {
                throw new WorkflowClaimAborted('Activity relay stop could not be confirmed.');
            }
            if ($callbackPid !== null) {
                if (posix_kill($callbackPid, 0)) {
                    throw new WorkflowClaimAborted('Activity callback stop could not be confirmed.');
                }
                $stopped?->__invoke();
            }
        }
    }

    /**
     * @param array<string, mixed> $message
     * @param Closure(array<array-key, mixed>, float): mixed $heartbeat
     */
    private function report(array $message, Closure $heartbeat): PendingQuestion
    {
        $details = $this->decode($message);
        if (!is_array($details)) {
            throw new WorkflowClaimAborted('Activity IPC heartbeat details are not an array.');
        }
        $secondsAgo = max(0.0, hrtime(true) / 1e9 - $this->sentAt($message));

        return new PendingQuestion(static fn (): mixed => $heartbeat($details, $secondsAgo));
    }

    /** @param array<string, mixed> $message */
    private function sentAt(array $message): float
    {
        return is_int($message['at'] ?? null) ? $message['at'] / 1e9 : throw new WorkflowClaimAborted('Activity IPC returned a message without its time.');
    }

    /** @param array<string, mixed> $message */
    private function failure(array $message): ActivityExecutionFailure
    {
        if (!is_string($message['message'] ?? null) || !is_string($message['type'] ?? null)
            || !is_bool($message['encoding'] ?? null) || !is_bool($message['cancelled'] ?? null)
            || !is_bool($message['invalid_report'] ?? null) || !is_bool($message['storage_admission_failure'] ?? null)
            || !is_bool($message['non_retryable'] ?? null)
            || (isset($message['stack_trace']) && !is_string($message['stack_trace']))
            || (isset($message['diagnostics']) && !is_array($message['diagnostics']))
            || (isset($message['details']) && !is_array($message['details']))
            || (isset($message['causes']) && ActivityFailureCauses::fromWire($message['causes']) === null)
            || !array_key_exists('timeout_kind', $message)
            || ($message['timeout_kind'] !== null && !in_array($message['timeout_kind'],
                ['heartbeat', 'start_to_close', 'schedule_to_close'], true))) {
            throw new WorkflowClaimAborted('Activity IPC returned malformed failure metadata.');
        }

        $details = null;
        if (isset($message['details'])) {
            try {
                $details = $this->codec->decodeEnvelope($message['details']);
            } catch (CodecException $error) {
                throw new WorkflowClaimAborted('Activity IPC returned malformed failure details.', previous: $error);
            }
        }

        $localFailureDetails = $message['local_failure_details'] ?? null;
        if ($localFailureDetails !== null && (!$this->local || !LocalActivityFailureDetails::fits($localFailureDetails))) {
            throw new WorkflowClaimAborted('Activity IPC returned malformed local failure details.');
        }

        return new ActivityExecutionFailure($message['message'], $message['type'], $message['encoding'],
            $message['cancelled'], $message['invalid_report'], $message['timeout_kind'], $message['storage_admission_failure'],
            $message['stack_trace'] ?? null, $message['diagnostics'] ?? null, $message['non_retryable'], $details, $localFailureDetails,
            ActivityFailureCauses::fromWire($message['causes'] ?? []) ?? []);
    }

    /** @param resource $owner
     *  @param Closure(Closure(array<array-key, mixed>): mixed): mixed $callback
     */
    private function relay($owner, Closure $callback): never
    {
        $this->resetSignals();
        $callbackPid = null;
        $task = null;
        try {
            [$task, $child] = $this->socketPair();
            $callbackPid = pcntl_fork();
            if ($callbackPid === -1) {
                fclose($child);
                throw new WorkflowClaimAborted('Could not start the isolated activity callback.');
            }
            if ($callbackPid === 0) {
                fclose($owner);
                fclose($task);
                $this->callback($child, $callback);
            }
            fclose($child);
            if (!posix_setpgid($callbackPid, $callbackPid)) {
                throw new WorkflowClaimAborted('Could not isolate the activity process group.');
            }
            $this->writeFrame($owner, ['kind' => 'started', 'callback_pid' => $callbackPid]);
            stream_set_blocking($owner, false);
            stream_set_blocking($task, false);
            $toOwner = $toTask = '';
            $taskClosed = false;
            while (true) {
                if ($taskClosed && $toOwner === '') {
                    break;
                }
                $read = $write = $except = [];
                if (strlen($toTask) < self::RELAY_BUFFER_BYTES) {
                    $read[] = $owner;
                }
                if (!$taskClosed && strlen($toOwner) < self::RELAY_BUFFER_BYTES) {
                    $read[] = $task;
                }
                if ($toOwner !== '') {
                    $write[] = $owner;
                }
                if (!$taskClosed && $toTask !== '') {
                    $write[] = $task;
                }
                if (@stream_select($read, $write, $except, 0, 50000) === false) {
                    continue;
                }
                foreach ($read as $stream) {
                    $chunk = fread($stream, 8192);
                    if ($chunk === false || ($chunk === '' && feof($stream))) {
                        if ($stream === $owner) {
                            break 2; // The worker is gone. Never leave its callback running.
                        }
                        $taskClosed = true;
                        continue;
                    }
                    if ($stream === $owner) {
                        $toTask .= $chunk;
                    } else {
                        $toOwner .= $chunk;
                    }
                }
                foreach ($write as $stream) {
                    $pending = $stream === $owner ? $toOwner : $toTask;
                    $written = @fwrite($stream, $pending);
                    if ($written === false) {
                        break 2;
                    }
                    if ($stream === $owner) {
                        $toOwner = substr($toOwner, $written);
                    } else {
                        $toTask = substr($toTask, $written);
                    }
                }
            }
        } catch (Throwable) {
            // EOF is an unsafe claim, never an invented callback success.
        } finally {
            if (is_int($callbackPid) && $callbackPid > 0) {
                @posix_kill(-$callbackPid, SIGKILL);
                @posix_kill($callbackPid, SIGKILL);
                $this->reap($callbackPid);
            }
            if (is_resource($task)) {
                fclose($task);
            }
            fclose($owner);
        }
        $this->stopFork();
    }

    /** @param resource $socket
     *  @param Closure(Closure(array<array-key, mixed>): mixed): mixed $callback
     */
    private function callback($socket, Closure $callback): never
    {
        self::$activityProcess = true;
        $this->resetSignals();
        // exit() and fatal errors in the handler skip stopFork() below, and PHP would then run destructors.
        // Shutdown functions still run. This one adds itself again to come after the handler's own, and it
        // holds the socket, because the relay kills this process once that closes.
        register_shutdown_function(function () use ($socket): void {
            register_shutdown_function(function () use ($socket): void {
                fclose($socket);
                $this->stopFork();
            });
        });
        $encoding = false;
        try {
            $this->requireMessage($socket, 'begin');
            $result = $callback(function (array $details) use ($socket): mixed {
                $this->writeFrame($socket, ['kind' => 'heartbeat', 'at' => hrtime(true), 'value' => $this->codec->envelope($details)]);

                return $this->decode($this->requireMessage($socket, 'heartbeat_reply'));
            });
            $this->writeFrame($socket, ['kind' => 'ended', 'at' => hrtime(true)]);
            $encoding = true;
            $this->writeFrame($socket, ['kind' => 'result', 'value' => $this->codec->envelope($result)]);
        } catch (Throwable $error) {
            try {
                $this->writeFrame($socket, $this->failureFrame($error, $encoding));
            } catch (FailureReportRefused) {
                try {
                    $this->writeFrame($socket, ['kind' => 'report_refused']);
                } catch (Throwable) {
                    // The owning worker has abandoned this claim.
                }
            } catch (Throwable) {
                // The owning worker has abandoned this claim or the frame is invalid.
            }
        } finally {
            fclose($socket);
        }
        $this->stopFork();
    }

    /** The failure of an activity that ran in this process, in the form of one from a process of its own. */
    public function failureOf(Throwable $error): ActivityExecutionFailure
    {
        return $this->failure($this->failureFrame($error, false));
    }

    /** @return array<string, mixed> */
    private function failureFrame(Throwable $error, bool $encoding): array
    {
        $classification = $encoding || $error instanceof InvalidLocalActivityReport
            || $error instanceof ActivityCancelled || $error instanceof LocalActivityTimedOut
            ? null : ActivityFailureClassification::fromThrowable($error);
        $typed = $classification?->cause;
        $message = $encoding ? UnencodableStep::ofResult($error) : ($typed?->getMessage() ?? $error->getMessage());
        $invalid = $error instanceof InvalidLocalActivityReport;
        $details = null;
        $localFailureDetails = null;
        if ($this->local) {
            $localFailureDetails = LocalActivityFailureDetails::encode($this->codec, $typed?->details);
        } elseif ($typed?->details !== null) {
            try {
                $details = $this->codec->envelope($typed->details);
            } catch (CodecException) {
                // The typed failure can still be reported without optional details.
            }
        }
        $body = (new FailureReportLimiter(new FailureReportLimits()))->activityEnvelope([
            'kind' => 'failure',
            'failure' => ['message' => $message, 'type' => $typed->failureType ?? $error::class,
                'stack_trace' => $error->getTraceAsString(), 'non_retryable' => $classification->nonRetryable ?? false,
                ...($details === null ? [] : ['details' => $details]),
                // The owning worker bounds the list again under the Server's descriptor.
                'causes' => $encoding || $invalid || $error instanceof ActivityCancelled
                    || $error instanceof LocalActivityTimedOut
                    ? [] : ActivityFailureCauses::bound(ActivityFailureCauses::chain($typed ?? $error))],
            'encoding' => $encoding, 'cancelled' => !$invalid && $error instanceof ActivityCancelled,
            'invalid_report' => $invalid,
            'timeout_kind' => !$invalid && $error instanceof LocalActivityTimedOut ? $error->timeoutKind : null,
            'storage_admission_failure' => $error instanceof ServerException && $error->isStorageAdmissionFailure(),
            // The local envelope has a separate negotiated limit. The IPC request budget still includes it.
            ...($localFailureDetails === null ? [] : ['local_failure_details' => $localFailureDetails]),
        ]);
        $failure = $body['failure'];
        unset($body['failure']);

        return $failure + $body;
    }

    private function resetSignals(): void
    {
        foreach ([SIGHUP, SIGPIPE, SIGCHLD] as $signal) {
            pcntl_signal($signal, $signal === SIGPIPE ? SIG_IGN : SIG_DFL);
        }
        // Systemd and a terminal send these to every process of the worker. The worker alone decides whether the
        // activity may finish (sdk-php#831). A handler, unlike SIG_IGN, isn't passed on to programs the activity starts.
        foreach ([SIGINT, SIGTERM] as $signal) {
            pcntl_signal($signal, static function (): void {});
        }
    }

    /** Whether the current process was started for one activity. */
    public static function isActivityProcess(): bool
    {
        return self::$activityProcess;
    }

    private function stopFork(): never
    {
        // Destructors would close connections this process shares with the worker, such as its DB session.
        posix_kill(getmypid(), SIGKILL);
        throw new \LogicException('Could not stop the forked activity process.');
    }

    private function reap(int $pid): bool
    {
        for ($phase = 0; $phase < 2; ++$phase) {
            $deadline = hrtime(true) / 1e9 + 2;
            do {
                $result = pcntl_waitpid($pid, $status, WNOHANG);
                if ($result === $pid || ($result === -1 && !posix_kill($pid, 0))) {
                    return true;
                }
                if ($result === -1 && pcntl_get_last_error() !== PCNTL_EINTR) {
                    return false;
                }
                usleep(10000);
            } while (hrtime(true) / 1e9 < $deadline);
            @posix_kill($pid, SIGKILL);
        }

        return false;
    }

    /** @return array{resource, resource} */
    private function socketPair(): array
    {
        $sockets = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        if ($sockets === false) {
            throw new WorkflowClaimAborted('Could not open the activity IPC socket.');
        }

        return $sockets;
    }

    /** @param resource $socket
     *  @param array<string, mixed> $message
     */
    private function writeFrame($socket, array $message): void
    {
        $failure = in_array($message['kind'] ?? null, ['failure', 'report_refused'], true);
        $body = $failure ? JsonDocument::encode($message) : json_encode($message, JSON_THROW_ON_ERROR);
        if (strlen($body) > ($failure ? FailureReportLimits::REQUEST_BYTES : $this->maxFrameBytes)) {
            throw new WorkflowClaimAborted('Activity IPC exceeded its finite frame bound.');
        }
        $frame = pack('N', strlen($body)).$body;
        $offset = 0;
        while ($offset < strlen($frame)) {
            $written = @fwrite($socket, substr($frame, $offset));
            if ($written === false || ($written === 0 && feof($socket))) {
                throw new WorkflowClaimAborted('Activity IPC write failed.');
            }
            if ($written === 0) {
                $read = $except = [];
                $write = [$socket];
                @stream_select($read, $write, $except, 0, 50000);
            }
            $offset += $written;
        }
    }

    /** @param resource $socket
     *  @return array<string, mixed>
     */
    private function requireMessage($socket, string $kind): array
    {
        $buffer = '';
        while (($message = $this->takeFrame($buffer)) === null) {
            $chunk = fread($socket, 8192);
            if ($chunk === false || ($chunk === '' && feof($socket))) {
                throw new WorkflowClaimAborted('Activity IPC owner closed the attempt.');
            }
            $buffer .= $chunk;
        }
        if ($message['kind'] !== $kind || $buffer !== '') {
            throw new WorkflowClaimAborted('Activity IPC received an unexpected command.');
        }

        return $message;
    }

    private function receiveFrameBytes(): int
    {
        return max($this->maxFrameBytes, FailureReportLimits::REQUEST_BYTES);
    }

    /** @return array<string, mixed>|null */
    private function takeFrame(string &$buffer): ?array
    {
        if (strlen($buffer) < 4) {
            return null;
        }
        $prefix = unpack('Nlength', substr($buffer, 0, 4));
        $length = $prefix['length'] ?? 0;
        if (!is_int($length) || $length < 1 || $length > $this->receiveFrameBytes()) {
            throw new WorkflowClaimAborted('Activity IPC received an invalid frame length.');
        }
        if (strlen($buffer) < $length + 4) {
            return null;
        }
        try {
            $message = json_decode(substr($buffer, 4, $length), true, flags: JSON_THROW_ON_ERROR);
        } catch (Throwable $error) {
            throw new WorkflowClaimAborted('Activity IPC received invalid JSON.', previous: $error);
        }
        $buffer = substr($buffer, $length + 4);
        if (!is_array($message) || array_is_list($message) || !is_string($message['kind'] ?? null)) {
            throw new WorkflowClaimAborted('Activity IPC received a malformed message.');
        }

        $failure = in_array($message['kind'], ['failure', 'report_refused'], true);
        if ($length > ($failure ? FailureReportLimits::REQUEST_BYTES : $this->maxFrameBytes)) {
            throw new WorkflowClaimAborted('Activity IPC exceeded its original payload frame bound.');
        }

        return $message;
    }

    /** @param array<string, mixed> $message */
    private function decode(array $message): mixed
    {
        if (!is_array($message['value'] ?? null) || array_is_list($message['value'])) {
            throw new WorkflowClaimAborted('Activity IPC returned an invalid typed envelope.');
        }

        try {
            return $this->codec->decodeEnvelope($message['value']);
        } catch (Throwable $error) {
            throw new WorkflowClaimAborted('Activity IPC returned invalid typed bytes.', previous: $error);
        }
    }
}
