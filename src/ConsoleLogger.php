<?php

declare(strict_types=1);

namespace DurableWorkflow;

use DurableWorkflow\Exception\DurableWorkflowException;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Psr\Log\LogLevel;
use Psr\Log\NullLogger;
use Throwable;

/**
 * Writes what a worker does to the console, one line per message.
 *
 * A client or worker on the command line uses it when it got no logger. A worker with a diagnostic listener
 * doesn't, and neither does code that runs under PHPUnit. Of the worker's own messages it shows its start and
 * stop, warnings and errors. Pass a `Psr\Log\NullLogger` to turn it off.
 */
final class ConsoleLogger extends AbstractLogger
{
    private const HIDDEN = [LogLevel::INFO, LogLevel::DEBUG, LogLevel::NOTICE];

    /** @var resource|\Closure(string): void|null */
    private $stream;
    private ?string $lastFailure = null;
    private float $lastFailureAt = 0.0;

    /** @param resource|\Closure(string): void|null $stream Where the lines go: standard error by default. */
    public function __construct($stream = null)
    {
        $this->stream = $stream;
    }

    /** @internal The logger of a client or worker that got none: a console tells its user, a web request or a test doesn't. */
    public static function fallback(): LoggerInterface
    {
        return \PHP_SAPI === 'cli' && !defined('PHPUNIT_COMPOSER_INSTALL') ? new self() : new NullLogger();
    }

    /**
     * @param mixed $level
     * @param string|\Stringable $message
     * @param array<array-key, mixed> $context
     */
    public function log($level, $message, array $context = []): void
    {
        $event = (string) $message;
        $text = str_starts_with($event, 'worker.') ? $this->describe($event, $level, $context) : $event.$this->ids($context);
        if ($text === null || $this->isRepeated($event, $context)) {
            return;
        }
        $level = is_string($level) ? $level : 'info';
        $label = in_array($level, self::HIDDEN, true) ? '' : strtoupper($level).' ';
        if ($this->stream instanceof \Closure) {
            ($this->stream)(date('H:i:s').' '.$label.$text);

            return;
        }
        $this->stream ??= defined('STDERR') ? STDERR : fopen('php://stderr', 'w');
        if (is_resource($this->stream)) {
            @fwrite($this->stream, date('H:i:s').' '.$label.$text.PHP_EOL);
        }
    }

    /**
     * A request that keeps failing is tried every few seconds. Its message comes back every 10 seconds.
     *
     * @param array<array-key, mixed> $context
     */
    private function isRepeated(string $event, array $context): bool
    {
        $exception = $context['exception'] ?? null;
        $failure = $exception instanceof Throwable ? $exception->getMessage() : $context['message'] ?? null;
        if (!in_array($event, ['worker.retrying', 'worker.transient_failure', 'worker.outage_persisting', 'worker.token_refused'], true) || !is_string($failure)) {
            return false;
        }
        $now = microtime(true);
        if ($this->lastFailure === $failure && $now - $this->lastFailureAt < 10) {
            return true;
        }
        $this->lastFailure = $failure;
        $this->lastFailureAt = $now;

        return false;
    }

    /** @param array<array-key, mixed> $context */
    private function describe(string $event, mixed $level, array $context): ?string
    {
        $exception = $context['exception'] ?? null;
        $error = $exception instanceof Throwable ? self::oneLine($exception->getMessage()) : null;
        switch ($event) {
            case 'worker.registered':
                $queue = self::text($context['task_queue'] ?? '');
                $server = self::text($context['server'] ?? '');
                $namespace = self::text($context['namespace'] ?? '');

                return "Registered and polling: runtime={$server} namespace={$namespace} queue={$queue}"
                    .' workflows=['.self::names($context['workflow_types'] ?? []).']'
                    .' activities=['.self::names($context['activity_types'] ?? []).']. Press Ctrl+C to stop.';
            case 'worker.shutdown_requested':
                return 'Stopping. The worker finishes its current request or task first.';
            case 'worker.stopped':
                return 'Worker stopped.';
            case 'worker.token_refused':
                return self::text($context['message'] ?? 'The Server refused the worker\'s token.');
            case 'worker.reregistering':
                $delay = is_numeric($context['delay_seconds'] ?? null) ? (int) ceil((float) $context['delay_seconds']) : 0;

                return self::text($context['message'] ?? 'Registering again.').($delay > 0 ? " Waiting {$delay} seconds first." : '');
            case 'worker.activity_unknown':
                return 'Activity "'.self::text($context['activity_type'] ?? '').'": '.self::text($context['message'] ?? '').$this->ids($context);
            case 'worker.outcome_unpublished':
                $activity = self::text($context['activity_type'] ?? '');
                $what = $activity === '' ? 'A workflow task' : "Activity \"{$activity}\"";
                $next = ($context['task_kind'] ?? null) === 'workflow' ? 'If it didn\'t arrive, a worker gets the workflow task again'.($activity === '' ? '.' : ', and the activity runs again.')
                    : 'If it didn\'t arrive, the Server counts the attempt as failed, and the retry policy decides whether the activity runs again.';

                return "{$what} finished, but the Server didn't confirm its result: ".($error ?? 'unknown error')." {$next}".$this->ids($context);
            case 'worker.task_unfinished':
                $of = isset($context['activity_type']) ? 'activity "'.self::text($context['activity_type']).'"'
                    : 'workflow "'.self::text($context['workflow_type'] ?? '').'"';

                return "The worker couldn't finish a task of {$of}: ".($error ?? 'unknown error').' The Server hands it out again.'.$this->ids($context);
            case 'worker.out_of_memory':
                $of = isset($context['activity_type']) ? 'activity "'.self::text($context['activity_type']).'"'
                    : 'workflow "'.self::text($context['workflow_type'] ?? '').'"';

                return "The worker ran out of memory in a task of {$of}. ".self::text($context['message'] ?? '').$this->ids($context);
            case 'worker.steps_not_started':
                $steps = is_array($context['steps'] ?? null) ? implode(', ', array_map(self::text(...), $context['steps'])) : '';

                return 'Workflow "'.self::text($context['handler'] ?? '')."\" ended with that error before it started what it had prepared: {$steps}."
                    .' If your code never starts it, await it with all() or select().'.$this->ids($context);
            case 'worker.limit_reached':
                return 'The worker reached its limit '.self::text($context['limit'] ?? '').' and stops.';
            case 'worker.retrying':
            case 'worker.transient_failure':
                return 'Request failed'.(isset($context['operation']) ? ' ('.self::text($context['operation']).')' : '').': '
                    .($error ?? 'unknown error').' Trying again.';
        }
        if (in_array($level, self::HIDDEN, true)) {
            return null;
        }
        $handler = self::text(match ($context['handler_kind'] ?? null) {
            'activity' => $context['activity_type'] ?? $context['handler'] ?? '',
            'workflow' => $context['workflow_type'] ?? $context['handler'] ?? '',
            default => $context['handler'] ?? '',
        });
        $what = $event === 'worker.handler_failed'
            ? ucfirst(self::text($context['handler_kind'] ?? 'task')).($handler === '' ? '' : " \"{$handler}\"").' failed'
            : $event;
        $details = array_filter([self::text($context['message'] ?? ''), $error ?? '', isset($context['reason']) && $error === null ? self::text($context['reason']) : '']);
        $where = $exception instanceof Throwable && !$exception instanceof DurableWorkflowException
            ? ' ('.$exception::class.' in '.$exception->getFile().':'.$exception->getLine().')' : '';

        return $what.($details === [] ? '' : ': '.implode(' ', array_unique($details))).$where.$this->ids($context);
    }

    /** @param array<array-key, mixed> $context */
    private function ids(array $context): string
    {
        $ids = [];
        foreach (['workflow_id' => 'workflow', 'run_id' => 'run', 'attempt_number' => 'attempt'] as $key => $label) {
            $value = self::text($context[$key] ?? '');
            if ($value !== '') {
                $ids[] = "{$label} {$value}";
            }
        }

        return $ids === [] ? '' : ' ['.implode(', ', $ids).']';
    }

    private static function names(mixed $names): string
    {
        return is_array($names) ? implode(', ', array_map(self::text(...), $names)) : '';
    }

    private static function text(mixed $value): string
    {
        return is_scalar($value) || $value instanceof \Stringable ? self::oneLine((string) $value) : '';
    }

    private static function oneLine(string $text): string
    {
        return trim((string) preg_replace('/\s+/u', ' ', $text));
    }
}
