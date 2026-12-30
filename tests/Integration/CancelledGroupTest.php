<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\DeferredWorkflowOperation;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A cancellation comes before or while a group runs: every pair of members, every place, every way to cancel. */
final class CancelledGroupTest extends TestCase
{
    private const KINDS = ['activity', 'local activity', 'timer', 'child', 'condition'];
    private const SLOW = 5;

    private static string $log;

    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    /** @return iterable<string, array{bool, string}> */
    public static function settings(): iterable
    {
        foreach ([true, false] as $localCleanup) {
            foreach (['in a scope', 'in a shield', 'in a scope in a shield'] as $place) {
                yield $place.($localCleanup ? ', cleanup with local activities' : '') => [$localCleanup, $place];
            }
        }
    }

    #[DataProvider('settings')]
    public function testEachStepAndCleanupRunsOnce(bool $localCleanup, string $place): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        self::$log = (string) tempnam(sys_get_temp_dir(), 'group');
        $queue = 'group-'.bin2hex(random_bytes(6));
        for ($process = 0; $process < 10; ++$process) {
            $this->startWorker($url, $queue, $localCleanup);
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $waiting = $expected = $seen = $open = [];
        foreach (self::cases() as $name => $case) {
            $waiting[$name] = $case;
            $expected[$name] = self::expected($place, ...$case);
        }
        $until = microtime(true) + 400;
        while (($waiting !== [] || $open !== []) && microtime(true) < $until) {
            while ($waiting !== [] && count($open) < 50) {
                $name = array_key_first($waiting);
                $id = $queue.'-'.count($seen).'-'.count($waiting);
                $client->startWorkflow('group', $id, $queue, [$id, $localCleanup, $place, ...$waiting[$name]]);
                $open[$name] = ['id' => $id, 'case' => $waiting[$name], 'cancelled' => false];
                unset($waiting[$name]);
            }
            foreach ($open as $name => ['id' => $id, 'case' => [$first, $second, $by, $when], 'cancelled' => $cancelled]) {
                $log = file(self::$log, FILE_IGNORE_NEW_LINES) ?: [];
                $ready = array_values(preg_grep("/^{$id} ready /", $log) ?: [])[0] ?? null;
                if ($ready !== null && $by !== 'the workflow' && !$cancelled) {
                    [, , $scope, $at] = explode(' ', $ready);
                    $begun = count(array_unique(preg_grep("/^{$id} ran member /", $log) ?: []));
                    if (microtime(true) - (float) $at > ($when === 'before it' ? 1 : 2) && $begun >= self::beginning($first[0], $second[0], $when)) {
                        $open[$name]['cancelled'] = true;
                        try {
                            $by === 'a client' ? $client->cancelWorkflow($id, 'stop', cleanupTimeoutSeconds: 600)
                                : $client->updateWorkflow($id, 'stop', [$scope], 'accepted', 1);
                            if ($when === 'before it') {
                                $client->signalWorkflow($id, 'cancelled');
                            }
                        } catch (ServerException) {
                            // The run has failed already, and the comparison shows it.
                        }
                    }
                }
                $run = $client->describeWorkflow($id);
                if (!in_array($run->status, ['completed', 'failed', 'cancelled'], true)) {
                    continue;
                }
                $seen[$name] = $run->status.self::calls($id, file(self::$log, FILE_IGNORE_NEW_LINES) ?: []).', replayed: '.self::replay($client->exportPortableWorkflowHistory($id, (string) $run->runId));
                if ($seen[$name] !== $expected[$name]) {
                    $seen[$name] .= self::history($client, $id, (string) $run->runId);
                }
                unset($open[$name]);
            }
            usleep(200_000);
        }
        foreach ([...$open, ...$waiting] as $name => $case) {
            $seen[$name] = 'stands still'.self::calls($case['id'] ?? 'none', file(self::$log, FILE_IGNORE_NEW_LINES) ?: [])
                .(isset($case['id']) ? self::history($client, $case['id'], (string) $client->describeWorkflow($case['id'])->runId) : '');
        }
        ksort($seen);
        ksort($expected);
        self::assertSame($expected, $seen);
    }

    /** @return iterable<string, array{array{string, int}, array{string, int}, string, string}> */
    private static function cases(): iterable
    {
        foreach (self::KINDS as $i => $first) {
            foreach (self::KINDS as $j => $second) {
                foreach (['the workflow', 'an update', 'a client'] as $by) {
                    if ($i <= $j) {
                        yield "{$first} and {$second}, {$by} cancels before it" => [[$first, self::SLOW], [$second, self::SLOW], $by, 'before it'];
                    }
                    if ($i <= $j && $by !== 'the workflow') {
                        yield "{$first} and {$second}, {$by} cancels while both run" => [[$first, self::SLOW], [$second, self::SLOW], $by, 'while both run'];
                    }
                    if ($by !== 'the workflow') {
                        yield "{$first} and {$second}, {$by} cancels when the first has ended" => [[$first, 0], [$second, self::SLOW], $by, 'when the first has ended'];
                    }
                }
            }
        }
    }

    /** How many activities have to begin before the cancellation. All workers can be busy, so that takes a while. */
    private static function beginning(string $first, string $second, string $when): int
    {
        $activities = count(array_intersect([$first, $second], ['activity', 'local activity']));

        return match ($when) {
            'before it' => 0,
            'while both run' => $first === 'local activity' && $second === 'local activity' ? 1 : $activities,
            default => $activities,
        };
    }

    /**
     * @param array{string, int} $first
     * @param array{string, int} $second
     */
    private static function expected(string $place, array $first, array $second, string $by, string $when): string
    {
        $kinds = [$first[0], $second[0]];
        $ran = [];
        $shielded = $place === 'in a shield' || ($place === 'in a scope in a shield' && $by === 'a client');
        foreach ([$first, $second] as $i => [$kind]) {
            if (in_array($kind, ['activity', 'local activity'], true) && ($shielded || $when !== 'before it')
                // Local activities run one after the other, so the second one hasn't started yet. An update waits for both.
                && ($shielded || $by === 'an update' || $when !== 'while both run' || $i === 0 || $kinds !== ['local activity', 'local activity'])) {
                $ran[] = 'member '.($i + 1);
            }
        }
        $ran = [...$ran, ...($place === 'in a scope in a shield' && $by === 'a client' ? [] : ['scope cleanup']), 'last'];

        return ($by === 'a client' ? 'cancelled' : 'completed').': '.implode(', ', $ran).', replayed: '.($by === 'a client' ? 'cancelled' : 'completed');
    }

    /** @param list<string> $log */
    private static function calls(string $id, array $log): string
    {
        $calls = array_map(static fn (string $line): string => substr($line, strlen("{$id} ran ")), preg_grep("/^{$id} ran /", $log) ?: []);
        // An activity right after $scope->cancel() is scheduled and cancelled in one task, so it can have begun.
        foreach (preg_grep("/^{$id} can begin /", array_unique($log)) ?: [] as $line) {
            $begun = array_search(substr($line, strlen("{$id} can begin ")), $calls, true);
            if ($begun !== false) {
                unset($calls[$begun]);
            }
        }
        usort($calls, static fn (string $a, string $b): int => [!str_starts_with($a, 'member'), $a === 'last', $a] <=> [!str_starts_with($b, 'member'), $b === 'last', $b]);
        $failed = array_unique(array_map(static fn (string $line): string => substr($line, strlen($id)), preg_grep("/^{$id} failed /", $log) ?: []));

        return ': '.implode(', ', [...$calls, ...$failed]);
    }

    private static function history(Client $client, string $id, string $run): string
    {
        $events = '';
        foreach ($client->iterateWorkflowHistory($id, $run) as $event) {
            $events .= "\n    {$event['timestamp']} {$event['event_type']} ".($event['payload']['sequence'] ?? '');
        }

        return $events;
    }

    private static function replay(string $export): string
    {
        try {
            $result = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(self::workflow(...), $export, 'queue');
        } catch (WorkflowCancelled) {
            return 'cancelled';
        } catch (\Throwable $error) {
            return $error->getMessage();
        }
        $last = $result->commands[array_key_last($result->commands) ?? 0]['type'] ?? null;

        return $last === 'complete_workflow' ? 'completed' : json_encode([$last, $result->terminalFailure?->getMessage()], JSON_THROW_ON_ERROR);
    }

    /**
     * @param array{string, int} $first
     * @param array{string, int} $second
     */
    public static function workflow(WorkflowContext $context, string $id, bool $localCleanup, string $place, array $first, array $second, string $by, string $when): string
    {
        $mark = static fn (string $name): mixed => $localCleanup ? $context->localActivity('mark', ["{$id} ran {$name}", 0]) : $context->activity('mark', ["{$id} ran {$name}", 0]);
        $group = static function (CancellationScope $scope) use ($context, $id, $first, $second, $by, $when): void {
            $say = static fn (): mixed => self::say("{$id} ready {$scope->id} ".microtime(true));
            if ($by === 'the workflow') {
                $scope->cancel('enough');
                foreach ([$first, $second] as $i => [$kind]) {
                    if ($kind === 'activity' && !$context->isShieldedFrom($scope->id)) {
                        self::say("{$id} can begin member ".($i + 1));
                    }
                }
            } elseif ($when === 'before it') {
                $say();
                $context->cancellationShield(static fn (): mixed => $context->waitCondition(static fn (): bool => $context->signals('cancelled') !== [], 'cancelled'));
            } else {
                $say();
            }
            $context->all([self::member($context, $first, "{$id} ran member 1"), self::member($context, $second, "{$id} ran member 2")]);
        };
        $scope = static fn (bool $shield): mixed => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $mark, $group, $shield, $by): void {
            try {
                $shield ? $context->cancellationShield(static fn (): mixed => $group($scope)) : $group($scope);
                $context->sleep($by === 'a client' && $context->isCancellationShielded() ? 1 : 60);
            } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn (): mixed => $mark('scope cleanup'));
                throw $cancelled;
            }
        });
        try {
            try {
                $place === 'in a scope in a shield' ? $context->cancellationShield(static fn (): mixed => $scope(false)) : $scope($place === 'in a shield');
            } catch (WorkflowCancelled $cancelled) {
                if ($by === 'a client') {
                    throw $cancelled;
                }
            }
            if ($by === 'a client') {
                $context->sleep(600);
            }
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $mark('last'));
            throw $cancelled;
        }
        $mark('last');

        return 'done';
    }

    /** @param array{string, int} $member */
    private static function member(WorkflowContext $context, array $member, string $mark): DeferredWorkflowOperation|\Closure
    {
        [$kind, $seconds] = $member;

        return match ($kind) {
            'activity' => $context->deferActivity('mark', [$mark, $seconds]),
            'local activity' => static fn (): mixed => $context->localActivity('mark', [$mark, $seconds]),
            'timer' => $context->deferTimer(max(1, $seconds)),
            'child' => $context->deferChildWorkflow('sleeper', [$seconds]),
            default => $context->deferCondition(static fn (): bool => $seconds === 0, 'never', self::SLOW),
        };
    }

    private static function say(string $line): void
    {
        file_put_contents(self::$log ?? '/dev/null', $line."\n", FILE_APPEND);
    }

    private function startWorker(string $url, string $queue, bool $processes): void
    {
        $process = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $process);
        if ($process !== 0) {
            $this->workers[] = $process;

            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                diagnosticListener: static function (string $event, array $context): void {
                    $error = $context['exception'] ?? null;
                    if ($event !== 'worker.handler_failed' || $error instanceof WorkflowCancelled) {
                        return;
                    }
                    $message = $error instanceof \Throwable ? $error->getMessage() : (string) ($context['message'] ?? '');
                    $id = $context['workflow_id'] ?? 'unknown';
                    self::say("{$id} failed {$message}");
                }, activityProcesses: $processes);
            $worker->registerWorkflow('group', self::workflow(...));
            $worker->registerWorkflow('sleeper', static fn (WorkflowContext $context, int $seconds): mixed => $seconds > 0 ? $context->sleep($seconds) : null);
            $worker->declareSignal('group', 'cancelled', static fn (): mixed => null);
            $worker->registerUpdate('group', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'by update'));
            $worker->registerActivity('mark', static function (ActivityContext $context, string $mark, int $seconds): void {
                self::say($mark);
                for ($end = microtime(true) + $seconds; microtime(true) < $end; usleep(200_000)) {
                    $context->heartbeat();
                }
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
