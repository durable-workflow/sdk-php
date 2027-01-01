<?php

declare(strict_types=1);

use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** Programs as data: a list of steps such as ['t' => 'act', 'k' => 3]. The same seed always gives the same program. */
final class Program
{
    private const PLAIN = ['act', 'act', 'sleep', 'child', 'wait', 'twait', 'side', 'ver', 'patch', 'local', 'memo', 'all', 'all', 'race', 'race', 'race', 'start', 'start', 'join', 'join', 'saga'];
    private const NESTED = ['scope', 'scope', 'guard', 'guard', 'guard', 'shield', 'shield', 'undo', 'undo', 'cut', 'cut', 'left', 'left', 'inner'];
    /** What select() takes, in both orders. */
    private const PAIRS = ['ta', 'at', 'tk', 'kt', 'tc', 'ct', 'tg', 'gt', 'ck', 'kc', 'gk', 'kg'];

    private int $id = 0;

    private function __construct(private readonly \Random\Randomizer $random, private readonly string $mix) {}

    /** @return array{seed: int, steps: list<array<string, mixed>>, clean: list<array<string, mixed>>} */
    public static function of(int $seed, string $mix): array
    {
        $made = new self(new \Random\Randomizer(new \Random\Engine\Mt19937($seed)), $mix);

        return ['seed' => $seed, 'steps' => $made->steps(2, 5, 12), 'clean' => $made->steps(1, 1, 4, true)];
    }

    /** @return list<array<string, mixed>> */
    private function steps(int $depth, int $least, int $most, bool $cleanup = false): array
    {
        return array_map(fn (): array => $this->step($depth, $cleanup), range(1, $this->random->getInt($least, $most)));
    }

    /** @return array<string, mixed> */
    private function step(int $depth, bool $cleanup): array
    {
        $kinds = $depth === 0 ? self::PLAIN : [...self::PLAIN, ...self::NESTED];
        if ($this->mix === 'handles') {
            $kinds = [...array_fill(0, 12, 'start'), ...array_fill(0, 12, 'join'), ...array_fill(0, 12, 'race'), ...$kinds];
        } elseif ($this->mix === 'scopes' && $depth > 0) {
            $kinds = [...self::NESTED, ...self::NESTED, ...$kinds];
        }
        // A cleanup waits for no signal, so that it ends in its time.
        $kinds = $cleanup ? array_values(array_diff($kinds, ['wait'])) : $kinds;
        $k = ++$this->id;
        $t = $this->pick($kinds);
        $steps = fn (int $most): array => $this->steps($depth - 1, 1, $most, $cleanup);

        return ['t' => $t, 'k' => $k, 'o' => $this->random->getInt(0, 999)] + match ($t) {
            'wait', 'twait' => ['n' => $this->random->getInt(1, 3)],
            'all' => ['m' => array_map(fn (): string => $this->pick(['a', 'a', 'c', 't', 'k']), range(1, $this->random->getInt(2, 4))),
                'policy' => $this->pick([null, null, 'cancel_remaining', 'settle']), 'nest' => $this->random->getInt(0, 4) === 0],
            'race' => ['p' => $this->pick(self::PAIRS), 'n' => $this->random->getInt(1, 3), 'then' => $this->pick(['go on', 'await', 'await', 'cancel', 'keep'])],
            'start' => ['await' => $this->random->getInt(0, 1) === 1, 'shield' => $this->random->getInt(0, 3) === 0],
            'join' => ['shield' => $this->random->getInt(0, 3) === 0],
            'scope' => ['b' => $steps(3), 'shieldParent' => $this->random->getInt(0, 4) === 0],
            'guard' => ['b' => $steps(3), 'c' => $this->steps(0, 1, 3, true), 'in' => $this->random->getInt(0, 3) === 0, 'wrap' => $this->random->getInt(0, 3) === 0],
            'shield' => ['b' => $steps(2)],
            'undo' => ['b' => $steps(2), 'c' => $steps(2), 'first' => $this->random->getInt(0, 1) === 1],
            'cut' => ['w' => $this->pick(['act', 'child', 'all', 'race', 'start']), 'z' => $this->pick(['none', 'shield', 'after'])],
            'left' => ['two' => $this->random->getInt(0, 1) === 1, 'sleep' => $this->random->getInt(0, 1) === 1, 'join' => $this->random->getInt(0, 1) === 1],
            default => [],
        };
    }

    private function pick(array $of): mixed
    {
        return $of[$this->random->getInt(0, count($of) - 1)];
    }
}

/** The workflow that runs a program. It returns what it saw, so a replay has to return the same. */
final class Interpreter
{
    /** @var ?\Closure(string): mixed Told the ID of each scope that a program opens itself. */
    public static ?\Closure $opened = null;

    private const RETRY = ['retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [1, 2]]];
    private const ACTIVITIES = [[], ['cancellation_policy' => 'try_cancel'] + self::RETRY, ['cancellation_policy' => 'wait_cancellation_completed'],
        ['cancellation_policy' => 'wait_cancellation_completed', 'heartbeat_timeout' => 5] + self::RETRY, ['cancellation_policy' => 'abandon', 'schedule_to_close_timeout' => 3600],
        ['start_to_close_timeout' => 9, 'schedule_to_close_timeout' => 60, 'heartbeat_timeout' => 4], self::RETRY];
    private const CHILDREN = [[], ['parent_close_policy' => 'request_cancellation'], ['cancellation_policy' => 'wait_cancellation_completed'],
        ['cancellation_policy' => 'abandon'], ['cancellation_policy' => 'abandon', 'parent_close_policy' => 'request_cancellation'], ['parent_close_policy' => 'terminate']];

    /** The seconds that a condition has in a race. */
    private const LIMIT = 3;

    /** @var array<string, true> the places where this worker has been before */
    private static array $passed = [];

    /** When this worker last took its time. */
    private static float $slowAt = 0.0;

    /** @var list<string> */
    private array $seen = [];
    /** @var list<array{string, object}> */
    private array $held = [];
    private ?\DateTimeImmutable $time = null;
    /** Whether the workflow has got its own cancellation, and so runs its cleanup. */
    private bool $cleaning = false;

    private function __construct(private readonly WorkflowContext $context) {}

    /** @return list<string> */
    public static function run(WorkflowContext $context, array $program): array
    {
        return (new self($context))->program($program);
    }

    private function program(array $program): array
    {
        try {
            $this->steps($program['steps']);
            while ($this->held !== []) {
                $this->join('end');
            }
        } catch (WorkflowCancelled $cancelled) {
            if (!$this->ofTheRun($cancelled)) {
                throw new \LogicException('FAULT the cancellation of a scope left it');
            }
            $this->clean($program['clean']);
            $this->context->activity('a', ['cleaned up']);
            throw $cancelled;
        }

        return $this->seen;
    }

    /** The run gets its cancellation once, so nothing may interrupt the steps after it. */
    private function clean(array $steps): void
    {
        $this->cleaning = true;
        try {
            $this->steps($steps);
        } catch (WorkflowCancelled $cancelled) {
            throw new \LogicException('FAULT a cleanup was cancelled: '.$cancelled->getMessage());
        }
    }

    private function ofTheRun(\Throwable $error): bool
    {
        return $error instanceof WorkflowCancelled && $this->context->isCancellationRequested() && !$this->cleaning;
    }

    private function steps(array $steps): void
    {
        foreach ($steps as $step) {
            $name = $step['t'].$step['k'];
            try {
                $this->see($name, $step['o'] % 3 === 0 ? $this->inFinally($step, $name) : $this->step($step, $name));
            } catch (WorkflowCancelled $cancelled) {
                throw $cancelled;
            } catch (ActivityFailed|ChildWorkflowFailed|DurableOperationCancelled $error) {
                if ($error instanceof ActivityFailed && $error->historyEventType === 'ActivityCancelled' && $this->context->isCancellationShielded()
                    && ($step['t'] === 'local' || $step['t'] === 'all' && $step['policy'] !== 'cancel_remaining')) {
                    throw new \LogicException("FAULT a cancellation stopped {$name} in a shield");
                }
                $this->see($name, 'caught '.$error::class);
            }
        }
    }

    /**
     * A `finally` block that needs how the step ended. While the workflow waits for the step, that value is missing, and PHP
     * runs the block all the same when the worker frees the workflow. Its error must not reach anybody (sdk-php#1013).
     */
    private function inFinally(array $step, string $name): mixed
    {
        $end = null;
        try {
            $value = $this->step($step, $name);
            $end = new \ArrayObject();

            return $value;
        } catch (\Throwable $error) {
            $end = new \ArrayObject();
            throw $error;
        } finally {
            $end->count();
        }
    }

    private function step(array $step, string $name): mixed
    {
        $context = $this->context;
        $o = $step['o'];
        $activity = self::ACTIVITIES[$o % count(self::ACTIVITIES)];
        $child = self::CHILDREN[$o % count(self::CHILDREN)];
        $signals = static fn (int $n): \Closure => static fn (): bool => count($context->signals('go')) >= $n;

        return match ($step['t']) {
            'act' => $context->activity('a', $this->named($name), $activity),
            'local' => $context->localActivity('a', [$name]),
            'sleep' => $context->sleep(1),
            'child' => $context->childWorkflow('kid', [$o], $child),
            'wait' => $context->waitCondition($signals($step['n']), $name),
            'twait' => $context->waitCondition($signals($step['n']), $name, 3),
            'side' => $context->sideEffect(static fn (): int => random_int(1, 1_000_000)),
            'ver' => $context->getVersion('v'.$o % 3, -1, 1),
            'patch' => $context->getVersion("p{$name}", -1, 1),
            'memo' => $context->upsertMemo(['at' => $name]),
            'saga' => $context->saga()->run(function ($saga) use ($context, $name): string {
                $saga->addCompensation('a', ["undo {$name}"]);

                return $context->activity('a', $this->named($name));
            }),
            'all' => $this->all($step, $name, $activity, $child),
            'race' => $this->race($step, $name, $activity, $child, $signals($step['n'])),
            'start' => $this->start($step, $name, $child),
            'join' => $step['shield'] ? $context->cancellationShield(fn (): mixed => $this->join($name)) : $this->join($name),
            'scope' => $this->scope($step, $name),
            'shield' => $context->cancellationShield(fn (): mixed => $this->steps($step['b'])),
            'guard' => $this->guard($step, $name),
            'undo' => $this->ended(fn (CancellationScope $scope): mixed => [
                $step['first'] ? $context->activity('a', [$name]) : null, $scope->cancel('enough', 60 + $o % 2),
                $step['o'] % 4 === 1 ? $this->scoped(fn (): mixed => $this->steps($step['b']), true)
                    : $context->cancellationShield(fn (): mixed => $this->steps($step['b'])), $this->steps($step['c']),
            ]),
            'cut' => $this->cut($step, $name, $activity),
            'left' => $this->left($step, $name, $activity, $child),
            'inner' => $this->inner($step, $name),
        };
    }

    private function all(array $step, string $name, array $activity, array $child): array
    {
        $context = $this->context;
        if ($step['policy'] === 'cancel_remaining' && ($activity['cancellation_policy'] ?? null) === 'wait_cancellation_completed') {
            $activity = [];
        }
        if ($step['policy'] === 'cancel_remaining' && ($child['cancellation_policy'] ?? null) === 'wait_cancellation_completed') {
            $child = [];
        }
        // In a scope, a child can't be part of a group.
        $scoped = $context->currentCancellationScopeId() !== 'root';
        $members = [];
        foreach ($step['m'] as $i => $kind) {
            $members[] = match (true) {
                $kind === 'c' && !$scoped => $context->deferChildWorkflow('kid', [$step['o'] + $i], $child),
                $kind === 't' => $context->deferTimer(1 + $i),
                $kind === 'k' => $context->deferCondition(static fn (): bool => count($context->signals('go')) >= 2, "{$name}-{$i}", 4),
                $step['o'] % 3 !== 0 && $step['policy'] === null && !in_array('k', $step['m'], true) && $context->isCancellationShielded() => static fn (): mixed => $context->localActivity('a', ["{$name}-{$i}"]),
                default => $context->deferActivity('a', ["{$name}-{$i}"], $activity),
            };
        }
        if ($step['nest']) {
            $last = array_pop($members);
            $members[] = static fn (): array => $context->all([$last, $context->deferTimer(1)], $step['policy']);
        }

        return array_map(self::text(...), $context->all($members, $step['policy']));
    }

    private function race(array $step, string $name, array $activity, array $child, \Closure $signals): string
    {
        $context = $this->context;
        $pair = $step['p'];
        if ($context->currentCancellationScopeId() !== 'root' && strpbrk($pair, 'cg') !== false) {
            $pair = $step['o'] % 2 === 0 ? 'ta' : 'kt'; // In a scope, a child can't be part of a race.
        }
        $member = static fn (string $kind, string $key): mixed => match ($kind) {
            't' => $context->deferTimer(1 + $step['o'] % 2),
            'a' => $context->deferActivity('a', ["{$name}-{$key}"], array_diff_key($activity, ['cancellation_policy' => 1])),
            'k' => $context->deferCondition($signals, $name, $step['o'] % 3 === 0 ? null : self::LIMIT),
            'c' => $context->deferChildWorkflow('kid', [$step['o']], array_diff_key($child, ['cancellation_policy' => 1])),
            'g' => static fn (): array => $context->all([$context->deferChildWorkflow('kid', [$step['o']]), $context->deferChildWorkflow('kid', [$step['o'] + 1])]),
        };
        $first = $context->select(['x' => $member($pair[0], 'x'), 'y' => $member($pair[1], 'y')]);
        $this->see($name, "won {$first->key}");
        if (count($first->handles) === 2) {
            $loser = $first->handles[$first->key === 'x' ? 'y' : 'x'];
            match ($step['then']) {
                'await' => $this->see($name, 'lost '.self::text($this->caught(function () use ($loser, $name): mixed {
                    $this->slow($name);

                    return $loser->await();
                }))),
                // Only a timer that lost can be stopped.
                'cancel' => $pair[$first->key === 'x' ? 1 : 0] === 't' ? $loser->cancel() : null,
                'keep' => $this->held[] = [$name, $loser],
                default => null,
            };
        }

        return self::text($this->caught(static fn (): mixed => $step['o'] % 2 === 0 ? $first->result() : $first->handles[$first->key]->await()));
    }

    /**
     * Sometimes the code takes longer than the time limit of a condition, so the limit passes while the worker has the task (sdk-php#1022).
     * Not twice in 10 seconds: a replay from the start can pass several such places, and the Server waits only that long for a task.
     */
    private function slow(string $name): void
    {
        $place = $this->context->runId.$name;
        if (!isset(self::$passed[$place]) && random_int(0, 2) === 0 && microtime(true) - self::$slowAt > 10) {
            self::$slowAt = microtime(true);
            usleep(self::LIMIT * 1_000_000 + 200_000);
        }
        self::$passed[$place] = true;
    }

    private function start(array $step, string $name, array $child): mixed
    {
        $start = function () use ($step, $name, $child): mixed {
            $handle = $this->context->startChildWorkflow('kid', [$step['o']], $child);
            if ($step['await']) {
                return $handle->await();
            }
            $this->held[] = [$name, $handle];

            return 'started';
        };

        return $step['shield'] ? $this->context->cancellationShield($start) : $start();
    }

    private function join(string $name): mixed
    {
        $held = array_shift($this->held);
        if ($held === null) {
            return 'nothing';
        }

        try {
            return $this->caught(static fn (): mixed => $held[1]->await());
        } catch (WorkflowCancelled $cancelled) {
            // The step was cancelled with its scope, which has ended.
            return $this->ofTheRun($cancelled) || $this->context->currentCancellationScopeId() !== 'root' ? throw $cancelled : 'cancelled';
        }
    }

    /** A scope that nothing in the program cancels, but the driver can do it with an update. */
    private function scope(array $step, string $name): string
    {
        return $this->ended(fn (): mixed => $this->steps($step['b']), $step['shieldParent']);
    }

    private function scoped(\Closure $body, bool $shieldParent = false): mixed
    {
        return $this->context->cancellationScope(static function (CancellationScope $scope) use ($body): mixed {
            (self::$opened ?? static fn (): mixed => null)($scope->id);

            return $body($scope);
        }, $shieldParent);
    }

    /** @return string how the scope ended. The cancellation of the run goes on to the cleanup of the workflow. */
    private function ended(\Closure $body, bool $shieldParent = false): string
    {
        try {
            $this->scoped($body, $shieldParent);

            return 'on';
        } catch (WorkflowCancelled $cancelled) {
            if ($this->ofTheRun($cancelled)) {
                throw $cancelled;
            }

            return 'cancelled';
        }
    }

    /** A scope with a plain cleanup around it, as in the guide. */
    private function guard(array $step, string $name): string
    {
        $context = $this->context;
        $body = function () use ($step): void {
            try {
                $this->steps($step['b']);
            } catch (WorkflowCancelled $cancelled) {
                throw $step['wrap'] ? new \RuntimeException('wrapped', 0, $cancelled) : $cancelled;
            }
        };
        $inside = $context->currentCancellationScopeId() !== 'root' || $context->isCancellationShielded();
        try {
            $this->scoped($step['in'] ? fn (): mixed => $this->scoped($body) : $body);

            return 'on';
        } catch (\RuntimeException $error) {
            $cancelled = $error instanceof WorkflowCancelled ? $error : $error->getPrevious();
            if (!$cancelled instanceof WorkflowCancelled) {
                throw $error;
            }
            if ($inside || !$this->ofTheRun($cancelled)) {
                return $this->ofTheRun($cancelled) ? throw $cancelled : 'cancelled';
            }
            $this->clean($step['c']);
            $this->cleaning = false;
            $context->activity('a', $this->named('guard done'));
            throw $cancelled;
        }
    }

    /** A scope that is cancelled before its next step. */
    private function cut(array $step, string $name, array $activity): string
    {
        $context = $this->context;
        $end = $this->ended(function (CancellationScope $scope) use ($context, $step, $name, $activity): void {
            $handle = $step['w'] === 'start' ? $context->startChildWorkflow('kid', [$step['o']]) : null;
            $scope->cancel('cut');
            try {
                match ($step['w']) {
                    'act' => $context->activity('a', $this->named($name), $activity),
                    'child' => $context->childWorkflow('kid', [$step['o']]),
                    'all' => $context->all([$context->deferActivity('a', [$name]), $context->deferTimer(2)]),
                    'race' => $context->select(['x' => $context->deferTimer(2), 'y' => $context->deferActivity('a', [$name])]),
                    'start' => $handle?->await(),
                };
                $this->see($name, 'FAULT a step ran in the cancelled scope');
            } catch (WorkflowCancelled $cancelled) {
                if ($step['z'] === 'shield') {
                    $context->cancellationShield(fn (): mixed => match ($step['o'] % 3) {
                        0 => $context->activity('a', $this->named("{$name} clean")),
                        1 => $context->localActivity('a', ["{$name} clean"]),
                        2 => $context->all([static fn (): mixed => $context->localActivity('a', ["{$name} clean"]),
                            static fn (): mixed => $context->localActivity('a', ["{$name} clean too"])]),
                    });
                }
                throw $cancelled;
            }
        });
        if ($step['z'] === 'after') {
            $context->activity('a', ["{$name} after"]);
        }

        return $end;
    }

    /** Steps that run on in a scope that is cancelled after its body, or while the workflow does something else. */
    private function left(array $step, string $name, array $activity, array $child): string
    {
        $context = $this->context;

        $end = $this->ended(function (CancellationScope $scope) use ($context, $step, $name, $activity, $child): void {
            $first = $step['o'] % 2 === 0 ? $context->startChildWorkflow('kid', [$step['o'], ($child['cancellation_policy'] ?? null) !== 'abandon'], $child)
                : $context->select($step['o'] % 4 === 1 ? ['x' => $context->deferActivity('a', [$name]), 'y' => $context->deferTimer(3600)] // Only a cancellation ends it.
                    : ['x' => $context->deferTimer(1), 'y' => $context->deferActivity('a', [$name], array_diff_key($activity, ['cancellation_policy' => 1]))])->handles['y'] ?? null;
            if ($step['two']) {
                $context->startChildWorkflow('kid', [$step['o'] + 1]);
            }
            if ($step['sleep']) {
                $context->sleep(1);
            }
            if ($step['join'] && $first !== null) {
                $this->held[] = [$name, $first];
            }
            if ($step['o'] % 5 === 0) {
                $context->cancellationShield(static fn (): mixed => $context->activity('stop', [$context->workflowId]));
            }
            $scope->cancel('left');
        });
        if ($step['join'] && $step['o'] % 3 !== 2 && $this->held !== []) {
            array_unshift($this->held, array_pop($this->held)); // Its cancellation may still be on its way.
            $end .= ' '.self::text($step['o'] % 3 === 0 ? $context->cancellationShield(fn (): mixed => $this->join($name)) : $this->join($name));
        }

        return $end;
    }

    /** The workflow awaits an open step in a scope inside the step's own one. Only a cancellation ends the step. */
    private function inner(array $step, string $name): string
    {
        $context = $this->context;
        $twice = fn (\Closure $wait): \Closure => $step['o'] % 3 === 0 ? fn (): mixed => $this->scoped($wait) : $wait;
        if ($step['o'] % 8 === 3 && $context->currentCancellationScopeId() === 'root' && !$context->isCancellationShielded() && !$this->cleaning) {
            // Here the step belongs to the run, which is cancelled.
            $open = $context->select(['x' => $context->deferActivity('a', [$name]), 'y' => $context->deferTimer(3600)])->handles['y'] ?? null;
            $context->cancellationShield(static fn (): mixed => $context->activity('stop', [$context->workflowId]));
            $end = $this->ended($twice(static fn (): mixed => $open?->await()));

            return "FAULT the cancellation of the run never came: {$end}";
        }

        return $this->ended(function (CancellationScope $scope) use ($context, $step, $name, $twice): void {
            $open = $context->select(['x' => $context->deferActivity('a', [$name]), 'y' => $context->deferTimer(3600)])->handles['y'] ?? null;
            $wait = static function () use ($step, $scope, $open): mixed {
                if ($step['o'] % 2 === 1) {
                    $scope->cancel('inner');
                }

                return $open?->await();
            };
            if ($step['o'] % 2 === 0) {
                $scope->cancel('inner');
            }
            $this->scoped($twice($wait));
            $this->see($name, 'FAULT the cancellation of the outer scope never came');
        });
    }

    private function caught(\Closure $step): mixed
    {
        try {
            return $step();
        } catch (WorkflowCancelled $cancelled) {
            throw $cancelled;
        } catch (ActivityFailed|ChildWorkflowFailed|DurableOperationCancelled $error) {
            return 'E '.$error::class;
        }
    }

    /** An activity's arguments: every replay compares the time in them with the recorded one. */
    private function named(string $name): array
    {
        return [$name, $this->time?->format('i:s.u')];
    }

    private function see(string $name, mixed $what): void
    {
        $this->seen[] = "{$name}: ".self::text($what);
        $now = $this->context->replayNow();
        if ($now < $this->time) {
            throw new \LogicException("FAULT the time went back after {$name}");
        }
        $this->time = $now;
        $this->seen[] = $now->format('i:s.u');
    }

    private static function text(mixed $value): string
    {
        return match (true) {
            is_object($value) => method_exists($value, 'succeeded') && !$value->succeeded() ? 'failed' : 'ok '.self::text(method_exists($value, 'result') ? $value->result() : null),
            is_array($value) => mb_substr((string) json_encode(array_map(self::text(...), $value)), 0, 200),
            default => mb_substr((string) json_encode($value), 0, 200),
        };
    }
}
