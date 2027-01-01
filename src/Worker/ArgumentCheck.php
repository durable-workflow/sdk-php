<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\PayloadProtection;
use Throwable;

/**
 * What one replay does about steps whose arguments changed (.github#879).
 *
 * @internal
 */
final class ArgumentCheck
{
    /** The Server marks a run whose workflow task failed with this reason as blocked, and keeps trying. */
    public const REASON = 'activity_identity_mismatch';

    /** @var array<int, true> the changed steps that this replay named */
    private array $changed = [];

    /** @var array<int, string> the steps whose recorded arguments can't be read */
    private array $notCompared = [];

    /** @var array<int, mixed>|null the recorded arguments by step */
    private ?array $recorded = null;

    /**
     * @param Closure(string $kind, string $name, int $sequence, ArgumentComparison $found): void $onChange
     *     Called for a change that isn't accepted. It throws to end the replay.
     * @param bool $signals Whether it also decides about signals to other workflows.
     *     If not, a change there always ends the replay.
     * @param list<string> $accepted Activity types and signal names whose arguments may change.
     */
    private function __construct(
        private readonly Closure $onChange,
        public readonly bool $signals = false,
        private readonly array $accepted = [],
        private readonly bool $enabled = true,
    ) {
    }

    /**
     * A replay test fails, shows what changed and says how to accept it.
     *
     * @param list<string> $accepted
     */
    public static function test(array $accepted): self
    {
        return new self(static function (string $kind, string $name, int $sequence, ArgumentComparison $found): never {
            throw new NonDeterministicWorkflow(sprintf(
                "The arguments of %s \"%s\" (step %d) differ from the recorded ones (recorded -> now):\n%s\n"
                .'A renamed input field that is read as empty looks like this. If you changed the arguments on purpose, '
                .'accept it: acceptChangedArguments: [\'%s\'].',
                $kind, $name, $sequence, $found->values(), $name,
            ), $sequence, 'the recorded arguments', 'different arguments', $kind === 'signal' ? 'external_signal_mismatch' : self::REASON);
        }, true, $accepted);
    }

    /** A running worker holds the run. The message names no values, but the place can be the key of a map. */
    public static function block(): self
    {
        return new self(static function (string $kind, string $name, int $sequence, ArgumentComparison $found): never {
            $text = static fn (string $place): string => "The arguments of {$kind} \"{$name}\" (step {$sequence}) differ from the recorded ones{$place}. "
                .'Deploy workflow code that passes the recorded arguments, and the run goes on.';
            throw new NonDeterministicWorkflow($text(" at {$found->paths()}"), $sequence, 'the recorded arguments', 'different arguments',
                self::REASON, withoutValues: $text(''));
        });
    }

    /** Compare no activities. A changed signal to another workflow still ends the replay. */
    public static function off(): self
    {
        return new self(static fn () => null, enabled: false);
    }

    /** @param Closure(string $kind, string $name, int $sequence, ArgumentComparison $found): void $warn */
    public static function warn(Closure $warn): self
    {
        return new self($warn);
    }

    /**
     * @param array<string, mixed> $step
     * @param list<array<string, mixed>> $history
     */
    public function activity(
        WorkflowCommand $command,
        array $step,
        array $history,
        PayloadCodec $codec,
        ?PayloadProtection $protection,
        string $namespace,
    ): void {
        $sequence = $step['sequence'];
        $name = (string) ($command->attributes['activity_type'] ?? '');
        if (!$this->enabled || isset($this->changed[$sequence]) || in_array($name, $this->accepted, true)) {
            return;
        }
        $this->recorded ??= self::recordedArguments($history);
        if (!isset($this->recorded[$sequence])) {
            return;
        }
        $kind = $command->type === 'record_local_activity' ? 'local activity' : 'activity';
        try {
            $found = ArgumentComparison::between(
                self::blob($this->recorded[$sequence], $codec, $protection, $namespace),
                $codec->encode(array_values((array) ($command->attributes['arguments_value'] ?? []))),
            );
        } catch (Throwable $error) {
            $this->notCompared[$sequence] = sprintf('%s "%s" (step %d): %s', $kind, $name, $sequence, $error::class);

            return;
        }
        $this->take($kind, $name, $sequence, $found);
    }

    public function take(string $kind, string $name, int $sequence, ArgumentComparison $found): void
    {
        if ($found->differences !== [] && !in_array($name, $this->accepted, true)) {
            $this->changed[$sequence] = true;
            ($this->onChange)($kind, $name, $sequence, $found);
        }
    }

    /** Name something else of the run that a replay test can't read. */
    public function cannotCompare(string $what): void
    {
        $this->notCompared[] = $what;
    }

    /** @return list<string> */
    public function notCompared(): array
    {
        return array_values($this->notCompared);
    }

    private static function blob(mixed $recorded, PayloadCodec $codec, ?PayloadProtection $protection, string $namespace): string
    {
        if ($protection !== null) {
            return $codec->encode($protection->openEnvelope($recorded, new PayloadProtectionContext($namespace, 'activity_input')));
        }
        if (is_array($recorded)) {
            $codec->decodeEnvelope($recorded); // It refuses another codec and a reference to external bytes.
            $recorded = $recorded['blob'];
        }

        return (string) $recorded;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<int, mixed>
     */
    private static function recordedArguments(array $history): array
    {
        $recorded = [];
        foreach ($history as $event) {
            $payload = $event['payload'] ?? null;
            $sequence = is_array($payload) ? $payload['sequence'] ?? $payload['workflow_sequence'] ?? null : null;
            if (($event['event_type'] ?? $event['type'] ?? null) === 'ActivityScheduled' && is_numeric($sequence)
                && isset($payload['activity']['arguments'])) {
                $recorded[(int) $sequence] = $payload['activity']['arguments'];
            }
        }

        return $recorded;
    }
}
