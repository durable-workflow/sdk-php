<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\InvalidSignalArguments;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** One signal with wrong arguments must not stop a run (durable-workflow/server#2331). */
final class SignalThatDoesNotFitTest extends TestCase
{
    private const NAMESPACE = 'orders';

    /** @return iterable<string, array{mixed, string}> */
    public static function wrongArguments(): iterable
    {
        yield 'type' => [['private'], 'argument_type_mismatch'];
        yield 'missing' => [[], 'required_argument_missing'];
        yield 'too many' => [[1, 2], 'argument_count_mismatch'];
        yield 'not a payload' => ['AAAA', 'payload_decode_failed'];
    }

    #[DataProvider('wrongArguments')]
    public function testItIsReportedBeforeItEndsTheWait(mixed $arguments, string $detail): void
    {
        $refused = self::refusal(self::waits(...), [...self::opened(), ...self::signal(3, 'a', $arguments)]);
        self::assertSame([$detail, 'go', 'a', 3], [$refused->detail, $refused->signalName, $refused->signalId, $refused->sequence]);
        self::assertSame('invalid_signal_arguments', $refused::REASON);
        self::assertStringNotContainsString('private', $refused->getMessage());
    }

    public function testOneThatNoStepReadsIsReportedToo(): void
    {
        self::assertSame(2, self::refusal(static fn (WorkflowContext $context): int => 1,
            [self::started(), ...self::signal(2, 'a', ['private'])])->sequence);
    }

    public function testTheFirstOneThatFitsDoesNotHideTheSecond(): void
    {
        self::assertSame(5, self::refusal(self::waits(...),
            [...self::opened(), ...self::signal(3, 'a', [1]), ...self::signal(5, 'b', ['private'])])->sequence);
    }

    public function testOnceAStepFollowsTheRunWaits(): void
    {
        $history = [...self::opened(), ...self::signal(3, 'a', ['private']),
            self::event(5, 'ConditionWaitSatisfied', ['sequence' => 1, 'condition_wait_id' => 'condition:1']),
            self::event(6, 'TimerScheduled', ['sequence' => 2, 'timer_id' => 'timer', 'delay_seconds' => 1]),
            self::event(7, 'TimerFired', ['sequence' => 2, 'timer_id' => 'timer', 'delay_seconds' => 1])];
        try {
            self::replay(static function (WorkflowContext $context): mixed {
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');
                $context->sleep(1);

                return $context->signals('go', ActivityResultKind::Long);
            }, $history);
            self::fail('The value was accepted.');
        } catch (HistoryPayloadTypeMismatch $fault) {
            self::assertNotInstanceOf(InvalidSignalArguments::class, $fault);
        }
    }

    public function testAWithdrawnSignalNeverCame(): void
    {
        $history = [...self::opened(), ...self::signal(3, 'a', ['private']),
            self::event(5, 'SignalRejected', ['signal_id' => 'a', 'signal_name' => 'go', 'withdrawn_history_sequences' => [3, 4]])];
        self::assertSame([], self::replay(self::waits(...), $history)->commands);

        $done = self::replay(self::waits(...), [...$history, ...self::signal(6, 'b', [2])]);
        self::assertSame(['resolve_condition_wait', 'complete_workflow'], array_column($done->commands, 'type'));
        self::assertSame([[2]], (new AvroPayloadCodec())->decodeEnvelope($done->commands[1]['result']));
    }

    /** @return iterable<string, array{?PayloadProtection, mixed, ?string}> */
    public static function encryptedArguments(): iterable
    {
        $own = new PayloadProtection(['a' => str_repeat('k', 32)], 'a');
        $seal = static fn (PayloadProtection $with, mixed $value): array => ['codec' => 'avro',
            'blob' => $with->protect($value, new PayloadProtectionContext(self::NAMESPACE, 'signal_input'))];
        yield 'fits' => [$own, $seal($own, [1]), null];
        yield 'type' => [$own, $seal($own, ['private']), 'argument_type_mismatch'];
        yield 'not encrypted' => [$own, (new AvroPayloadCodec())->envelope([1]), 'payload_protection_required'];
        yield 'changed' => [$own, $seal(new PayloadProtection(['a' => str_repeat('x', 32)], 'a'), [1]), 'payload_authentication_failed'];
        // A worker without the key can't say whether the signal fits.
        yield 'key missing' => [$own, $seal(new PayloadProtection(['b' => str_repeat('b', 32)], 'b'), [1]), null];
        yield 'no keys at all' => [null, $seal($own, [1]), null];
    }

    #[DataProvider('encryptedArguments')]
    public function testAnEncryptedSignalIsOpenedFirst(?PayloadProtection $protection, mixed $arguments, ?string $detail): void
    {
        $history = [self::started(), ...self::signal(2, 'a', $arguments)];
        $workflow = static fn (WorkflowContext $context): int => 1;
        if ($detail !== null) {
            self::assertSame($detail, self::refusal($workflow, $history, $protection)->detail);

            return;
        }
        self::assertSame(['complete_workflow'], array_column(self::replay($workflow, $history, $protection)->commands, 'type'));
    }

    /** @return iterable<string, array{Closure, class-string<HistoryPayloadTypeMismatch>}> */
    public static function declarations(): iterable
    {
        yield 'names a type' => [static function (string $value): void {}, HistoryPayloadTypeMismatch::class];
        yield 'names no type' => [static function (mixed ...$values): void {}, InvalidSignalArguments::class];
        yield 'has a parameter without a type' => [static function ($value): void {}, InvalidSignalArguments::class];
    }

    /**
     * A signal that fits its declaration stays, whatever the workflow reads it as. Without a declared type, the first read decides.
     *
     * @param class-string<HistoryPayloadTypeMismatch> $expected
     */
    #[DataProvider('declarations')]
    public function testTheTypeOfTheFirstReadDecidesOnlyWithoutADeclaredOne(Closure $declaration, string $expected): void
    {
        $history = [self::started(), ...self::signal(2, 'a', ['private'])];
        $read = static fn (ActivityResultKind ...$kinds): Closure => static function (WorkflowContext $context) use ($kinds): void {
            foreach ([null, ...$kinds] as $kind) {
                $context->signals('go', $kind);
            }
        };
        self::assertSame($expected, self::fault($read(ActivityResultKind::Long), $history, $declaration)::class);
        self::assertSame(HistoryPayloadTypeMismatch::class,
            self::fault($read(ActivityResultKind::Text, ActivityResultKind::Long), $history, $declaration)::class);
        $slept = [...$history, self::event(4, 'TimerScheduled', ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1]),
            self::event(5, 'TimerFired', ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1])];
        self::assertSame(HistoryPayloadTypeMismatch::class, self::fault(static function (WorkflowContext $context): void {
            $context->sleep(1);
            $context->signals('go', ActivityResultKind::Long);
        }, $slept, $declaration)::class);
    }

    public function testNoArgumentsFitOnlyADeclarationThatAllowsThem(): void
    {
        $history = [self::started(), ...self::signal(2, 'a', [])];
        $read = static fn (WorkflowContext $context): mixed => $context->signals('go', ActivityResultKind::Long);
        self::assertSame(InvalidSignalArguments::class, self::fault($read, $history, static function (mixed ...$values): void {})::class);
        self::assertSame(InvalidSignalArguments::class, self::fault($read, $history, static function (): void {})::class);
        self::assertSame(HistoryPayloadTypeMismatch::class, self::fault($read, $history, static function (int $value = 1): void {})::class);
    }

    /** @return iterable<string, array{Closure, mixed, ActivityResultKind|array<string, ActivityResultKind>, class-string<HistoryPayloadTypeMismatch>}> */
    public static function arrays(): iterable
    {
        $array = static function (array $order): void {};
        $record = ['count' => ActivityResultKind::Long];
        yield 'a wrong field' => [$array, ['count' => 'private'], $record, InvalidSignalArguments::class];
        yield 'a missing field' => [$array, ['total' => 1], $record, InvalidSignalArguments::class];
        yield 'a list read as a record' => [$array, [1], $record, InvalidSignalArguments::class];
        yield 'a list read as a map' => [$array, [1], ActivityResultKind::Map, InvalidSignalArguments::class];
        yield 'iterable' => [static function (iterable $order): void {}, ['count' => 'private'], $record, InvalidSignalArguments::class];
        yield 'array or null' => [static function (?array $order): void {}, ['count' => 'private'], $record, InvalidSignalArguments::class];
        // The declaration decides whether it's an array at all.
        yield 'null, which the declaration allows' => [static function (?array $order): void {}, null, $record, HistoryPayloadTypeMismatch::class];
        yield 'an array read as a number' => [$array, ['count' => 1], ActivityResultKind::Long, HistoryPayloadTypeMismatch::class];
    }

    /**
     * @param ActivityResultKind|array<string, ActivityResultKind> $kind
     * @param class-string<HistoryPayloadTypeMismatch> $expected
     */
    #[DataProvider('arrays')]
    public function testAnArrayDeclarationSaysNothingAboutWhatIsInside(Closure $declaration, mixed $value, ActivityResultKind|array $kind, string $expected): void
    {
        $history = [self::started(), ...self::signal(2, 'a', [$value])];
        self::assertSame($expected, self::fault(static fn (WorkflowContext $context): mixed => $context->signals('go', $kind), $history, $declaration)::class);
        if (is_array($value) && !array_is_list($value)) {
            // An earlier read that fitted, or a step after the signal: the signal stays.
            self::assertSame(HistoryPayloadTypeMismatch::class, self::fault(static function (WorkflowContext $context) use ($kind): void {
                $context->signals('go', ActivityResultKind::Map);
                $context->signals('go', $kind);
            }, $history, $declaration)::class);
            self::assertSame(HistoryPayloadTypeMismatch::class, self::fault(static function (WorkflowContext $context) use ($kind): void {
                $context->sleep(1);
                $context->signals('go', $kind);
            }, [...$history, self::event(4, 'TimerScheduled', ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1]),
                self::event(5, 'TimerFired', ['sequence' => 1, 'timer_id' => 'timer', 'delay_seconds' => 1])], $declaration)::class);
        }
    }

    /** @return iterable<string, array{Closure, mixed, bool}> */
    public static function serverRule(): iterable
    {
        $map = static fn (string ...$keys): AvroMapValue => AvroMapValue::fromPairs(array_map(static fn (string $key): array => [$key, 5], $keys));
        $array = static function (array $value): void {};
        $object = static function (object $value): void {};
        $class = static function (\DateTimeInterface $value): void {};
        $union = static function (array|string $value): void {};
        $bytes = AvroBinaryValue::fromBytes("\xff");
        yield 'array, an empty map' => [$array, $map(), true];
        yield 'array, a year as the key' => [$array, $map('2024'), true];
        yield 'array, a map that looks like a list' => [$array, $map('0', '1'), true];
        yield 'array, an empty list' => [$array, [], true];
        yield 'array, bytes' => [$array, $bytes, false];
        yield 'array or null, null' => [static function (?array $value): void {}, null, true];
        yield 'array or text, an empty map' => [$union, $map(), true];
        yield 'array or text, a year as the key' => [$union, $map('2024'), true];
        yield 'array or text, a number' => [$union, 1, false];
        yield 'iterable, a map' => [static function (iterable $value): void {}, $map('2024'), true];
        yield 'float, a whole number' => [static function (float $value): void {}, 1, true];
        yield 'int, a fraction' => [static function (int $value): void {}, 1.5, false];
        yield 'object, a map' => [$object, ['a' => 1], true];
        yield 'object, an empty map' => [$object, $map(), true];
        yield 'object, bytes' => [$object, $bytes, true];
        yield 'object, a list' => [$object, [1], false];
        yield 'class, a map' => [$class, ['a' => 1], true];
        yield 'class, text' => [$class, '2026-12-30', true];
        yield 'class, null' => [$class, null, false];
        yield 'enum, text' => [static function (ActivityResultKind $value): void {}, 'long', true];
        yield 'callable, text' => [static function (callable $value): void {}, 'no such function', true];
        yield 'text, bytes' => [static function (string $value): void {}, $bytes, false];
    }

    /** What the Server's `matches_type` accepts is never withdrawn. */
    #[DataProvider('serverRule')]
    public function testADeclarationMeansTheSameAsOnTheServer(Closure $declaration, mixed $value, bool $fits): void
    {
        $history = [self::started(), ...self::signal(2, 'a', [$value])];
        $workflow = static fn (WorkflowContext $context): int => count($context->signals('go'));
        if (!$fits) {
            self::assertInstanceOf(InvalidSignalArguments::class, self::fault($workflow, $history, $declaration));

            return;
        }
        self::assertSame(['complete_workflow'], array_column(self::replay($workflow, $history, declaration: $declaration)->commands, 'type'));
    }

    /** @return iterable<string, array{string, string}> */
    public static function unreadableObjects(): iterable
    {
        yield 'missing' => ['external_payload_not_found', 'workflow_task_refused'];
        yield 'expired' => ['external_payload_expired', 'workflow_task_refused'];
        yield 'other bytes' => ['external_payload_sha256_mismatch', 'payload_type_mismatch'];
    }

    /** The Server checked the object when it accepted the signal, so the signal is good and waits for its object. */
    #[DataProvider('unreadableObjects')]
    public function testAMissingObjectFailsTheTaskOnlyWhenTheSignalIsRead(string $why, string $reason): void
    {
        $history = [self::started(), ...self::signal(2, 'a', ['codec' => 'avro', 'external_payload_unreadable' => $why])];
        self::assertSame(['complete_workflow'], array_column(self::replay(static fn (WorkflowContext $context): int => 1, $history)->commands, 'type'));
        try {
            self::replay(static fn (WorkflowContext $context): mixed => $context->signals('go'), $history);
            self::fail('The signal was read.');
        } catch (HistoryPayloadTypeMismatch $fault) {
            self::assertNotInstanceOf(InvalidSignalArguments::class, $fault);
            self::assertSame([$reason, 2], [$fault::REASON, $fault->sequence]);
        }
    }

    private static function waits(WorkflowContext $context): mixed
    {
        $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');

        return $context->signals('go');
    }

    /**
     * @param Closure(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     */
    private static function refusal(Closure $workflow, array $history, ?PayloadProtection $protection = null): InvalidSignalArguments
    {
        try {
            self::replay($workflow, $history, $protection);
        } catch (InvalidSignalArguments $refused) {
            return $refused;
        }
        self::fail('The signal was accepted.');
    }

    /**
     * @param Closure(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     */
    private static function fault(Closure $workflow, array $history, Closure $declaration): HistoryPayloadTypeMismatch
    {
        try {
            self::replay($workflow, $history, declaration: $declaration);
        } catch (HistoryPayloadTypeMismatch $fault) {
            self::assertSame(2, $fault->sequence);

            return $fault;
        }
        self::fail('The signal was accepted.');
    }

    /**
     * @param Closure(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     */
    private static function replay(Closure $workflow, array $history, ?PayloadProtection $protection = null, ?Closure $declaration = null): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec(), $protection, self::NAMESPACE))->replay($workflow, $history, [], 'orders',
            ['workflow_type' => 'orders', 'run_id' => 'run'], declaredSignals: ['go' => $declaration ?? static function (int $count): void {
                self::fail('A check must not run the handler.');
            }]);
    }

    /** @return array<string, mixed> */
    private static function started(): array
    {
        return self::event(1, 'WorkflowStarted', []);
    }

    /** @return list<array<string, mixed>> */
    private static function opened(): array
    {
        return [self::started(), self::event(2, 'ConditionWaitOpened', ['sequence' => 1, 'condition_wait_id' => 'condition:1', 'condition_key' => 'go'])];
    }

    /** @return list<array<string, mixed>> */
    private static function signal(int $sequence, string $id, mixed $arguments): array
    {
        $signal = ['signal_id' => $id, 'signal_name' => 'go'];

        return [self::event($sequence, 'SignalReceived', $signal + ['value' => is_array($arguments) && array_is_list($arguments)
            ? (new AvroPayloadCodec())->envelope($arguments) : $arguments]), self::event($sequence + 1, 'SignalApplied', $signal)];
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['sequence' => $sequence, 'event_type' => $type, 'payload' => $payload];
    }
}
