<?php

// Deliberately without declare(strict_types=1): before string durations were accepted, these
// numeric strings were coerced to int|float here. They must keep converting to the same seconds.

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowCommand;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkflowDurationCoercionTest extends TestCase
{
    /** @return iterable<string, array{string, int|float}> */
    public static function numericStrings(): iterable
    {
        yield 'integer' => ['30', 30];
        yield 'fraction' => ['1.5', 1.5];
        yield 'leading whitespace' => [' 30', 30];
        yield 'trailing whitespace' => ['30 ', 30];
        yield 'exponent' => ['1e3', 1e3];
        yield 'leading dot' => ['.5', .5];
        yield 'negative' => ['-5', -5];
        yield 'zero' => ['0', 0];
    }

    #[DataProvider('numericStrings')]
    public function testSleepAndDeferTimerKeepNumericStringCoercion(string $string, int|float $number): void
    {
        self::assertSame(
            self::commandsFor(static fn (WorkflowContext $context) => $context->sleep($number)),
            self::commandsFor(static fn (WorkflowContext $context) => $context->sleep($string)),
        );
        self::assertSame(
            self::commandsFor(static fn (WorkflowContext $context) => $context->all([$context->deferTimer($number)])),
            self::commandsFor(static fn (WorkflowContext $context) => $context->all([$context->deferTimer($string)])),
        );
    }

    #[DataProvider('numericStrings')]
    public function testConditionTimeoutsKeepNumericStringCoercion(string $string, int|float $number): void
    {
        $wait = static fn (int|float|string $timeout) => static fn (WorkflowContext $context): bool => $context->waitCondition(
            static fn (): bool => false,
            key: 'approval',
            timeout: $timeout,
        );

        self::assertSame(self::commandsFor($wait($number)), self::commandsFor($wait($string)));
    }

    public function testSleepAcceptsNumericStringsAsBefore(): void
    {
        self::assertSame(30, self::commandsFor(static fn (WorkflowContext $context) => $context->sleep('30'))[0]['delay_seconds']);
        self::assertSame(2, self::commandsFor(static fn (WorkflowContext $context) => $context->sleep('1.5'))[0]['delay_seconds']);
        self::assertSame(0, self::commandsFor(static fn (WorkflowContext $context) => $context->sleep('-5'))[0]['delay_seconds']);
        self::assertSame(60, self::commandsFor(static fn (WorkflowContext $context) => $context->waitCondition(
            static fn (): bool => false,
            'approval',
            '60',
        ))[0]['timeout_seconds']);
    }

    public function testRecordedNumericStringTimerStillReplays(): void
    {
        $codec = new AvroPayloadCodec();
        $history = [
            ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 1, 'timer_id' => 'timer:1', 'delay_seconds' => 30]],
            ['event_type' => 'TimerFired', 'payload' => ['sequence' => 1, 'timer_id' => 'timer:1', 'delay_seconds' => 30]],
        ];
        $result = (new Replayer($codec))->replay(static function (WorkflowContext $context): string {
            $context->sleep('30');

            return 'fired';
        }, $history, [], 'php-workers');

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame('fired', $codec->decodeEnvelope($result->commands[0]['result']));
    }

    public function testRecordedNumericStringConditionTimeoutStillReplays(): void
    {
        $codec = new AvroPayloadCodec();
        $history = [
            ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 1, 'condition_wait_id' => 'condition:1',
                'condition_key' => 'approval', 'timeout_seconds' => 60]],
            ['event_type' => 'ConditionWaitTimedOut', 'payload' => ['sequence' => 1, 'condition_wait_id' => 'condition:1',
                'condition_key' => 'approval', 'timeout_seconds' => 60]],
        ];
        $result = (new Replayer($codec))->replay(
            static fn (WorkflowContext $context): bool => $context->waitCondition(static fn (): bool => false, 'approval', '60'),
            $history,
            [],
            'php-workers',
        );

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertFalse($codec->decodeEnvelope($result->commands[0]['result']));
    }

    /** Remote activity and child workflow options passed numeric strings through to the server. */
    /** The Server takes integers only. Settings from the environment are texts. */
    public function testActivityAndChildOptionsBecomeWholeSeconds(): void
    {
        foreach ([['30', 30], [' 30', 30], ['+30', 30], ['60 seconds', 60], [60.0, 60], [1.5, 2]] as [$value, $seconds]) {
            $activity = self::commandsFor(static fn (WorkflowContext $context) => $context->activity('send-email', [], [
                'start_to_close_timeout' => $value,
                'schedule_to_start_timeout' => $value,
                'schedule_to_close_timeout' => $value,
                'heartbeat_timeout' => $value,
            ]))[0];
            foreach (['start_to_close_timeout', 'schedule_to_start_timeout', 'schedule_to_close_timeout', 'heartbeat_timeout'] as $field) {
                self::assertSame($seconds, $activity[$field]);
            }

            $child = self::commandsFor(static fn (WorkflowContext $context) => $context->childWorkflow('child', [], [
                'execution_timeout_seconds' => $value,
                'run_timeout_seconds' => $value,
            ]))[0];
            self::assertSame($seconds, $child['execution_timeout_seconds']);
            self::assertSame($seconds, $child['run_timeout_seconds']);
        }
    }

    public function testARetryPolicyTakesNumbersFromTheEnvironment(): void
    {
        $activity = self::commandsFor(static fn (WorkflowContext $context) => $context->activity('send-email', [], [
            'retry_policy' => ['max_attempts' => '3', 'backoff_seconds' => ['1', 2.0]],
        ]))[0];
        self::assertSame(['max_attempts' => 3, 'backoff_seconds' => [1, 2]], $activity['retry_policy']);

        // An empty setting isn't set.
        $activity = self::commandsFor(static fn (WorkflowContext $context) => $context->activity('send-email', [], [
            'retry_policy' => ['max_attempts' => '', 'backoff_seconds' => [1]],
        ]))[0];
        self::assertSame(['backoff_seconds' => [1]], $activity['retry_policy']);
        self::assertArrayNotHasKey('retry_policy', WorkflowCommand::activity('send-email', [], ['retry_policy' => ''])->attributes);
    }

    /** The Server can't take these, so the run would stand still. */
    #[DataProvider('noWholeNumbers')]
    public function testOtherTextsAreRefusedWithTheNameOfTheOption(string $text): void
    {
        foreach ([
            'retry_policy.max_attempts' => ['retry_policy' => ['max_attempts' => $text]],
            'retry_policy.backoff_seconds' => ['retry_policy' => ['backoff_seconds' => [$text]]],
            'start_to_close_timeout' => ['start_to_close_timeout' => $text],
        ] as $option => $options) {
            if ($text === '60 seconds' && $option === 'start_to_close_timeout') {
                continue;
            }
            try {
                WorkflowCommand::activity('send-email', [], $options);
                self::fail("{$option} took ".json_encode($text));
            } catch (\InvalidArgumentException $error) {
                self::assertStringContainsString($option, $error->getMessage());
            }
        }
    }

    /** @return iterable<string, array{string}> */
    public static function noWholeNumbers(): iterable
    {
        foreach (['60 seconds', '0x10', '1e3', '1.5', '-3', 'three'] as $text) {
            yield $text => [$text];
        }
    }

    public function testLocalActivityAndServiceOptionsTakeNumericStringsToo(): void
    {
        self::assertSame(['start_to_close_timeout' => 30], WorkflowCommand::canonicalLocalActivityOptions(['start_to_close_timeout' => '30']));
        self::assertSame(30, WorkflowCommand::serviceOperation('billing', 'invoices', 'create', [], ['wait_timeout_seconds' => '30'])
            ->attributes['wait_timeout_seconds']);
    }

    /**
     * @param callable(WorkflowContext): mixed $workflow
     * @return list<array<string, mixed>>
     */
    private static function commandsFor(callable $workflow): array
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, [], [], 'php-workers')->commands;
    }
}
