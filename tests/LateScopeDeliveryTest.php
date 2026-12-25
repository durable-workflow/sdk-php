<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DateTimeImmutable;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** server#2054: the cancellation of a scope arrives after its cleanup time. The histories are from SDK 3.70.0. */
final class LateScopeDeliveryTest extends TestCase
{
    /** @return iterable<string, array{string}> */
    public static function steps(): iterable
    {
        foreach (['timer', 'activity', 'condition', 'child'] as $step) {
            yield $step => [$step];
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function deliveries(): iterable
    {
        foreach (self::steps() as $step => $_) {
            yield "{$step}, nothing prepared" => [$step, 'CancellationScopeDeliveryPrepared'];
            yield "{$step}, already prepared" => [$step, 'after the preparation'];
        }
    }

    #[DataProvider('steps')]
    public function testARunThatStandsStillAsksForItsDelivery(string $step): void
    {
        $requested = self::replay($step, self::recorded($step, 'requested'))->cancellationScopeDelivery;
        self::assertNotNull($requested);
        self::assertNull($requested->preparationHistoryEventId);
        $prepared = self::replay($step, self::recorded($step, 'prepared'))->cancellationScopeDelivery;
        self::assertNotNull($prepared?->preparationHistoryEventId);
    }

    #[DataProvider('deliveries')]
    public function testARunGoesOnAfterALateDelivery(string $step, string $lateFrom): void
    {
        $run = self::late(self::recorded($step, 'delivered'), $lateFrom, '+5 seconds');
        [$left, $cleanup] = self::cleanup($step, $run);
        self::assertGreaterThan(4.5, $left);
        self::assertLessThanOrEqual(5.0, $left);
        self::assertSame('start_timer', $cleanup->commands[0]['type']);
    }

    /** From Server 3.79.0 on, the old fields hold a date up to a year ahead. */
    public function testTheEndOfTheCleanupIsNotTheFarDate(): void
    {
        $run = self::recorded('condition', 'delivered');
        $old = $run['history'][3]['payload']['cancellation']['root_context']['cleanup_deadline_at'];
        $far = self::format((new DateTimeImmutable($old))->modify('+1 year'));
        $run = json_decode(str_replace($old, $far, json_encode($run, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES)), true, flags: JSON_THROW_ON_ERROR);
        [$left] = self::cleanup('condition', $run);
        self::assertGreaterThan(86400 * 364, $left, 'Without the field, the old one counts as before.');

        $last = array_key_last($run['history']);
        $run['history'][$last]['payload']['cleanup_ends_at'] = $old;
        [$left] = self::cleanup('condition', $run);
        self::assertGreaterThan(4.0, $left);
        self::assertLessThanOrEqual(5.0, $left);
    }

    /** @return array{float, ReplayResult} */
    private static function cleanup(string $step, array $run): array
    {
        $left = -1.0;
        $result = self::replay($step, $run, $left, $end);
        foreach ($run['history'] as $event) {
            if (isset($event['payload']['cleanup_ends_at'])) {
                self::assertSame($event['payload']['cleanup_ends_at'], $end === null ? null : self::format($end));
            }
        }

        return [$left, $result];
    }

    private static function replay(string $step, array $run, float &$left = -1.0, ?DateTimeImmutable &$end = null): ReplayResult
    {
        $workflow = static function (WorkflowContext $context, string $step) use (&$left, &$end): void {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $step, &$left, &$end): void {
                $scope->cancel('give up', 5);
                try {
                    match ($step) {
                        'timer' => $context->sleep(3600),
                        'activity' => $context->activity('never', [], ['queue' => 'nobody']),
                        'condition' => $context->waitCondition(static fn (): bool => false, 'never'),
                        'child' => $context->childWorkflow('never', [], ['queue' => 'nobody']),
                    };
                } catch (WorkflowCancelled $cancelled) {
                    $left = $cancelled->context->remaining();
                    $end = $cancelled->context->deadline();
                    $context->cancellationShield(static fn () => $context->sleep(1));
                }
            });
        };

        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $run['history'], [$step], 'default',
            ['workflow_id' => $run['workflow_id'], 'run_id' => $run['run_id'], 'condition_wait_resolution_clock_authoring' => true]);
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $step, string $state): array
    {
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/late-scope-delivery.json'), true, flags: JSON_THROW_ON_ERROR)['steps'][$step][$state];
    }

    /** The same run with a delivery one minute later. */
    private static function late(array $run, string $from, string $cleanup): array
    {
        $late = false;
        foreach ($run['history'] as &$event) {
            $late = $late || $event['event_type'] === $from;
            if ($late) {
                $event['recorded_at'] = self::format((new DateTimeImmutable($event['recorded_at']))->modify('+1 minute'));
                if (isset($event['payload']['cancelled_at'])) {
                    $event['payload']['cancelled_at'] = self::format((new DateTimeImmutable($event['payload']['cancelled_at']))->modify('+1 minute'));
                }
                if ($event['event_type'] === 'CancellationScopeDelivered') {
                    $event['payload']['cleanup_ends_at'] = self::format((new DateTimeImmutable($event['recorded_at']))->modify($cleanup));
                }
            }
            $late = $late || ($from === 'after the preparation' && $event['event_type'] === 'CancellationScopeDeliveryPrepared');
        }

        return $run;
    }

    private static function format(DateTimeImmutable $time): string
    {
        return $time->format('Y-m-d\TH:i:s.u\Z');
    }
}
