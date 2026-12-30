<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\CancellationScopeHistory;
use DurableWorkflow\Worker\CancellationScopeWaitFence;
use DurableWorkflow\Worker\CommittedCancellationScopeHistory;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** An inner scope is cancelled and cleans up, then the scope around it is cancelled. Server 3.81.0 recorded the runs. */
final class DeliveredScopeCleanupTest extends TestCase
{
    /** The Server repeats the receipt of the inner delivery for a wait that it had ended. */
    public function testAnOuterDeliveryRepeatsTheReceiptsOfTheInnerOne(): void
    {
        [$history, $committed] = self::committed('condition');
        [$inner, $outer] = self::all($history, 'CancellationScopeDeliveryPrepared');
        $cancelled = self::all($history, 'ConditionWaitCancelled')[0];
        $wait = $inner['payload']['wait_members'][0];
        $receipts = [['kind' => $wait['kind'], 'wait_id' => $wait['wait_id'], 'sequence' => $wait['sequence'], 'cancelled' => true, 'history_event_id' => $cancelled['id']]];
        $check = static fn (array $reachedBy) => CancellationScopeWaitFence::assertReceipts($receipts, $outer['payload']['wait_members'],
            $outer['payload']['descendant_members'], $history, $outer['id'], $reachedBy);

        self::assertSame($inner['id'], $committed->reachedBy[$inner['payload']['scope_id']]);
        $check($committed->reachedBy);
        foreach ([[], [$inner['payload']['scope_id'] => 'another-preparation'], [$outer['payload']['scope_id'] => $inner['id']]] as $wrong) {
            try {
                $check($wrong);
                self::fail('A receipt counts only for the delivery that reached its scope first.');
            } catch (InvalidArgumentException) {
            }
        }
    }

    #[DataProvider('forms')]
    public function testACleanupActivityIsNoMemberOfItsScope(string $form): void
    {
        [$history, $committed] = self::committed($form);
        [$inner, $outer] = self::all($history, 'CancellationScopeDeliveryPrepared');

        self::assertCount(2, $committed->deliveries);
        self::assertSame($inner['payload']['scope_id'], $outer['payload']['descendant_members'][0]['scope_id']);
        self::assertSame([], $outer['payload']['descendant_members'][0]['activity_members']);
    }

    /** @param \Closure(array<string, mixed>): array<string, mixed> $change */
    #[DataProvider('wrongProofs')]
    public function testACleanupActivityNeedsItsOwnProof(string $form, \Closure $change): void
    {
        [$history] = self::committed($form);
        $delivered = array_search('CancellationScopeDelivered', array_column($history, 'event_type'), true);
        foreach ($history as $at => $event) {
            if ($at > $delivered && $event['event_type'] === 'ActivityScheduled') {
                $history[$at]['payload'] = $change($event['payload']);
                break;
            }
        }

        $this->expectException(NonDeterministicWorkflow::class);
        self::read($form, $history);
    }

    /** It can't come before the delivery that it names. */
    #[DataProvider('forms')]
    public function testACleanupActivityComesAfterItsDelivery(string $form): void
    {
        [$history] = self::committed($form);
        $types = array_column($history, 'event_type');
        $delivered = (int) array_search('CancellationScopeDelivered', $types, true);
        $scheduled = (int) array_search('ActivityScheduled', array_slice($types, $delivered, null, true), true);
        [$history[$delivered], $history[$scheduled]] = [
            ['id' => $history[$scheduled]['id'], 'payload' => $history[$scheduled]['payload'], 'type' => 'ActivityScheduled', 'event_type' => 'ActivityScheduled'] + $history[$delivered],
            ['id' => $history[$delivered]['id'], 'payload' => $history[$delivered]['payload'], 'type' => 'CancellationScopeDelivered', 'event_type' => 'CancellationScopeDelivered'] + $history[$scheduled],
        ];

        $this->expectException(NonDeterministicWorkflow::class);
        self::read($form, $history);
    }

    /** @return iterable<string, array{string}> */
    public static function forms(): iterable
    {
        yield 'one local activity' => ['local'];
        yield 'a group' => ['group'];
    }

    /** @return iterable<string, array{string, \Closure}> */
    public static function wrongProofs(): iterable
    {
        foreach (['local' => 'local_preparation', 'group' => 'local_group_admission'] as $form => $holder) {
            yield "{$form}: no proof" => [$form, static function (array $payload) use ($holder): array {
                unset($payload[$holder]['cancellation_cleanup']);

                return $payload;
            }];
            foreach (['scope_id', 'operation_scope_id', 'request_id', 'root_request_id', 'delivery_history_event_id', 'preparation_history_event_id'] as $field) {
                yield "{$form}: another {$field}" => [$form, static function (array $payload) use ($holder, $field): array {
                    $payload[$holder]['cancellation_cleanup'][$field] = 'another';

                    return $payload;
                }];
            }
            yield "{$form}: not a local activity" => [$form, static fn (array $payload): array => ['local_activity' => false] + $payload];
        }
    }

    /** @return array{list<array<string, mixed>>, CommittedCancellationScopeHistory} */
    private static function committed(string $form): array
    {
        $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default', 'timestamp' => $event['recorded_at']],
            self::recorded($form)['history']);

        return [$history, self::read($form, $history)];
    }

    /** @param list<array<string, mixed>> $history */
    private static function read(string $form, array $history): CommittedCancellationScopeHistory
    {
        $run = self::recorded($form);

        return new CommittedCancellationScopeHistory($history, $run['run_id'], $run['workflow_id'], new CancellationScopeHistory($history, $run['run_id']),
            inspectOperationProjections: true);
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $form): array
    {
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/delivered-scope-cleanup.json'), true, flags: JSON_THROW_ON_ERROR)[$form];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function all(array $history, string $type): array
    {
        return array_values(array_filter($history, static fn (array $event): bool => $event['event_type'] === $type));
    }
}
