<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\NativeScopeLeaveScenario;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Records in a scope whose cancellation was delivered: https://github.com/durable-workflow/sdk-php/issues/819 */
final class ScopeLeaveRecordTest extends TestCase
{
    #[DataProvider('records')]
    public function testACancelledScopeAcceptsARecord(string $kind, string $type): void
    {
        ['history' => $history, 'workflow' => $recorded] = self::recorded("replay-regressions/native-scope-leave-{$kind}");
        $delivered = array_search('CancellationScopeDelivered', array_column($history, 'event_type'), true);

        $commands = $this->replay(static fn (WorkflowContext $context): string => NativeScopeLeaveScenario::workflow($context, $kind),
            array_slice($history, 0, $delivered + 1), $recorded['task'])->commands;

        self::assertSame([$type, 'schedule_activity'], array_column($commands, 'type'));
        self::assertArrayNotHasKey('cancellation_scope_id', $commands[0]);
    }

    /** @return iterable<string, array{string, string}> */
    public static function records(): iterable
    {
        yield 'side effect' => ['side-effect', 'record_side_effect'];
        yield 'version marker' => ['version', 'record_version_marker'];
        yield 'memo' => ['memo', 'upsert_memo'];
        yield 'search attributes' => ['attributes', 'upsert_search_attributes'];
    }

    #[DataProvider('refusals')]
    public function testARunThatWentOnAfterAnEarlierWorkersRefusalStillReplays(string $kind): void
    {
        ['history' => $history, 'workflow' => $recorded] = self::recorded("scope-leave/{$kind}-refused-on-an-earlier-worker");
        $refused = [];
        $workflow = static function (WorkflowContext $context) use ($kind, &$refused): string {
            try {
                $context->cancellationScope(static function (CancellationScope $scope) use ($context, $kind, &$refused): void {
                    $scope->cancel('own request');
                    try {
                        $context->sleep(300);
                    } catch (WorkflowCancelled $cancelled) {
                        try {
                            $kind === 'memo' ? $context->upsertMemo(['left' => 'yes']) : $context->sideEffect(static fn (): string => 'leaving');
                        } catch (WorkflowClaimAborted $error) {
                            $refused[] = $error->getMessage();
                        }
                        throw $cancelled;
                    }
                });
            } catch (WorkflowCancelled) {
                return 'caught '.$context->activity(NativeScopeLeaveScenario::STEP, ['after']);
            }

            return 'ended';
        };

        $commands = $this->replay($workflow, $history, $recorded['task'])->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame(['cancellation_scope_cleanup_authority_missing: a delivered scope cannot admit a new command.'], $refused);
    }

    /** @return iterable<string, array{string}> */
    public static function refusals(): iterable
    {
        yield 'side effect' => ['side-effect'];
        yield 'memo' => ['memo'];
    }

    public function testAVersionCallAddedToACancelledScopeSelectsTheOldPath(): void
    {
        ['history' => $history, 'workflow' => $recorded] = self::recorded('scope-leave/side-effect-refused-on-an-earlier-worker');
        $version = null;
        $workflow = static function (WorkflowContext $context) use (&$version): string {
            try {
                $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$version): void {
                    $scope->cancel('own request');
                    try {
                        $context->sleep(300);
                    } finally {
                        $version = $context->getVersion('added later', -1, 1);
                    }
                });
            } catch (WorkflowCancelled) {
                return 'caught '.$context->activity(NativeScopeLeaveScenario::STEP, ['after']);
            }

            return 'ended';
        };

        self::assertSame(['complete_workflow'], array_column($this->replay($workflow, $history, $recorded['task'])->commands, 'type'));
        self::assertSame(-1, $version);
    }

    /**
     * @param callable(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function replay(callable $workflow, array $history, array $task): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue', ['workflow_type' => 'leave', ...$task],
            allowCancellationScopeAuthoring: true, replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true,
            cancellationScopes: CancellationScopeCapability::version1WithWaits());
    }

    /** @return array{history: list<array<string, mixed>>, workflow: array<string, mixed>} */
    private static function recorded(string $name): array
    {
        return json_decode((string) file_get_contents(__DIR__."/fixtures/{$name}.json"), true, flags: JSON_THROW_ON_ERROR);
    }
}
