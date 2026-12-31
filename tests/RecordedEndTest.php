<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DomainException;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Refused;

require_once __DIR__.'/Support/Refused.php';

/** A replay test reports a workflow that ends in another way (sdk-php#941). The files are from conformance/recorded-ends in durable-workflow/.github. */
final class RecordedEndTest extends TestCase
{
    public function testTheUnchangedWorkflowReplays(): void
    {
        $end = static fn (string $file, callable $workflow): ?string => self::replay($file, $workflow)->commands[0]['type'] ?? null;
        self::assertSame('complete_workflow', $end('complete', static fn (WorkflowContext $context): string => 'done'));
        // This history names the build of the next run, so there is nothing left to do.
        self::assertNull($end('continue', static fn (WorkflowContext $context): mixed => $context->continueAsNew(['complete'])));

        $this->expectException(Refused::class);
        self::replay('fail', static fn (WorkflowContext $context): mixed => throw new Refused('Another message.'));
    }

    /** @return iterable<string, array{string, callable, string}> */
    public static function changes(): iterable
    {
        yield 'another result' => ['complete', static fn (WorkflowContext $context): string => 'changed',
            "The workflow's result differs from the recorded one (recorded -> now):\n  \"done\" -> \"changed\"\n"];
        yield 'no end' => ['complete', static fn (WorkflowContext $context): mixed => $context->sleep(60),
            'The workflow completed in the history, and now it still waits.'];
        yield 'an error instead of a result' => ['complete', static fn (WorkflowContext $context): mixed => throw new DomainException('No stock.'),
            'The workflow completed in the history, and now it fails with DomainException: No stock.'];
        yield 'another error' => ['fail', static fn (WorkflowContext $context): mixed => throw new DomainException('not today'),
            'The workflow failed with Refused in the history, and now with DomainException: not today.'];
        yield 'a result instead of an error' => ['fail', static fn (WorkflowContext $context): string => 'done',
            'The workflow failed in the history, and now it completes.'];
        yield 'a next run instead of an error' => ['fail', static fn (WorkflowContext $context): mixed => $context->continueAsNew(['complete']),
            'A workflow that has ended cannot replay as a continuation.'];
        yield 'no next run' => ['continue', static fn (WorkflowContext $context): string => 'done', 'without its recorded continue-as-new.'];
        yield 'an error instead of a next run' => ['continue', static fn (WorkflowContext $context): mixed => throw new DomainException('No stock.'),
            'The workflow continued as new in the history, and now it fails with DomainException: No stock.'];
    }

    #[DataProvider('changes')]
    public function testAChangedEndFailsTheReplay(string $file, callable $workflow, string $message): void
    {
        $this->expectException(NonDeterministicWorkflow::class);
        $this->expectExceptionMessage($message);
        self::replay($file, $workflow);
    }

    /** @return iterable<string, array{string, callable, string}> */
    public static function newSteps(): iterable
    {
        $steps = [
            'a condition that holds at once' => [static fn (WorkflowContext $context): mixed => $context->waitCondition(static fn (): bool => true), 'open_condition_wait, resolve_condition_wait'],
            'a side effect' => [static fn (WorkflowContext $context): mixed => $context->sideEffect(static fn (): int => 1), 'record_side_effect'],
            'search attributes' => [static fn (WorkflowContext $context): mixed => $context->upsertSearchAttributes(['Stage' => 'last']), 'upsert_search_attributes'],
        ];
        foreach ($steps as $name => [$step, $types]) {
            yield "{$name}, completed" => ['complete', $step, 'The workflow completed in the history, and now it takes more steps before that: '.$types.'.'];
            yield "{$name}, failed" => ['fail', $step, 'The workflow failed in the history, and now it takes more steps before that: '.$types.'.'];
        }
    }

    #[DataProvider('newSteps')]
    public function testANewStepBeforeTheSameEndFailsTheReplay(string $file, callable $step, string $message): void
    {
        $this->expectException(NonDeterministicWorkflow::class);
        $this->expectExceptionMessage($message);
        self::replay($file, static function (WorkflowContext $context) use ($file, $step): string {
            $step($context);

            return $file === 'complete' ? 'done' : throw new Refused('not today');
        });
    }

    /** The recorded run took the old code, so a change behind a version marker isn't a new step. */
    public function testAVersionMarkerBeforeTheEndTakesTheOldCode(): void
    {
        foreach (['complete', 'fail'] as $file) {
            $version = null;
            $workflow = static function (WorkflowContext $context) use ($file, &$version): string {
                $version = $context->getVersion('change', -1, 1);

                return $file === 'complete' ? 'done' : throw new Refused('not today');
            };
            try {
                self::replay($file, $workflow);
            } catch (Refused) {
            }
            self::assertSame(-1, $version);
        }
    }

    public function testAResultOutsideTheHistoryIsNamed(): void
    {
        $history = [['event_type' => 'WorkflowCompleted', 'payload' => ['output' => ['codec' => 'avro', 'external_payload' => ['reference_id' => 'ep_1']]]]];
        $replay = (new Replayer(new AvroPayloadCodec()))->replay(static fn (WorkflowContext $context): string => 'done', $history, [], 'ends');
        self::assertCount(1, $replay->argumentsNotCompared);
        self::assertStringStartsWith('the result of the workflow: ', $replay->argumentsNotCompared[0]);
    }

    /** @return iterable<string, array{string}> */
    public static function endsOfTheServer(): iterable
    {
        yield 'cancelled' => ['WorkflowCancelled'];
        yield 'terminated' => ['WorkflowTerminated'];
        yield 'timed out' => ['WorkflowTimedOut'];
    }

    #[DataProvider('endsOfTheServer')]
    public function testAnEndThatTheWorkflowDidNotDecideIsNotCompared(string $event): void
    {
        $replay = (new Replayer(new AvroPayloadCodec()))->replay(static fn (WorkflowContext $context): string => 'done',
            [['event_type' => $event, 'payload' => []]], [], 'ends');
        self::assertSame('complete_workflow', $replay->commands[0]['type']);
    }

    private static function replay(string $file, callable $workflow): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(
            static fn (WorkflowContext $context, string $how): mixed => $workflow($context),
            (string) file_get_contents(__DIR__."/fixtures/shared/recorded-ends/{$file}.json"),
            'ends',
        );
    }
}
