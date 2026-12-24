<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * What no Server can accept is refused in the line where the workflow writes it, before the SDK looks at the history.
 * Before 3.71.0, the Server refused the whole task and the worker sent it again without an end (.github#989).
 */
final class StepValuesTest extends TestCase
{
    /** @return iterable<string, array{Closure(WorkflowContext): mixed, string}> */
    public static function refused(): iterable
    {
        $names = [
            'The activity type' => static fn (WorkflowContext $x, string $v): mixed => $x->activity($v),
            'The child workflow type' => static fn (WorkflowContext $x, string $v): mixed => $x->childWorkflow($v),
            'The change ID' => static fn (WorkflowContext $x, string $v): mixed => $x->patched($v),
            'The service endpoint name' => static fn (WorkflowContext $x, string $v): mixed => $x->serviceOperation($v, 's', 'o'),
            'The service name' => static fn (WorkflowContext $x, string $v): mixed => $x->serviceOperation('e', $v, 'o'),
            'The service operation name' => static fn (WorkflowContext $x, string $v): mixed => $x->serviceOperation('e', 's', $v),
        ];
        foreach ($names as $what => $step) {
            foreach (['empty' => '', 'spaces' => '   ', 'an invisible space' => "\u{200B}"] as $form => $value) {
                yield "{$what}, {$form}" => [static fn (WorkflowContext $x): mixed => $step($x, $value), "{$what} must not be empty."];
            }
            foreach (['a space before' => ' x', 'a line break behind' => "x\n", 'a hard space behind' => "x\u{A0}"] as $form => $value) {
                yield "{$what}, {$form}" => [static fn (WorkflowContext $x): mixed => $step($x, $value), "{$what} must not begin or end with a space. It is ".json_encode($value)];
            }
        }
        yield 'version range' => [static fn (WorkflowContext $x): mixed => $x->getVersion('routing', 3, 2), 'The change ID routing has the minimum version 3 and the maximum version 2.'];
        yield 'version out of range' => [static fn (WorkflowContext $x): mixed => $x->getVersion('routing', -2_147_483_649, 2), 'The change ID routing has the minimum version -2147483649'];
        yield 'signal name' => [static fn (WorkflowContext $x): mixed => $x->signalExternalWorkflow('w', ' go'), 'The signal name must not begin or end with a space. It is " go".'];
        yield 'target workflow ID' => [static fn (WorkflowContext $x): mixed => $x->signalExternalWorkflow('w ', 'go'), 'The target workflow ID must not begin'];
        yield 'target run ID' => [static fn (WorkflowContext $x): mixed => $x->signalExternalWorkflow('w', 'go', runId: 'r '), 'The target run ID must not begin'];
        yield 'service option' => [static fn (WorkflowContext $x): mixed => $x->serviceOperation('e', 's', 'o', options: ['idempotency_key' => ' k']),
            'The service option idempotency_key must not begin'];
        yield 'child queue' => [static fn (WorkflowContext $x): mixed => $x->childWorkflow('c', options: ['queue' => ' ']), 'The queue of the child workflow must not be empty.'];
        yield 'stream name' => [static function (WorkflowContext $x): void { $x->closeWorkflowStream(' '); }, 'The name of the workflow stream must not be empty.'];
        yield 'stream reason' => [static function (WorkflowContext $x): void { $x->errorWorkflowStream('out', ''); }, 'The error reason of the workflow stream must not be empty.'];
        foreach (['an empty map' => AvroMapValue::fromPairs([]), 'a map' => ['k' => 'v'], 'an object' => new \stdClass()] as $form => $value) {
            yield "search attribute, {$form}" => [static function (WorkflowContext $x) use ($value): void { $x->upsertSearchAttributes(['a' => $value]); }, "Search attribute [a] can't hold a map or an object."];
        }
        foreach ([
            ['retry_policy' => 'often', 'retry_policy must be a map of options.'],
            ['retry_policy' => ['max_attempts' => true], 'retry_policy.max_attempts must be a whole number of at least 1, such as 3. It is true.'],
            ['retry_policy' => ['max_attempts' => 0], 'retry_policy.max_attempts must be a whole number of at least 1, such as 3. It is 0.'],
            ['retry_policy' => ['backoff_seconds' => 5], 'retry_policy.backoff_seconds must be a list.'],
            ['retry_policy' => ['backoff_seconds' => ['first' => 5]], 'retry_policy.backoff_seconds must be a list.'],
            ['retry_policy' => ['backoff_seconds' => [1, null]], 'retry_policy.backoff_seconds must be a whole number of at least 0, such as 3. It is null.'],
            ['retry_policy' => ['backoff_seconds' => [-1]], 'retry_policy.backoff_seconds must be a whole number of at least 0, such as 3. It is -1.'],
            ['retry_policy' => ['non_retryable_error_types' => 'Declined'], 'retry_policy.non_retryable_error_types must be a list.'],
            ['retry_policy' => ['non_retryable_error_types' => ['Declined', ' ']], 'retry_policy.non_retryable_error_types must hold non-empty texts.'],
        ] as $case) {
            [$options, $message] = [['retry_policy' => $case['retry_policy']], $case[0]];
            yield 'Remote activity '.json_encode($options) => [static fn (WorkflowContext $x): mixed => $x->activity('a', options: $options), 'Remote activity '.$message];
            if (($options['retry_policy']['non_retryable_error_types'] ?? null) === ['Declined', ' ']) {
                continue;
            }
            yield 'Child workflow '.json_encode($options) => [static fn (WorkflowContext $x): mixed => $x->childWorkflow('c', options: $options), 'Child workflow '.$message];
        }
        foreach ([true, 0, -5, [1]] as $limit) {
            yield 'activity limit '.json_encode($limit) => [static fn (WorkflowContext $x): mixed => $x->activity('a', options: ['start_to_close_timeout' => $limit]),
                'Remote activity start_to_close_timeout must be a whole number of at least 1. It is '.json_encode($limit)];
            yield 'child limit '.json_encode($limit) => [static fn (WorkflowContext $x): mixed => $x->childWorkflow('c', options: ['run_timeout_seconds' => $limit]),
                'Child workflow run_timeout_seconds must be a whole number of at least 1. It is '.json_encode($limit)];
        }
    }

    /** @param Closure(WorkflowContext): mixed $step */
    #[DataProvider('refused')]
    public function testTheStepIsRefusedBeforeTheHistoryIsRead(Closure $step, string $message): void
    {
        // A workflow that catches the error takes the same way in every replay, whatever the history holds next.
        $workflow = static function (WorkflowContext $x) use ($step): mixed {
            try {
                $step($x);
            } catch (InvalidArgumentException $error) {
                return $x->activity('caught', [$error->getMessage()]);
            }

            return 'sent';
        };
        $codec = new AvroPayloadCodec();
        $commands = (new Replayer($codec))->replay($workflow, [], [], 'queue')->commands;
        self::assertSame(['schedule_activity'], array_column($commands, 'type'));
        self::assertStringContainsString($message, $codec->decodeEnvelope($commands[0]['arguments'])[0]);

        $history = [['event_type' => 'ActivityCompleted', 'payload' => ['sequence' => 1, 'activity_type' => 'caught', 'result' => $codec->envelope('done')]]];
        self::assertSame(['complete_workflow'], array_column((new Replayer($codec))->replay($workflow, $history, [], 'queue')->commands, 'type'));
    }

    public function testWhatTheServerAcceptsIsStillSent(): void
    {
        $sent = static fn (Closure $step): array => (new Replayer(new AvroPayloadCodec()))->replay($step, [], [], 'queue')->commands[0];

        // An activity's empty queue means the workflow's own queue.
        self::assertSame('schedule_activity', $sent(static fn (WorkflowContext $x): mixed => $x->activity('a b', options: ['queue' => '']))['type']);
        self::assertSame(['max_attempts' => 3, 'backoff_seconds' => [0, 2]], $sent(static fn (WorkflowContext $x): mixed => $x->childWorkflow('c',
            options: ['retry_policy' => ['max_attempts' => '3', 'backoff_seconds' => [0, 2.0]]]))['retry_policy']);
        $types = ['retry_policy' => ['non_retryable_error_types' => ['Declined', '']]];
        self::assertSame($types['retry_policy'], $sent(static fn (WorkflowContext $x): mixed => $x->childWorkflow('c', options: $types))['retry_policy']);
        self::assertArrayNotHasKey('retry_policy', $sent(static fn (WorkflowContext $x): mixed => $x->activity('a', options: ['retry_policy' => ''])));
        self::assertNull($sent(static fn (WorkflowContext $x): mixed => $x->activity('a', options: ['start_to_close_timeout' => null]))['start_to_close_timeout'] ?? null);
    }
}
