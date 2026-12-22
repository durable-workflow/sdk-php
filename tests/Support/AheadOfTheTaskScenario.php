<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowContext;

/** What a worker sends together with an activity's result when a local activity comes next in a saga (sdk-php#826), recorded on Native 3.74.0. */
final class AheadOfTheTaskScenario
{
    public const WORKFLOW = 'golden.ahead-of-the-task';

    /**
     * The workflow task runs the local activity and completes. The replay ahead of it sends nothing.
     *
     * @param list<array<string, mixed>> $history up to the finished activity
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(array $history, array $input, array $task): array
    {
        $codec = new AvroPayloadCodec();
        $local = static fn (string $type, array $arguments): array => ['outcome' => 'completed', 'result' => $arguments[1], 'attempts' => []];
        $unsent = $history;
        $last = array_key_last($unsent);
        $unsent[$last] = [...$unsent[$last], 'id' => null, 'recorded_at' => null, 'timestamp' => null];
        try {
            $ahead = (new Replayer($codec))->replay(self::workflow(...), $unsent, $input, 'regression-corpus', $task, allowNewSideEffects: false)->commands;
        } catch (\Throwable) {
            $ahead = [];
        }

        $commands = (new Replayer($codec))->replay(self::workflow(...), $history, $input, 'regression-corpus', $task, $local)->commands;
        $types = array_map(static fn (array $command): array => ['type' => $command['type']], $commands);
        $types[0]['sent_with_the_activity'] = array_column($ahead, 'type');

        return $types;
    }

    public static function workflow(WorkflowContext $context, string $mode): string
    {
        return $context->saga()->run(static function (Saga $saga) use ($context, $mode): string {
            $context->activity('mark', [$mode, 'book']);
            $saga->addCompensation('mark', [$mode, 'UNBOOK']);
            $context->localActivity('mark', [$mode, 'loc']);

            return 'fine';
        });
    }
}
