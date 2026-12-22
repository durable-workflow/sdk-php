<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The cases of patched() that every SDK runs. The fixture is a copy of
 * conformance/versioning/patched-cases.json in durable-workflow/.github.
 */
final class PatchedSharedCasesTest extends TestCase
{
    private const FIELDS = ['type', 'change_id', 'version', 'min_supported', 'max_supported', 'delay_seconds'];

    /** @param array{history: list<array<string, mixed>>, workflow: list<array<string, mixed>>, decisions: list<bool>, commands: list<array<string, mixed>>} $case */
    #[DataProvider('cases')]
    public function testPatchedDecidesAsInEveryOtherSdk(array $case): void
    {
        $decisions = [];
        $workflow = static function (WorkflowContext $context) use ($case, &$decisions): string {
            $decisions = []; // The shared decisions belong to one execution of the workflow code.
            $skip = false;
            foreach ($case['workflow'] as $step) {
                if (isset($step['patched'])) {
                    $decisions[] = $active = $context->patched($step['patched']);
                    $skip = !$active;
                    continue;
                }
                if (isset($step['deprecate_patch'])) {
                    $context->deprecatePatch($step['deprecate_patch']);
                } elseif (!$skip) {
                    $context->sleep($step['timer']);
                }
                $skip = false;
            }

            return 'done';
        };
        $history = [];
        foreach ($case['history'] as $index => $event) {
            $history[] = ['sequence' => $index + 1, 'event_type' => $event['type'], 'timestamp' => $event['recorded_at'],
                'recorded_at' => $event['recorded_at'], 'payload' => $event['payload']];
        }

        $commands = (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue')->commands;

        self::assertSame($case['decisions'], $decisions);
        self::assertEquals($case['commands'], array_map(
            static fn (array $command): array => array_intersect_key($command, array_flip(self::FIELDS)),
            $commands,
        ));
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function cases(): iterable
    {
        $file = json_decode((string) file_get_contents(__DIR__.'/fixtures/shared/patched-cases.json'), true, flags: JSON_THROW_ON_ERROR);
        self::assertCount(10, $file['cases']);
        foreach ($file['cases'] as $case) {
            yield $case['name'] => [$case];
        }
    }
}
