<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Tests\Support\RedriveFixtureRegistry;
use DurableWorkflow\Tests\Support\RedriveSuccessorHistory;
use DurableWorkflow\Tests\Support\ReplayRegressionFixture;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowCommand;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

final class TypedSearchAttributeReplayTest extends TestCase
{
    public function testChangingOnlyADeclaredTypeRefusesReplay(): void
    {
        try {
            $this->replay(['Stage' => 'keyword'], ['Stage' => 'string']);
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('search_attribute_type_mismatch', $error->reason);
            self::assertSame(1, $error->sequence);
            self::assertStringNotContainsString('private-stage-value', $error->getMessage());

            return;
        }
        self::fail('An unchanged value must not hide a changed declared type.');
    }

    public function testAnExplicitTypeDeclarationIsSentWithTheCommand(): void
    {
        $command = WorkflowCommand::upsertSearchAttributes(['Stage' => 'greeting'], ['Stage' => 'keyword']);

        self::assertSame(['Stage' => 'keyword'], $command->toWire(new AvroPayloadCodec(), 'test')['attribute_types'] ?? null);
    }

    public function testIdenticalTypeIdentityReplays(): void
    {
        self::assertSame(['complete_workflow'], $this->replay(['Stage' => 'keyword'], ['Stage' => 'keyword']));
    }

    public function testExistingOneArgumentCallsKeepTheirWireShape(): void
    {
        self::assertSame(
            ['type' => 'upsert_search_attributes', 'attributes' => ['Stage' => 'greeting']],
            WorkflowCommand::upsertSearchAttributes(['Stage' => 'greeting'])->toWire(new AvroPayloadCodec(), 'test'),
        );
    }

    public function testAllCanonicalTypesAndMapOrderingRoundTrip(): void
    {
        $attributes = ['Text' => 'hello', 'Stage' => 'ready', 'Tags' => [' first ', 'second'],
            'Count' => 42, 'Ratio' => 1.25, 'Ready' => true, 'At' => '2026-11-04T12:00:00.123456+02:00'];
        $types = ['Text' => 'string', 'Stage' => 'keyword', 'Tags' => 'keyword_list',
            'Count' => 'int', 'Ratio' => 'float', 'Ready' => 'bool', 'At' => 'datetime'];
        self::assertSame(['complete_workflow'], $this->replay($types, array_reverse($types, true), $attributes));
        $wire = WorkflowCommand::upsertSearchAttributes($attributes, $types)->toWire(new AvroPayloadCodec(), 'test');
        self::assertSame($types, $wire['attribute_types']);
        self::assertSame($attributes, $wire['attributes']);
    }

    public function testOnlyDeclaredTypesAreCompared(): void
    {
        $attributes = ['Stage' => 'ready', 'Count' => 2, 'Gone' => null];
        self::assertSame(['complete_workflow'], $this->replay(['Stage' => 'keyword'], ['Count' => 'int', 'Stage' => 'keyword'], $attributes));
        self::assertSame(['complete_workflow'], $this->replay([], ['Count' => 'int', 'Stage' => 'keyword'], $attributes));
        self::assertSame(['complete_workflow'], $this->replay(['Gone' => 'keyword'], ['Count' => 'int', 'Gone' => 'keyword', 'Stage' => 'keyword'], $attributes));
        self::assertArrayNotHasKey('attribute_types', WorkflowCommand::upsertSearchAttributes(['Stage' => null], [])->toWire(new AvroPayloadCodec(), 'test'));
    }

    public function testRedriveFixturePinsTypeChangesAtTheReusedStep(): void
    {
        $path = RedriveFixtureRegistry::path('redrive-reused-search-attribute-type-changed');
        $fixture = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
        self::assertNull(RedriveSuccessorHistory::violation($fixture, ['MemoUpserted', 'SearchAttributesUpserted']));
        $tasks = ReplayRegressionFixture::executeFile($path);
        self::assertSame([['type' => 'replay_error', 'reason' => 'search_attribute_type_mismatch', 'sequence' => 2]], $tasks[0]['command_sequence']);
    }

    /**
     * @param array<string, string> $authoredTypes
     * @param array<string, string> $recordedTypes
     * @param array<string, mixed> $attributes
     * @return list<string>
     */
    private function replay(array $authoredTypes, array $recordedTypes, array $attributes = ['Stage' => 'private-stage-value']): array
    {
        $payload = ['sequence' => 1, 'attributes' => $attributes, 'attribute_types' => $recordedTypes, 'merged' => $attributes];
        $result = (new Replayer(new AvroPayloadCodec()))->replay(
            static function (WorkflowContext $context) use ($authoredTypes, $attributes): string {
                $context->upsertSearchAttributes($attributes, $authoredTypes);

                return 'done';
            },
            [['event_type' => 'SearchAttributesUpserted', 'payload' => $payload]],
            [],
            'typed-search-replay',
        );

        return array_column($result->commands, 'type');
    }
}
