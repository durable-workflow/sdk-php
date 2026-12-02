<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkflowCommandPayloadTest extends TestCase
{
    #[DataProvider('invalidValues')]
    public function testInvalidPayloadsCanBeCaughtAtTheCommandCall(mixed $value, string $reason): void
    {
        $codec = new AvroPayloadCodec();
        $replay = (new Replayer($codec))->replay(
            static function (WorkflowContext $context) use ($value, $reason): int {
                $calls = [
                    fn () => $context->activity('work', [$value]),
                    fn () => $context->deferActivity('work', [$value]),
                    fn () => $context->localActivity('work', [$value]),
                    fn () => $context->childWorkflow('child', [$value]),
                    fn () => $context->deferChildWorkflow('child', [$value]),
                    fn () => $context->startChildWorkflow('child', [$value]),
                    fn () => $context->signalExternalWorkflow('target', 'received', [$value]),
                    fn () => $context->continueAsNew([$value]),
                    fn () => $context->upsertMemo(['entry' => $value]),
                    fn () => $context->serviceOperation('endpoint', 'service', 'operation', $value, ['idempotency_key' => 'example']),
                ];
                $caught = 0;
                foreach ($calls as $call) {
                    try {
                        $call();
                        self::fail('The invalid payload reached the command scheduler.');
                    } catch (CodecException $error) {
                        self::assertStringContainsString($reason, $error->getMessage());
                        ++$caught;
                    }
                }

                return $caught;
            },
            [],
            [],
            'workers',
            localActivityExecutor: static fn () => self::fail('The invalid local activity ran.'),
        );

        self::assertSame(['complete_workflow'], array_column($replay->commands, 'type'));
        self::assertSame(10, $codec->decodeEnvelope($replay->commands[0]['result']));
    }

    #[DataProvider('invalidValues')]
    public function testUncaughtPayloadFailureKeepsItsCodecError(mixed $value, string $reason): void
    {
        $this->expectException(CodecException::class);
        $this->expectExceptionMessage($reason);

        (new Replayer(new AvroPayloadCodec()))->replay(
            static fn (WorkflowContext $context): mixed => $context->activity('work', [$value]),
            [],
            [],
            'workers',
        );
    }

    /** @return iterable<string, array{mixed, string}> */
    public static function invalidValues(): iterable
    {
        yield 'integer map key' => [[1 => 'a'], 'invalid_map_key'];
        yield 'invalid UTF-8' => ["\xff", 'invalid_utf8'];
        yield 'unsupported object' => [new \stdClass(), 'unsupported_value_type'];
    }
}
