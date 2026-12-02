<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\ActivityTimeoutKind;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ActivityTimedOutTest extends TestCase
{
    #[DataProvider('timeoutKinds')]
    public function testRecordedActivityTimeoutExposesItsDeadline(?string $recordedKind, ?ActivityTimeoutKind $expected): void
    {
        $history = [
            ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 1, 'activity_type' => 'work']],
            [
                'event_type' => 'ActivityTimedOut',
                'payload' => ['sequence' => 1, 'activity_type' => 'work', 'message' => 'Deadline expired.']
                    + ($recordedKind === null ? [] : ['timeout_kind' => $recordedKind]),
            ],
        ];
        $codec = new AvroPayloadCodec();
        $replay = (new Replayer($codec))->replay(
            static function (WorkflowContext $context) use ($expected, $recordedKind): string {
                try {
                    $context->activity('work');
                } catch (ActivityFailed $failure) {
                    self::assertInstanceOf(ActivityTimedOut::class, $failure);
                    self::assertSame($expected, $failure->timeoutKind);
                    self::assertSame($recordedKind, $failure->failure['timeout_kind'] ?? null);
                    self::assertSame('ActivityTimedOut', $failure->historyEventType);

                    return $failure->getMessage();
                }

                self::fail('Expected the recorded timeout to be thrown.');
            },
            $history,
            [],
            'workers',
        );
        self::assertSame('Deadline expired.', $codec->decodeEnvelope($replay->commands[0]['result']));
    }

    /** @return iterable<string, array{?string, ?ActivityTimeoutKind}> */
    public static function timeoutKinds(): iterable
    {
        foreach (ActivityTimeoutKind::cases() as $kind) {
            yield $kind->value => [$kind->value, $kind];
        }
        yield 'old history' => [null, null];
        yield 'unrecognized kind' => ['future_deadline', null];
    }
}
