<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** History holds a value as it was at the moment of the call, also if the workflow changes its object right after. */
final class ChangedAfterTheCallTest extends TestCase
{
    public function testAChangedSideEffectValueIsRecordedAsItWasReturned(): void
    {
        $codec = self::codecForCarts();
        $workflow = static function (WorkflowContext $context): mixed {
            $cart = $context->sideEffect(static fn (): \ArrayObject => new \ArrayObject(['book']));
            $cart->append('pen');

            return $context->activity('show', [$cart]);
        };

        $first = (new Replayer($codec))->replay($workflow, [], [], 'queue')->commands;
        self::assertSame(['book'], self::items($codec->decode($first[0]['result'])));
        self::assertSame(['book', 'pen'], self::items($codec->decodeEnvelope($first[1]['arguments'])[0]));

        $history = [['sequence' => 1, 'event_type' => 'SideEffectRecorded', 'payload' => [
            'sequence' => 1, 'result' => $first[0]['result'], 'payload_codec' => $codec->name(),
        ]]];
        $second = (new Replayer($codec))->replay($workflow, $history, [], 'queue')->commands;
        self::assertCount(1, $second);
        self::assertSame($first[1]['arguments'], $second[0]['arguments'], 'A new worker adds the pen once.');
    }

    /** @param \Closure(WorkflowContext, \ArrayObject<int, string>): mixed $call */
    #[DataProvider('calls')]
    public function testAnArgumentIsSentAsItWasAtTheCall(\Closure $call): void
    {
        $codec = self::codecForCarts();
        $commands = (new Replayer($codec))->replay(
            static fn (WorkflowContext $context): mixed => $call($context, new \ArrayObject(['book'])), [], [], 'queue')->commands;
        $sent = array_values(array_filter($commands, static fn (array $command): bool => isset($command['arguments'])));

        self::assertNotSame([], $sent);
        self::assertSame(['book'], self::items($codec->decodeEnvelope($sent[0]['arguments'])[0]));
    }

    #[DataProvider('calls')]
    public function testTheSdkCodecRefusesAnObjectAtTheCall(\Closure $call): void
    {
        $this->expectException(CodecException::class);
        $this->expectExceptionMessage('adapt ArrayObject before Avro encoding');
        (new Replayer(new AvroPayloadCodec()))->replay(
            static fn (WorkflowContext $context): mixed => $call($context, new \ArrayObject(['book'])), [], [], 'queue');
    }

    /** @return iterable<string, array{\Closure}> */
    public static function calls(): iterable
    {
        $change = static fn (WorkflowContext $context, \ArrayObject $cart) => static function () use ($context, $cart): mixed {
            $cart->append('pen');

            return $context->sleep(60);
        };
        foreach (['deferActivity', 'deferChildWorkflow'] as $kind) {
            yield "{$kind} before all()" => [static function (WorkflowContext $context, \ArrayObject $cart) use ($kind): mixed {
                $operation = $context->{$kind}('show', [$cart]);
                $cart->append('pen');

                return $context->all([$operation]);
            }];
        }
        foreach (['activity', 'childWorkflow'] as $kind) {
            yield "{$kind} in all()" => [static fn (WorkflowContext $context, \ArrayObject $cart): mixed => $context->all([
                static fn (): mixed => $context->{$kind}('show', [$cart]), $change($context, $cart)])];
            yield "{$kind} in select()" => [static fn (WorkflowContext $context, \ArrayObject $cart): mixed => $context->select([
                static fn (): mixed => $context->{$kind}('show', [$cart]), $change($context, $cart)])];
        }
    }

    /** @return list<string> */
    private static function items(mixed $cart): array
    {
        self::assertInstanceOf(\ArrayObject::class, $cart);

        return array_values($cart->getArrayCopy());
    }

    /** A client accepts only the SDK's codec, and that refuses objects like this. This one shows when a value is encoded. */
    private static function codecForCarts(): PayloadCodec
    {
        return new class() implements PayloadCodec {
            private AvroPayloadCodec $avro;

            public function __construct()
            {
                $this->avro = new AvroPayloadCodec();
            }

            public function name(): string
            {
                return $this->avro->name();
            }

            public function encode(mixed $value): string
            {
                return $this->avro->encode(serialize($value));
            }

            public function decode(string $blob): mixed
            {
                return unserialize($this->avro->decode($blob));
            }

            public function envelope(mixed $value): array
            {
                return ['codec' => $this->name(), 'blob' => $this->encode($value)];
            }

            public function decodeEnvelope(array|string|null $envelope): mixed
            {
                return $envelope === null ? null : $this->decode(is_string($envelope) ? $envelope : (string) $envelope['blob']);
            }
        };
    }
}
