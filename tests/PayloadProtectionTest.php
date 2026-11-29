<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\PayloadProtection;
use PHPUnit\Framework\TestCase;

final class PayloadProtectionTest extends TestCase
{
    protected function setUp(): void
    {
        if (! function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('The opt-in payload protection transform requires ext-sodium.');
        }
    }

    public function testOpensTheAcceptedFrameAndWritesWithARotatedKey(): void
    {
        $path = __DIR__ . '/fixtures/payload-protection/vectors-v1.json';
        $vectors = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR)['vectors'];
        $codec = new AvroPayloadCodec();
        foreach ($vectors as $vector) {
            $original = $vector['outer_single_object_base64'];
            $oldId = $vector['key_id'];
            $oldKey = hex2bin($vector['key_hex']);
            $context = new PayloadProtectionContext($vector['namespace'], $vector['boundary_kind']);
            $keys = [$oldId => $oldKey, 'rotation' => str_repeat('w', 32)];
            $reader = new PayloadProtection($keys);
            $writer = new PayloadProtection($keys, 'rotation');

            $value = $reader->open($original, $context);
            self::assertSame($vector['inner_plain_value_hex'], bin2hex((string) base64_decode($codec->encode($value))));
            $replacement = $writer->protect($value, $context);
            self::assertNotSame($original, $replacement);
            self::assertSame($codec->encode($value), $codec->encode($reader->open($replacement, $context)));
            self::assertSame($codec->encode($value), $codec->encode($reader->open($original, $context)));
        }
    }

    public function testAuthenticatedBoundaryCannotBeChanged(): void
    {
        $configuration = new PayloadProtection(['current' => str_repeat('t', 32)], 'current');
        $original = $configuration->protect([null, PHP_INT_MAX, 'café'], new PayloadProtectionContext('billing', 'query_input'));
        $this->expectException(PayloadProtectionException::class);
        $this->expectExceptionMessage('payload_authentication_failed');

        $configuration->open($original, new PayloadProtectionContext('billing', 'update_input'));
    }

    public function testStrictAndMigrationReadsAreExplicit(): void
    {
        $value = ['quantity' => PHP_INT_MAX];
        $blob = (new AvroPayloadCodec())->encode($value);
        $context = new PayloadProtectionContext('billing', 'workflow_input');
        self::assertSame($value, (new PayloadProtection([], allowPlaintext: true))->open($blob, $context));
        $this->expectException(PayloadProtectionException::class);
        $this->expectExceptionMessage('payload_protection_required');

        (new PayloadProtection([]))->open($blob, $context);
    }
}
