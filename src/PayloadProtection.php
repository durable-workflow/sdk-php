<?php

declare(strict_types=1);

namespace DurableWorkflow;

use Apache\Avro\Datum\AvroIOBinaryEncoder;
use Apache\Avro\IO\AvroStringIO;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Codec\ValueDatumDecoder;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\PayloadProtectionException;
use InvalidArgumentException;
use LogicException;
use SensitiveParameter;
use Throwable;

/** Process-local keys for the opt-in Avro ProtectedValue v1 transform. */
final class PayloadProtection
{
    private const ALGORITHM = 'xchacha20poly1305-ietf';
    private const FRAME = "\xc3\x01\x0b\xa7\x0c\x3f\xd6\xc3\x11\xca";
    private const KEY_ID_PATTERN = '/\A[A-Za-z0-9._:-]{1,128}\z/D';

    /** @var array<int|string, string> */
    private readonly array $keys;

    private readonly AvroPayloadCodec $codec;

    /**
     * @param array<int|string, mixed> $keys Raw 32-byte keys indexed by their nonsecret IDs.
     * @param AvroPayloadCodec|null $codec Decodes opened plaintext within its decode
     *     limits. A Client applies its own payload codec.
     */
    public function __construct(
        #[SensitiveParameter] array $keys,
        private readonly ?string $activeKeyId = null,
        private readonly bool $allowPlaintext = false,
        ?AvroPayloadCodec $codec = null,
    ) {
        if (! function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            throw new PayloadProtectionException('payload_protection_unavailable');
        }
        $validated = [];
        foreach ($keys as $id => $key) {
            if (preg_match(self::KEY_ID_PATTERN, (string) $id) !== 1) {
                throw new InvalidArgumentException('Invalid payload protection key ID.');
            }
            if (! is_string($key) || strlen($key) !== SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_KEYBYTES) {
                throw new InvalidArgumentException('Payload protection keys must be 32 bytes.');
            }
            $validated[$id] = $key;
        }
        if ($activeKeyId !== null && ! array_key_exists($activeKeyId, $validated)) {
            throw new PayloadProtectionException('payload_key_unavailable');
        }

        $this->keys = $validated;
        $this->codec = $codec ?? new AvroPayloadCodec();
    }

    /** @internal The same keys, opening plaintext within the codec's decode limits. */
    public function withCodec(AvroPayloadCodec $codec): self
    {
        if ($codec->maxValues === $this->codec->maxValues && $codec->maxDepth === $this->codec->maxDepth) {
            return $this;
        }

        return new self($this->keys, $this->activeKeyId, $this->allowPlaintext, $codec);
    }

    public function protect(#[SensitiveParameter] mixed $value, PayloadProtectionContext $context): string
    {
        $id = $this->activeKeyId;
        if ($id === null) {
            throw new PayloadProtectionException('payload_key_unavailable');
        }
        // The fixed Value codec always returns a base64 single-object frame.
        try {
            $plaintext = base64_decode($this->codec->encode($value), true);
        } catch (CodecException) {
            throw new PayloadProtectionException('payload_plaintext_invalid');
        }
        if ($plaintext === false) {
            throw new PayloadProtectionException('payload_plaintext_invalid');
        }
        $nonce = random_bytes(SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES);
        $ciphertext = sodium_crypto_aead_xchacha20poly1305_ietf_encrypt(
            $plaintext,
            $context->authenticatedData(self::ALGORITHM, $id),
            $nonce,
            $this->keys[$id],
        );

        $io = new AvroStringIO();
        $io->write(self::FRAME);
        $encoder = new AvroIOBinaryEncoder($io);
        $encoder->writeInt(1);
        $encoder->writeString(self::ALGORITHM);
        $encoder->writeString($id);
        $encoder->writeBytes($nonce);
        $encoder->writeBytes($ciphertext);

        return base64_encode($io->string());
    }

    public function open(string $blob, PayloadProtectionContext $context): mixed
    {
        $bytes = base64_decode($blob, true);
        if ($bytes === false || base64_encode($bytes) !== $blob) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        $plainHeader = AvroPayloadCodec::SINGLE_OBJECT_MAGIC . AvroPayloadCodec::VALUE_SCHEMA_FINGERPRINT;
        if (str_starts_with($bytes, $plainHeader)) {
            if (! $this->allowPlaintext) {
                throw new PayloadProtectionException('payload_protection_required');
            }

            return $this->decodeValue($blob);
        }
        if (! str_starts_with($bytes, self::FRAME)) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }

        [$id, $nonce, $ciphertext] = self::readFrame(substr($bytes, strlen(self::FRAME)));
        if (! array_key_exists($id, $this->keys)) {
            throw new PayloadProtectionException('payload_key_unavailable');
        }
        $plaintext = sodium_crypto_aead_xchacha20poly1305_ietf_decrypt(
            $ciphertext,
            $context->authenticatedData(self::ALGORITHM, $id),
            $nonce,
            $this->keys[$id],
        );
        if ($plaintext === false) {
            throw new PayloadProtectionException('payload_authentication_failed');
        }

        return $this->decodeValue(base64_encode($plaintext));
    }

    /** @internal */
    public function canWrite(): bool
    {
        return $this->activeKeyId !== null;
    }

    /** @internal The runtime transport resolves verified external envelopes before opening. */
    public function openEnvelope(mixed $envelope, PayloadProtectionContext $context): mixed
    {
        if (is_array($envelope)) {
            if (count($envelope) !== 2 || ($envelope['codec'] ?? null) !== 'avro'
                || ! is_string($envelope['blob'] ?? null)) {
                throw new PayloadProtectionException('payload_envelope_unsupported');
            }
            $envelope = $envelope['blob'];
        }
        if (! is_string($envelope)) {
            throw new PayloadProtectionException('payload_protection_required');
        }

        return $this->open($envelope, $context);
    }

    /** @internal Whether a blob carries the protected header before structural validation. */
    public static function hasFrame(string $blob): bool
    {
        $prefix = base64_decode(substr($blob, 0, 16), true);

        return is_string($prefix) && str_starts_with($prefix, self::FRAME);
    }

    /** @internal Checks the protected transport without opening it. */
    public static function assertFrame(string $blob): void
    {
        $bytes = base64_decode($blob, true);
        if ($bytes === false || base64_encode($bytes) !== $blob || ! str_starts_with($bytes, self::FRAME)) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        self::readFrame(substr($bytes, strlen(self::FRAME)));
    }

    /** @return array{string, string, string} */
    private static function readFrame(string $body): array
    {
        $io = new AvroStringIO($body);
        $decoder = new ValueDatumDecoder($io);
        try {
            if ($decoder->readLong() !== 1 || self::readBytes($decoder, strlen(self::ALGORITHM)) !== self::ALGORITHM) {
                throw new PayloadProtectionException('payload_envelope_unsupported');
            }
            $id = self::readBytes($decoder, 128);
            $nonce = self::readBytes($decoder, SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES);
            $ciphertext = self::readBytes($decoder, strlen($body));
            if (preg_match(self::KEY_ID_PATTERN, $id) !== 1
                || strlen($nonce) !== SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES
                || strlen($ciphertext) < SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_ABYTES
                || ! $io->isEof()) {
                throw new PayloadProtectionException('payload_envelope_unsupported');
            }

            return [$id, $nonce, $ciphertext];
        } catch (Throwable) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
    }

    private static function readBytes(ValueDatumDecoder $decoder, int $maxBytes): string
    {
        $length = $decoder->readLong();
        if ($length < 0 || $length > $maxBytes) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }

        return $decoder->read($length);
    }

    private function decodeValue(string $blob): mixed
    {
        try {
            return $this->codec->decode($blob);
        } catch (CodecException) {
            throw new PayloadProtectionException('payload_plaintext_invalid');
        }
    }

    /** @return array{activeKeyId: ?string, allowPlaintext: bool} */
    public function __debugInfo(): array
    {
        return ['activeKeyId' => $this->activeKeyId, 'allowPlaintext' => $this->allowPlaintext];
    }

    public function __serialize(): array
    {
        throw new LogicException('Payload protection keys cannot be serialized.');
    }

    /** @param array<mixed> $data */
    public function __unserialize(array $data): void
    {
        throw new LogicException('Payload protection keys cannot be unserialized.');
    }
}
