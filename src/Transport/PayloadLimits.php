<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

/** @internal What the Server takes, as its discovery names it. */
final class PayloadLimits
{
    /** What the Server takes as the encoded answer of an update or a query. It has no setting for it. */
    private const ANSWER = 262144;

    /** What the Server says of a namespace that has no storage. Any other status can be an outage. */
    public const WITHOUT_STORAGE = ['unconfigured', 'disabled', 'unsupported'];

    public function __construct(
        /** One encoded value. */
        public readonly int $payload,
        /** One encoded value that can't go to external storage. */
        public readonly int $inline,
        /** A workflow task's completion, or a checkpoint of it. */
        public readonly int $completion,
        private readonly bool $storage,
        /** @var (\Closure(): ?self)|null */
        private readonly ?\Closure $newer = null,
    ) {
    }

    /**
     * For limits that were read a while ago: nothing is refused before the Server was asked again.
     *
     * @param \Closure(): ?self $newer
     */
    public function withNewer(\Closure $newer): self
    {
        return new self($this->payload, $this->inline, $this->completion, $this->storage, $newer);
    }

    /** Null if an encoded value fits, or else what to tell the user. */
    public function refusal(int $bytes): ?string
    {
        if ($bytes <= $this->payload) {
            return null;
        }
        $newer = $this->newer?->__invoke();

        return $newer !== null ? $newer->refusal($bytes) : self::message($bytes, $this->payload, $this->storage
            ? '' : 'Set up external payload storage for the namespace, or ');
    }

    /**
     * The same for a value that always goes inline, for example the item of a stream.
     */
    public function inlineRefusal(int $bytes): ?string
    {
        if ($bytes <= $this->inline) {
            return null;
        }
        $newer = $this->newer?->__invoke();

        return $newer !== null ? $newer->inlineRefusal($bytes) : self::message($bytes, $this->inline, '');
    }

    /** The same for the answer of an update or a query. */
    public static function answerRefusal(int $bytes): ?string
    {
        return $bytes <= self::ANSWER ? null : self::message($bytes, self::ANSWER, '');
    }

    private static function message(int $bytes, int $limit, string $storage): string
    {
        return sprintf('it has %d bytes when encoded, and the limit is %d. %s', $bytes, $limit,
            ucfirst($storage.'store the value elsewhere and pass a reference to it.'));
    }
}
