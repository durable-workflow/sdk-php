<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

/**
 * @internal Avro JSON negotiation state shared by a Client and its clones.
 *
 * - the last discovery document this Client read, trusted for
 *   {@see self::DISCOVERY_TTL_SECONDS}; a failed read counts as nothing advertised;
 * - the ingress members an answering Server refused with
 *   `422 unsupported_payload_codec`, which stay binary until discovery is read again;
 * - by worker ID, the registration tokens of registrations the Server confirmed
 *   for Avro JSON workflow-task responses, and separately of those confirmed
 *   for Avro JSON activity arguments.
 */
final class AvroJsonState
{
    /** How long a discovery read decides which routes send Avro JSON. */
    public const DISCOVERY_TTL_SECONDS = 60.0;

    /** @var array<string, mixed>|null */
    private ?array $discovery = null;
    private ?float $discoveredAt = null;
    /** @var array<string, true> */
    private array $unavailable = [];
    /** @var array<string, string> */
    private array $tokens = [];
    /** @var array<string, string> */
    private array $argumentTokens = [];

    /**
     * Remember a discovery document read by this Client; every refused member may be tried again.
     *
     * @param array<string, mixed>|null $info null records a failed read
     */
    public function observe(?array $info): void
    {
        $this->discovery = $info;
        $this->discoveredAt = self::now();
        $this->unavailable = [];
    }

    /** Whether no discovery was read yet, or the last read is older than the TTL. */
    public function stale(): bool
    {
        return $this->discoveredAt === null || self::now() - $this->discoveredAt >= self::DISCOVERY_TTL_SECONDS;
    }

    /** @return array<string, mixed>|null */
    public function discovery(): ?array
    {
        return $this->discovery;
    }

    public function refused(string $member): void
    {
        $this->unavailable[$member] = true;
    }

    public function available(string $member): bool
    {
        return !isset($this->unavailable[$member]);
    }

    public function setToken(string $workerId, ?string $token): void
    {
        if ($token === null) {
            unset($this->tokens[$workerId]);

            return;
        }
        $this->tokens[$workerId] = $token;
    }

    public function token(string $workerId): ?string
    {
        return $this->tokens[$workerId] ?? null;
    }

    /** @return array<string, string> */
    public function tokens(): array
    {
        return $this->tokens;
    }

    public function setArgumentToken(string $workerId, ?string $token): void
    {
        if ($token === null) {
            unset($this->argumentTokens[$workerId]);

            return;
        }
        $this->argumentTokens[$workerId] = $token;
    }

    public function argumentToken(string $workerId): ?string
    {
        return $this->argumentTokens[$workerId] ?? null;
    }

    /** @return array<string, string> */
    public function argumentTokens(): array
    {
        return $this->argumentTokens;
    }

    private static function now(): float
    {
        return hrtime(true) / 1e9;
    }
}
