<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

/**
 * Optional capability: return a successful JSON response's exact text.
 *
 * A signed or checksummed document is verified over its original members,
 * which decoding to PHP arrays cannot preserve (for example `{}` and `[]`).
 * Existing JSON-only custom transports remain valid.
 */
interface RawJsonTransport extends Transport
{
    /**
     * @param array<string, string> $headers
     * @throws \DurableWorkflow\Exception\TransportException For a non-2xx response, with its decoded body.
     */
    public function sendForJsonText(string $method, string $uri, array $headers): string;
}
