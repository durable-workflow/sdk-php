<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Closure;
use DateInterval;
use DateTimeInterface;
use DurableWorkflow\Codec\AvroMapValue;
use Illuminate\Http\Request;
use Illuminate\Routing\UrlGenerator;
use InvalidArgumentException;
use JsonException;
use LogicException;
use stdClass;

/** @internal Mints and reads Laravel-signed links carrying one run-scoped signal. */
final class SignalUrlSigner
{
    public const ROUTE = 'durable-workflow.signal';
    public const PATH = '/durable-workflow/signal';

    private const MAX_ARGUMENT_BYTES = 2048;

    /** @param Closure(): UrlGenerator $urls */
    public function __construct(private readonly Closure $urls, public readonly bool $enabled)
    {
    }

    /** @param array<array-key, mixed> $arguments */
    public function mint(
        string $workflowId,
        string $runId,
        string $signal,
        array $arguments,
        DateTimeInterface|DateInterval|int $expires,
    ): string {
        if (!$this->enabled) {
            throw new LogicException('Durable Workflow signed signal URLs are disabled.');
        }
        self::requireTarget($workflowId, $runId, $signal);
        if (!array_is_list($arguments)) {
            throw new InvalidArgumentException('Signal URL arguments must be a positional JSON array.');
        }

        try {
            $encoded = json_encode($arguments, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION);
        } catch (JsonException $error) {
            throw new InvalidArgumentException('Signal URL arguments must be JSON-encodable.', previous: $error);
        }
        self::requireArgumentBudget($encoded);

        return ($this->urls)()->temporarySignedRoute(self::ROUTE, $expires, [
            'workflow_id' => $workflowId,
            'run_id' => $runId,
            'signal' => $signal,
            'arguments' => $encoded,
            'request_id' => 'sdk-php-signal-url-'.bin2hex(random_bytes(16)),
        ]);
    }

    public function hasValidSignature(Request $request): bool
    {
        // Validate every query field even when the app's middleware ignores other parameters.
        return ($this->urls)()->hasValidSignature($request);
    }

    public function read(Request $request): SignedSignal
    {
        // Read the signed query rather than the parameters transformed by global middleware.
        parse_str((string) $request->server('QUERY_STRING', ''), $query);
        $workflowId = self::parameter($query, 'workflow_id');
        $runId = self::parameter($query, 'run_id');
        $signal = self::parameter($query, 'signal');
        self::requireTarget($workflowId, $runId, $signal);
        $encoded = self::parameter($query, 'arguments');
        self::requireArgumentBudget($encoded);
        $arguments = json_decode($encoded, flags: JSON_THROW_ON_ERROR);
        if (!is_array($arguments) || !array_is_list($arguments)) {
            throw new InvalidArgumentException('Signal URL arguments must be a positional JSON array.');
        }
        $requestId = self::parameter($query, 'request_id');
        if (preg_match('/^sdk-php-signal-url-[a-f0-9]{32}$/D', $requestId) !== 1) {
            throw new InvalidArgumentException('Signal URL has an invalid request ID.');
        }

        return new SignedSignal($workflowId, $runId, $signal, array_map(self::avroValue(...), $arguments), $requestId);
    }

    private static function requireTarget(string $workflowId, string $runId, string $signal): void
    {
        foreach (['workflow ID' => $workflowId, 'run ID' => $runId, 'signal name' => $signal] as $label => $value) {
            if ($value === '' || trim($value) !== $value || preg_match('//u', $value) !== 1) {
                throw new InvalidArgumentException("Signal URL {$label} must be nonempty UTF-8 without surrounding whitespace.");
            }
        }
    }

    private static function requireArgumentBudget(string $arguments): void
    {
        if (strlen($arguments) > self::MAX_ARGUMENT_BYTES) {
            throw new InvalidArgumentException('Signal URL arguments may contain at most 2048 bytes (2 KiB) of JSON.');
        }
    }

    /** @param array<string, mixed> $query */
    private static function parameter(array $query, string $key): string
    {
        $value = $query[$key] ?? null;
        if (!is_string($value)) {
            throw new InvalidArgumentException('The request is missing a signed signal parameter.');
        }

        return $value;
    }

    private static function avroValue(mixed $value): mixed
    {
        if (is_array($value)) {
            return array_map(self::avroValue(...), $value);
        }
        if (!$value instanceof stdClass) {
            return $value;
        }

        $properties = array_map(self::avroValue(...), (array) $value);
        if ($properties !== [] && array_filter(array_keys($properties), is_int(...)) === []) {
            return $properties;
        }

        $pairs = [];
        foreach ($properties as $key => $property) {
            $pairs[] = [(string) $key, $property];
        }

        return AvroMapValue::fromPairs($pairs);
    }
}
