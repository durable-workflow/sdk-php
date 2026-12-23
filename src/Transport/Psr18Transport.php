<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\ResponseTooLarge;
use DurableWorkflow\Exception\TransportException;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Psr7\FnStream;
use GuzzleHttp\Psr7\HttpFactory;
use GuzzleHttp\Psr7\Utils;
use GuzzleHttp\TransferStats;
use JsonException;
use Psr\Http\Client\ClientExceptionInterface;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Client\NetworkExceptionInterface;
use Psr\Http\Message\RequestFactoryInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\StreamFactoryInterface;
use Psr\Http\Message\StreamInterface;
use GuzzleHttp\HandlerStack;
use Throwable;

/** Default PSR-18 JSON and bounded runtime-payload transport. */
final class Psr18Transport implements BoundedPayloadTransport, BoundedPayloadUploadTransport, BoundedTransport, BoundedProgressPayloadTransport, ResponseStatusTransport, RawJsonTransport
{
    public const DEFAULT_REQUEST_TIMEOUT_SECONDS = 60.0;
    /** Worker lifecycle requests (register, heartbeat, complete, fail, deregister); long polls keep their own budget. */
    public const DEFAULT_WORKER_REQUEST_TIMEOUT_SECONDS = 60.0;
    /**
     * The most bytes a compressed JSON response may decode to by default:
     * 32 MiB, or a quarter of PHP's memory_limit when that is lower, so the
     * decoded body and its JSON decoding fit under the default 128 MB limit.
     */
    public const DEFAULT_MAX_DECODED_RESPONSE_BYTES = 32 * 1024 * 1024;
    private readonly int $maxDecodedResponseBytes;

    private readonly ClientInterface $client;
    private readonly RequestFactoryInterface $requestFactory;
    private readonly StreamFactoryInterface $streamFactory;
    private readonly bool $defaultProcessConfiguration;
    private readonly ?float $requestTimeoutSeconds;
    private readonly ?float $workerRequestTimeoutSeconds;
    private ?GuzzleClient $nativeControlClient = null;
    private ?int $responseStatus = null;
    /** @var \Fiber<mixed, mixed, mixed, mixed>|null */
    private ?\Fiber $completionOwner = null;
    private ?string $completionUri = null;
    private bool $completionArmed = false;
    private ?CompletionRequestHandler $completionHandler = null;
    private readonly ServerCapabilitiesDigest $capabilitiesDigest;

    public function lastResponseStatus(): ?int
    {
        return $this->responseStatus;
    }

    public function __construct(
        ?ClientInterface $client = null,
        ?RequestFactoryInterface $requestFactory = null,
        ?StreamFactoryInterface $streamFactory = null,
        private readonly int $payloadTransferTimeoutSeconds = 30,
        ?float $requestTimeoutSeconds = null,
        ?float $workerRequestTimeoutSeconds = null,
        ?int $maxDecodedResponseBytes = null,
    ) {
        if ($maxDecodedResponseBytes !== null && $maxDecodedResponseBytes < 1) {
            throw new \InvalidArgumentException('maxDecodedResponseBytes must be positive.');
        }
        $this->maxDecodedResponseBytes = $maxDecodedResponseBytes ?? self::defaultMaxDecodedResponseBytes();
        if ($payloadTransferTimeoutSeconds < 1 || $payloadTransferTimeoutSeconds > 900) {
            throw new \InvalidArgumentException('Supervised payload transfers require a timeout from 1 through 900 seconds.');
        }
        foreach (['requestTimeoutSeconds' => $requestTimeoutSeconds, 'workerRequestTimeoutSeconds' => $workerRequestTimeoutSeconds] as $name => $seconds) {
            if ($client !== null && $seconds !== null) {
                throw new \InvalidArgumentException("Configure timeouts on the injected HTTP client instead of passing {$name}.");
            }
            if ($seconds !== null && (!is_finite($seconds) || $seconds < 0.001 || $seconds > intdiv(PHP_INT_MAX, 1000))) {
                throw new \InvalidArgumentException("{$name} must be a finite positive duration with millisecond precision.");
            }
        }
        $this->requestTimeoutSeconds = $client === null ? ($requestTimeoutSeconds ?? self::DEFAULT_REQUEST_TIMEOUT_SECONDS) : null;
        $this->workerRequestTimeoutSeconds = $client === null
            ? ($workerRequestTimeoutSeconds ?? self::DEFAULT_WORKER_REQUEST_TIMEOUT_SECONDS) : null;
        $factory = new HttpFactory();
        $this->capabilitiesDigest = new ServerCapabilitiesDigest();
        $this->defaultProcessConfiguration = $client === null && $requestFactory === null && $streamFactory === null;
        $this->client = $client ?? new GuzzleClient(['http_errors' => false]);
        $this->requestFactory = $requestFactory ?? $factory;
        $this->streamFactory = $streamFactory ?? $factory;
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>|list<mixed>|null
     */
    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        return $this->sendJson($method, $uri, $headers, $body);
    }

    /** @param array<string, string> $headers */
    public function sendForJsonText(string $method, string $uri, array $headers): string
    {
        $this->responseStatus = null;
        $request = $this->createJsonRequest($method, $uri, array_diff_key($headers, ['Content-Type' => true]), null);
        if ($this->decodesCompressedResponses() && !$request->hasHeader('Accept-Encoding')) {
            $request = $request->withHeader('Accept-Encoding', 'gzip');
        }
        $timeout = $this->isControlRequest($headers) ? $this->requestTimeoutSeconds : $this->workerRequestTimeoutSeconds;
        $response = $this->sendRequest($request, timeoutSeconds: $timeout, controlTimeout: $timeout);
        $this->responseStatus = $response->getStatusCode();
        $rawBody = (string) $response->getBody();
        if (str_starts_with($rawBody, "\x1f\x8b") && function_exists('inflate_init')
            && strtolower(trim($response->getHeaderLine('Content-Encoding'))) === 'gzip') {
            $rawBody = $this->inflate($rawBody);
        }
        if (strlen($rawBody) > $this->maxDecodedResponseBytes) {
            throw new ResponseTooLarge($this->maxDecodedResponseBytes);
        }
        $status = $response->getStatusCode();
        if ($status < 200 || $status >= 300) {
            $decoded = json_decode($rawBody, true);
            throw $this->responseFailure($status, is_array($decoded) ? $decoded : null, $rawBody, [], false, null);
        }

        return $rawBody;
    }

    /** The owned Guzzle client over cURL can ask for gzip; this transport inflates it. */
    private function decodesCompressedResponses(): bool
    {
        return $this->client instanceof GuzzleClient && extension_loaded('curl') && extension_loaded('zlib');
    }

    /** min(32 MiB, memory_limit / 4); an unlimited memory_limit keeps 32 MiB. */
    public static function defaultMaxDecodedResponseBytes(?string $memoryLimit = null): int
    {
        $limit = trim($memoryLimit ?? (string) ini_get('memory_limit'));
        if ($limit === '' || $limit === '-1' || preg_match('/\A(\d+)\s*([kmg]?)\z/i', $limit, $match) !== 1) {
            return self::DEFAULT_MAX_DECODED_RESPONSE_BYTES;
        }
        $bytes = (int) $match[1] * match (strtolower($match[2])) {
            'g' => 1024 ** 3, 'm' => 1024 ** 2, 'k' => 1024, default => 1,
        };

        return max(1024 * 1024, min(self::DEFAULT_MAX_DECODED_RESPONSE_BYTES, intdiv($bytes, 4)));
    }

    /**
     * The capabilities a digest string names, from cluster info, a read-only
     * call; null when they cannot be read.
     *
     * That is `worker_protocol.answer_capabilities` with its
     * `answer_capabilities_digest` (Native 3.72.0 and later), or null in
     * place of a malformed digest. A Server before 3.72.0 publishes only
     * `worker_protocol.server_capabilities`, the full set, which is used in
     * its place with no digest.
     *
     * @param array<string, string> $headers
     * @return array{0: ?string, 1: array<string, mixed>}|null
     */
    private function fetchCapabilities(string $uri, array $headers): ?array
    {
        $position = strpos($uri, '/api/');
        if ($position === false) {
            return null;
        }
        try {
            $info = $this->sendJson('GET', substr($uri, 0, $position).'/api/cluster/info',
                array_diff_key($headers, ['Content-Type' => true]), null);
        } catch (Throwable) {
            return null;
        }
        $protocol = $info['worker_protocol'] ?? null;
        if (!is_array($protocol)) {
            return null;
        }
        $answer = $protocol['answer_capabilities'] ?? null;
        if (is_array($answer) && ($answer === [] || !array_is_list($answer))) {
            $digest = $protocol['answer_capabilities_digest'] ?? null;

            /** @var array<string, mixed> $answer */
            return [is_string($digest) && preg_match('/\Asha256:[0-9a-f]{64}\z/', $digest) === 1 ? $digest : null, $answer];
        }
        $capabilities = $protocol['server_capabilities'] ?? null;
        if (!is_array($capabilities) || array_is_list($capabilities)) {
            return null;
        }

        /** @var array<string, mixed> $capabilities */
        return [null, $capabilities];
    }

    /** Inflate a gzip body, refusing to produce more than the decoded-size limit. */
    private function inflate(string $body): string
    {
        $context = @inflate_init(ZLIB_ENCODING_GZIP);
        if ($context === false) {
            throw new TransportException('The server returned an invalid gzip response body.');
        }
        $decoded = '';
        // Small input chunks bound how far one step can overshoot the limit.
        foreach (str_split($body, 8192) as $chunk) {
            $part = @inflate_add($context, $chunk, ZLIB_SYNC_FLUSH);
            if ($part === false) {
                throw new TransportException('The server returned an invalid gzip response body.');
            }
            $decoded .= $part;
            if (strlen($decoded) > $this->maxDecodedResponseBytes) {
                throw new ResponseTooLarge($this->maxDecodedResponseBytes);
            }
        }
        $tail = @inflate_add($context, '', ZLIB_FINISH);
        if ($tail === false) {
            throw new TransportException('The server returned an invalid gzip response body.');
        }
        $decoded .= $tail;
        if (strlen($decoded) > $this->maxDecodedResponseBytes) {
            throw new ResponseTooLarge($this->maxDecodedResponseBytes);
        }

        return $decoded;
    }

    public function supportsBoundedRequests(): bool
    {
        return $this->client instanceof GuzzleClient && extension_loaded('curl');
    }

    /** @internal Only the owned default HTTP policy can suspend a completion request. */
    public function supportsCompletionSuspension(): bool
    {
        return $this->defaultProcessConfiguration && $this->supportsBoundedRequests();
    }

    /**
     * @internal Arm exactly the sending Fiber's first request, with an exact completion URI.
     * @param \Fiber<mixed, mixed, mixed, mixed> $owner
     */
    public function armCompletionSuspension(\Fiber $owner, string $uri): bool
    {
        if (!$this->supportsCompletionSuspension() || $this->completionOwner !== null) {
            return false;
        }
        $this->completionOwner = $owner;
        $this->completionUri = $uri;
        $this->completionArmed = true;

        return true;
    }

    /**
     * @internal The owner releases the arm on every terminal or abandoned path.
     * @param \Fiber<mixed, mixed, mixed, mixed> $owner
     */
    public function disarmCompletionSuspension(\Fiber $owner): void
    {
        if ($this->completionOwner === $owner) {
            $this->completionHandler?->cancel($owner);
            $this->completionOwner = null;
            $this->completionUri = null;
            $this->completionArmed = false;
        }
    }

    /** @internal Custom HTTP clients require an application bootstrap in a fresh process. */
    public function supportsDefaultActivityLeaseProcess(): bool
    {
        return $this->defaultProcessConfiguration && $this->supportsBoundedRequests();
    }

    /** @internal Preserve the owned HTTP policy when recreating a maintenance Client. */
    public function defaultRequestTimeoutSeconds(): ?float
    {
        return $this->requestTimeoutSeconds;
    }

    /** @internal Preserve the owned worker request policy when recreating a maintenance Client. */
    public function defaultWorkerRequestTimeoutSeconds(): ?float
    {
        return $this->workerRequestTimeoutSeconds;
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        if (!$this->supportsBoundedRequests() || $timeoutSeconds < 1 || $timeoutSeconds > 65) {
            throw new \InvalidArgumentException('Bounded requests require Guzzle with cURL and a timeout from 1 through 65 seconds.');
        }

        return $this->sendJson($method, $uri, $headers, $body, $timeoutSeconds);
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>|list<mixed>|null
     */
    private function sendJson(string $method, string $uri, array $headers, ?array $body, ?int $timeoutSeconds = null): ?array
    {
        $this->responseStatus = null;
        $poll = PollTransport::taskKind($method, $uri) !== null && $this->supportsBoundedRequests();
        $pollRequestId = $body['poll_request_id'] ?? null;
        $hasPollRequestIdentity = $poll && is_string($pollRequestId) && $pollRequestId !== '';
        if ($poll && $timeoutSeconds === null) {
            // cURL's total timeout includes all progress bytes. Opaque PSR-18
            // clients retain ordinary JSON because their deadline is unknown.
            $timeoutSeconds = $this->pollTimeoutSeconds($body);
        }
        // Owned deadlines: control requests use the control budget; worker
        // lifecycle requests use their own, so neither shortens the other.
        // Task polls (by method and reviewed route, with or without cURL) and
        // caller-bounded requests already carry their own deadline.
        $control = $this->isControlRequest($headers);
        $controlTimeout = $timeoutSeconds !== null ? null
            : ($control ? $this->requestTimeoutSeconds
                : (PollTransport::taskKind($method, $uri) !== null ? null : $this->workerRequestTimeoutSeconds));
        try {
            $request = $this->createJsonRequest($method, $uri, $headers, $body);
            if ($poll) {
                $request = $request->withHeader('Accept', PollTransport::MEDIA_TYPE.', application/json;q=0.9');
            }
            if ($this->decodesCompressedResponses() && !$request->hasHeader('Accept-Encoding')) {
                // The transport inflates the body itself, within its size limit.
                $request = $request->withHeader('Accept-Encoding', 'gzip');
            }
            $acceptance = PollTransport::taskKind($method, $uri) !== null
                && str_ends_with((string) parse_url($uri, PHP_URL_PATH), '/offers')
                && is_string($body['task_offer_token'] ?? null) && $body['task_offer_token'] !== '';
            $send = function (RequestInterface $request, ?array $captured) use ($timeoutSeconds, $controlTimeout, $poll, $hasPollRequestIdentity, $acceptance): ?array {
                $response = $this->sendRequest($request, timeoutSeconds: $timeoutSeconds ?? $controlTimeout, controlTimeout: $controlTimeout,
                    hasPollRequestIdentity: $hasPollRequestIdentity);
                $this->responseStatus = $response->getStatusCode();

                return $this->decodeJsonResponse($response, $poll, $captured, $acceptance);
            };
            if ($control) {
                return $send($request, null);
            }
            // The answer is resolved against the pair this request was sent with.
            $captured = $this->capabilitiesDigest->capture();
            try {
                return $send($request->withHeader(ServerCapabilitiesDigest::HEADER, $this->capabilitiesDigest->header($captured)), $captured);
            } catch (UnknownServerCapabilitiesDigest $unknown) {
                // The answer named capabilities this worker does not hold.
                // Forget the held pair; the next request asks for a tagged copy.
                $this->capabilitiesDigest->forget();
                if (!$acceptance && PollTransport::taskKind($method, $uri) !== null) {
                    // A task poll is safe to repeat: ask again without the header.
                    return $send($request->withoutHeader(ServerCapabilitiesDigest::HEADER), [null, null]);
                }
                if ($unknown->answer === null) {
                    throw $unknown;
                }
                // Anything else may have changed state (a completion can carry
                // the next leased task), so it is never repeated. Its answer is
                // kept as received; only the capabilities are fetched again,
                // with a read-only cluster-info call.
                $answer = $unknown->answer;
                $fetched = $this->fetchCapabilities($uri, $headers);
                $this->capabilitiesDigest->restore($answer, [$unknown->digest, $fetched[1] ?? $captured[1] ?? []]);
                if ($fetched !== null && $fetched[0] === $unknown->digest) {
                    // Cluster info names this digest for the object it read:
                    // later requests can send it instead of `none`.
                    $this->capabilitiesDigest->hold($fetched[0], $fetched[1]);
                }

                return $answer;
            }
        } catch (TransportException $exception) {
            throw $exception;
        } catch (JsonException $exception) {
            throw new TransportException('The server returned invalid JSON: '.$exception->getMessage(), previous: $exception);
        } catch (Throwable $exception) {
            if ($controlTimeout !== null && $this->isTimeout($exception)) {
                throw $this->controlTimeoutFailure($exception, $controlTimeout, $control);
            }
            throw new TransportException('HTTP request failed: '.$exception->getMessage(), previous: $exception);
        }
    }

    /** @param array<string, mixed>|null $body */
    private function pollTimeoutSeconds(?array $body): int|float
    {
        $timeout = max(0, min(60, (int) ($body['timeout_seconds'] ?? 30))) + 5;
        $configured = $this->client instanceof GuzzleClient ? $this->client->getConfig('timeout') : null;

        return is_numeric($configured) && (float) $configured > 0
            ? min($timeout, (float) $configured) : $timeout;
    }

    /**
     * @param array{0: ?string, 1: array<string, mixed>|null}|null $captured The digest pair a worker request was sent with.
     * @return array<string, mixed>|list<mixed>|null
     */
    private function decodeJsonResponse(ResponseInterface $response, bool $poll = false, ?array $captured = null, bool $acceptance = false): ?array
    {
        $rawBody = (string) $response->getBody();
        if (str_starts_with($rawBody, "\x1f\x8b") && function_exists('inflate_init')
            && strtolower(trim($response->getHeaderLine('Content-Encoding'))) === 'gzip') {
            // A body left gzip-encoded: the owned client asks for gzip without
            // letting cURL inflate it, so the size limit always applies.
            $rawBody = $this->inflate($rawBody);
        }
        $status = $response->getStatusCode();
        $mediaType = strtolower(trim(explode(';', $response->getHeaderLine('Content-Type'), 2)[0]));
        $framed = $poll && $mediaType === PollTransport::MEDIA_TYPE;
        $proof = $acceptance ? TaskDeliveryRefusal::fromJson($status, $rawBody, $framed) : null;
        if ($framed) {
            return $this->decodePollResponse($rawBody, $status, $captured, $acceptance, $proof);
        }
        if ($status < 200 || $status >= 300) {
            // An upstream proxy can return HTML or an empty body. Preserve
            // its status without interpreting it as a successful protocol reply.
            $decoded = json_decode($rawBody, true);
            if (is_array($decoded)) {
                $this->restoreReportedCapabilities($decoded, $captured, $status);
            }
            // Keep only the Server's suggested wait; a managed Worker honours it for an outage.
            $retryAfter = trim($response->getHeaderLine('Retry-After'));
            $headers = $retryAfter !== '' && strlen($retryAfter) <= 64 && preg_match('/[\r\n]/', $retryAfter) !== 1
                ? ['retry-after' => $retryAfter] : [];
            throw $this->responseFailure($status, is_array($decoded) ? $decoded : null, $rawBody, $headers, $acceptance, $proof);
        }

        $decoded = $rawBody === '' ? null : json_decode($rawBody, true, 512, JSON_THROW_ON_ERROR);
        if ($decoded !== null && !is_array($decoded)) {
            throw new TransportException('The server returned a JSON value instead of an object or array.');
        }
        if ($decoded !== null) {
            $this->restoreReportedCapabilities($decoded, $captured, $status);
        }

        return $decoded;
    }

    /**
     * @param array{0: ?string, 1: array<string, mixed>|null}|null $captured
     * @return array<string, mixed>
     */
    private function decodePollResponse(string $rawBody, int $status, ?array $captured, bool $acceptance, ?TaskDeliveryRefusal $proof): array
    {
        $frame = PollTransport::decode($rawBody, $status);
        $this->restoreReportedCapabilities($frame['body'], $captured, $frame['status']);
        if ($frame['status'] >= 300) {
            throw $this->responseFailure($frame['status'], $frame['body'], $rawBody, $frame['headers'], $acceptance, $proof);
        }

        return $frame['body'];
    }

    /**
     * @param array<array-key, mixed> $body
     * @param array{0: ?string, 1: array<string, mixed>|null}|null $captured
     */
    private function restoreReportedCapabilities(array &$body, ?array $captured, int $status): void
    {
        if ($captured === null) {
            return;
        }
        $received = $body;
        try {
            $this->capabilitiesDigest->restore($body, $captured);
        } catch (UnknownServerCapabilitiesDigest $unknown) {
            if ($status < 300) {
                throw $unknown->withAnswer($received);
            }
            // Preserve the refusal and request full capabilities next time.
            $this->capabilitiesDigest->forget();
            unset($body['server_capabilities']);
        }
    }

    /**
     * @param array<string, mixed>|list<mixed>|null $body
     * @param array<string, string> $headers
     */
    private function responseFailure(int $status, ?array $body, string $raw, array $headers, bool $acceptance, ?TaskDeliveryRefusal $proof): TransportException
    {
        return $acceptance
            ? new TransportException('Task acceptance is not confirmed.', $status, $body, headers: $headers, taskDeliveryRefusal: $proof)
            : TransportException::fromResponse($status, $body, $raw, $headers);
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, mixed>|null $body
     */
    private function createJsonRequest(string $method, string $uri, array $headers, ?array $body): RequestInterface
    {
        $request = $this->requestFactory->createRequest(strtoupper($method), $uri);
        foreach ($headers as $name => $value) {
            $request = $request->withHeader($name, $value);
        }
        if ($body !== null) {
            $json = JsonDocument::encode($body);
            $request = $request->withBody($this->streamFactory->createStream($json));
        }

        return $request;
    }

    /** @param array<array-key, mixed> $headers */
    private function isControlRequest(array $headers): bool
    {
        $names = array_change_key_case($headers, CASE_LOWER);

        return isset($names['x-durable-workflow-control-plane-version'])
            || !isset($names['x-durable-workflow-protocol-version']);
    }

    private function isTimeout(Throwable $exception): bool
    {
        do {
            if ($exception instanceof \HTTP_Request2_Exception && $exception->getCode() === \HTTP_Request2_Exception::TIMEOUT) {
                return true;
            }
            $exception = $exception->getPrevious();
        } while ($exception !== null);

        return false;
    }

    private function controlTimeoutFailure(Throwable $exception, float $seconds, bool $control = true): TransportException
    {
        return new TransportException($control ? 'The control-plane HTTP request timed out.' : 'The worker HTTP request timed out.',
            response: ['reason' => 'request_timeout', 'timeout_seconds' => $seconds],
            previous: $exception, transientConnectionFailure: true);
    }

    public function fetchPayload(string $uri, array $headers, int $maxBytes): string
    {
        return $this->fetch($uri, $headers, $maxBytes);
    }

    public function fetchPayloadBounded(string $uri, array $headers, int $maxBytes, int $timeoutSeconds): string
    {
        return $this->fetch($uri, $headers, $maxBytes, $timeoutSeconds);
    }

    public function fetchPayloadWithProgress(string $uri, array $headers, int $maxBytes, \Closure $progress): string
    {
        if ($this->defaultProcessConfiguration && $this->supportsBoundedRequests()) {
            return $this->fetchPayloadWithBoundedProgress($uri, $headers, $maxBytes, $progress);
        }

        return $this->fetch($uri, $headers, $maxBytes, progress: $progress);
    }

    public function fetchPayloadWithBoundedProgress(string $uri, array $headers, int $maxBytes, \Closure $progress, ?int $timeoutSeconds = null): string
    {
        return $this->fetch($uri, $headers, $maxBytes, $timeoutSeconds ?? $this->payloadTransferTimeoutSeconds, $progress);
    }

    /** @param array<string, string> $headers */
    private function fetch(string $uri, array $headers, int $maxBytes, ?int $timeoutSeconds = null, ?\Closure $progress = null): string
    {
        if ($maxBytes < 0) {
            throw new \InvalidArgumentException('Payload read bound cannot be negative.');
        }
        $request = $this->requestFactory->createRequest('GET', $uri);
        foreach ($headers as $name => $value) {
            $request = $request->withHeader($name, $value);
        }
        if ($timeoutSeconds !== null && $this->defaultProcessConfiguration
            && !$request->hasHeader('Accept-Encoding') && $this->decodesCompressedResponses()) {
            // cURL decodes into the already bounded sink for these transfers.
            $request = $request->withHeader('Accept-Encoding', 'gzip');
        }
        $response = $timeoutSeconds === null
            ? $this->sendRequest($request, true)
            : $this->sendPayloadBounded($request, max($maxBytes, 65536), $timeoutSeconds, $progress);
        $stream = $response->getBody();
        $progressFailure = null;
        try {
            $status = $response->getStatusCode();
            if ($status < 200 || $status >= 300) {
                $raw = $stream->read(65536);
                $details = json_decode($raw, true);
                $reason = is_array($details) && is_string($details['reason'] ?? null)
                    ? $details['reason'] : match ($status) {
                        401, 403 => 'external_payload_unauthorized',
                        404 => 'external_payload_not_found',
                        410 => 'external_payload_expired',
                        413 => 'external_payload_oversized',
                        default => 'external_payload_unavailable',
                    };
                throw new ExternalPayloadException('Runtime external payload fetch failed.', $status, $reason,
                    is_array($details) ? $details : null);
            }
            foreach (['Codec', 'Size', 'SHA256'] as $field) {
                $name = 'X-Durable-Workflow-Payload-'.$field;
                if ($response->getHeaderLine($name) !== ($headers[$name] ?? null)) {
                    throw new ExternalPayloadException('Runtime payload response metadata differs from its reference.', 422, 'external_payload_integrity_mismatch');
                }
            }
            if (strtolower(trim(explode(';', $response->getHeaderLine('Content-Type'))[0])) !== 'application/octet-stream') {
                throw new ExternalPayloadException('Runtime payload response has an unsupported media type.', 415, 'external_payload_unsupported');
            }
            $body = '';
            while (!$stream->eof()) {
                $chunk = $stream->read(min(8192, $maxBytes - strlen($body) + 1));
                // read() advances EOF; PSR's stubs do not mark that mutation.
                if ($chunk === '' && !$stream->eof()) { // @phpstan-ignore booleanNot.alwaysTrue
                    throw new ExternalPayloadException('Runtime payload stream stopped before completion.', 503, 'external_payload_unavailable');
                }
                $body .= $chunk;
                if (strlen($body) > $maxBytes) {
                    throw new ExternalPayloadException('Runtime payload response exceeds its declared size.', 422, 'external_payload_integrity_mismatch');
                }
                try {
                    $progress?->__invoke();
                } catch (Throwable $exception) {
                    $progressFailure = $exception;
                    throw $exception;
                }
            }

            return $body;
        } catch (ExternalPayloadException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            if ($progressFailure !== null) {
                throw $progressFailure;
            }
            throw new ExternalPayloadException('Runtime payload stream could not be read.', 503, 'external_payload_unavailable', previous: $exception);
        } finally {
            $stream->close();
        }
    }

    public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->upload($uri, $headers, $blob, $timeoutSeconds, false);
    }

    public function uploadPayloadBounded(string $uri, array $headers, string $blob, int $timeoutSeconds): array
    {
        return $this->upload($uri, $headers, $blob, $timeoutSeconds, true);
    }

    /** @param array<string, string> $headers
     * @return array<string, mixed>
     */
    private function upload(string $uri, array $headers, string $blob, int $timeoutSeconds, bool $bounded): array
    {
        $request = $this->requestFactory->createRequest('POST', $uri);
        foreach ($headers as $name => $value) {
            $request = $request->withHeader($name, $value);
        }
        $request = $request->withBody($this->streamFactory->createStream($blob));
        $response = $bounded
            ? $this->sendPayloadBounded($request, 65536, $timeoutSeconds)
            : $this->sendRequest($request, true, $timeoutSeconds);
        $stream = $response->getBody();
        try {
            $raw = '';
            while (!$stream->eof()) {
                $chunk = $stream->read(min(8192, 65537 - strlen($raw)));
                if ($chunk === '' && !$stream->eof()) { // @phpstan-ignore booleanNot.alwaysTrue
                    throw new ExternalPayloadException('Runtime upload response stopped before completion.', 503, 'external_payload_unavailable');
                }
                $raw .= $chunk;
                if (strlen($raw) > 65536) {
                    throw new ExternalPayloadException('Runtime upload response exceeds 64 KiB.', 422, 'external_payload_unsupported');
                }
            }
            $decoded = json_decode($raw, true);
            if ($response->getStatusCode() < 200 || $response->getStatusCode() >= 300) {
                throw TransportException::fromResponse($response->getStatusCode(), is_array($decoded) ? $decoded : null, $raw);
            }
            if (!is_array($decoded) || array_is_list($decoded)) {
                throw new ExternalPayloadException('Runtime upload response must be a JSON object.', 422, 'external_payload_unsupported');
            }

            return $decoded;
        } catch (TransportException|ExternalPayloadException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw new ExternalPayloadException('Runtime upload response could not be read.', 503, 'external_payload_unavailable', previous: $exception);
        } finally {
            $stream->close();
        }
    }

    private function sendPayloadBounded(RequestInterface $request, int $maxBytes, int $timeoutSeconds, ?\Closure $progress = null): ResponseInterface
    {
        $maximumTimeout = $progress === null ? 65 : 900;
        if (!$this->supportsBoundedRequests() || $timeoutSeconds < 1 || $timeoutSeconds > $maximumTimeout) {
            throw new \InvalidArgumentException('Bounded payload requests require Guzzle with cURL and a timeout from 1 through '.$maximumTimeout.' seconds.');
        }
        // A streaming response only bounds each read. Let cURL finish the entire
        // transfer within its deadline, using a finite sink that spills to disk.
        $target = Utils::streamFor(Utils::tryFopen('php://temp', 'w+'));
        $written = 0;
        $overflow = false;
        $progressFailure = null;
        $supervise = $progress === null ? null : static function () use ($progress, &$progressFailure): void {
            try {
                $progress();
            } catch (Throwable $error) {
                $progressFailure = $error;
                throw $error;
            }
        };
        $sink = FnStream::decorate($target, [
            'write' => static function (string $bytes) use ($target, $maxBytes, &$written, &$overflow, $supervise): int {
                if (strlen($bytes) > $maxBytes - $written) {
                    $overflow = true;
                    throw new ExternalPayloadException('Runtime payload response exceeds its read bound.', 422, 'external_payload_integrity_mismatch');
                }
                $supervise?->__invoke();
                $count = $target->write($bytes);
                $written += $count;

                return $count;
            },
        ]);
        try {
            return $this->sendRequest($request, timeoutSeconds: $timeoutSeconds, sink: $sink, progress: $supervise);
        } catch (Throwable $exception) {
            $sink->close();
            // cURL invokes the callback while sendRequest() is running.
            /** @var Throwable|null $progressFailure */
            if ($progressFailure !== null) {
                throw $progressFailure;
            }
            if ($overflow) {
                throw new ExternalPayloadException('Runtime payload response exceeds its read bound.', 422, 'external_payload_integrity_mismatch', previous: $exception);
            }
            if ($progress !== null && $request->getMethod() === 'GET'
                && $exception instanceof TransportException && $exception->transientConnectionFailure) {
                throw new ExternalPayloadException('Runtime payload transfer ended before completion.', 503, 'external_payload_unavailable', previous: $exception);
            }

            throw $exception;
        }
    }

    private function nativeControlHttpClient(): GuzzleClient
    {
        if (!$this->client instanceof GuzzleClient) {
            throw new \LogicException('Only the owned Guzzle client can select its native control handler.');
        }

        return $this->nativeControlClient ??= new GuzzleClient([
            'handler' => HandlerStack::create(new ControlSocketHandler()),
        ] + $this->client->getConfig());
    }

    private function sendRequest(
        RequestInterface $request,
        bool $stream = false,
        int|float|null $timeoutSeconds = null,
        ?StreamInterface $sink = null,
        ?\Closure $progress = null,
        ?float $controlTimeout = null,
        bool $hasPollRequestIdentity = false,
    ): ResponseInterface
    {
        $transfer = null;
        $owner = $this->completionOwner;
        $armed = $owner !== null && $owner === \Fiber::getCurrent() && $this->completionArmed;
        $suspend = $armed && $request->getMethod() === 'POST' && (string) $request->getUri() === $this->completionUri
            && !$stream && $sink === null && $progress === null;
        if ($armed) {
            $this->completionArmed = false;
        }
        try {
            $http = $controlTimeout !== null && !function_exists('curl_exec') && !function_exists('curl_multi_exec')
                ? $this->nativeControlHttpClient() : $this->client;
            if ($suspend && $this->client instanceof GuzzleClient) {
                $handler = $this->completionHandler ??= new CompletionRequestHandler();
                $http = new GuzzleClient(['handler' => HandlerStack::create(
                    static fn (RequestInterface $request, array $options) => $handler($request, $options, $owner),
                )] + $this->client->getConfig());
            }
            if (!$http instanceof GuzzleClient) {
                return $http->sendRequest($request);
            }

            $options = $this->guzzleRequestOptions($stream, $timeoutSeconds, $sink, $progress);
            if (!$stream && $sink === null && $request->getHeaderLine('Accept-Encoding') === 'gzip') {
                // Keep the body encoded: decodeJsonResponse() inflates it within its size limit.
                $options['decode_content'] = false;
            }
            $onStats = $http->getConfig('on_stats');
            $options['on_stats'] = static function (TransferStats $stats) use (&$transfer, $onStats): void {
                $transfer = $stats;
                if (is_callable($onStats)) {
                    $onStats($stats);
                }
            };

            return $http->send($request, $options);
        } catch (Throwable $exception) {
            $supervisedPayloadDownload = $progress !== null && $sink !== null && $request->getMethod() === 'GET';
            throw $this->requestFailure($exception, $controlTimeout, $transfer,
                $this->isControlRequest($request->getHeaders()), $hasPollRequestIdentity, $supervisedPayloadDownload);
        } finally {
            if ($armed) {
                $this->disarmCompletionSuspension($owner);
            }
        }
    }

    /** @return array<string, mixed> */
    private function guzzleRequestOptions(bool $stream, int|float|null $timeoutSeconds, ?StreamInterface $sink, ?\Closure $progress): array
    {
        $options = ['synchronous' => true, 'http_errors' => false, 'allow_redirects' => false];
        if ((!$stream && $timeoutSeconds !== null) || $sink !== null) {
            $options['stream'] = false;
        } elseif ($stream) {
            $options['stream'] = true;
        }
        if ($sink !== null) {
            $options['sink'] = $sink;
        }
        if ($progress !== null) {
            $options['progress'] = $progress;
        }
        if ($stream || $timeoutSeconds !== null) {
            $timeout = $timeoutSeconds ?? 30;
            $options += ['timeout' => $timeout, 'read_timeout' => $timeout, 'connect_timeout' => $timeout];
        }

        return $options;
    }

    private function requestFailure(
        Throwable $exception,
        ?float $controlTimeout,
        ?TransferStats $transfer,
        bool $control,
        bool $hasPollRequestIdentity,
        bool $supervisedPayloadDownload,
    ): TransportException {
        $curlError = $transfer?->getHandlerErrorData();
        $timedOut = $curlError === 28;
        if ($controlTimeout !== null && $exception instanceof TransportException) {
            // The native handler reports its own deadline; name the worker plane.
            return !$control && ($exception->response['reason'] ?? null) === 'request_timeout'
                ? $this->controlTimeoutFailure($exception->getPrevious() ?? $exception, $controlTimeout, false)
                : $exception;
        }
        if ($controlTimeout !== null && ($timedOut || $this->isTimeout($exception))) {
            return $this->controlTimeoutFailure($exception, $controlTimeout, $control);
        }

        // A successful status can arrive before the claim or payload is complete.
        // The managed worker retries with the original poll identity in either case.
        $incompleteResponse = ($hasPollRequestIdentity || $supervisedPayloadDownload)
            && $timedOut && $transfer->getResponse()?->getStatusCode() === 200;
        $message = 'HTTP request failed: '.$exception->getMessage();
        if ($incompleteResponse) {
            $message = $hasPollRequestIdentity ? 'The worker poll response timed out before completion.'
                : 'The supervised payload download timed out before completion.';
        }
        // Accept only cURL DNS/connect/timeout/closed-connection failures.
        // Guzzle reports a connection that was reset (55, 56) as a request error, not as a network error.
        $connectionFailure = $transfer?->hasResponse() === false && in_array($curlError, [5, 6, 7, 28, 52, 55, 56], true)
            && ($exception instanceof NetworkExceptionInterface
                || ($exception instanceof ClientExceptionInterface && in_array($curlError, [55, 56], true)));

        // An answer that broke off is as uncertain as one that never came. A refusal's status is certain,
        // except for a conflict: only its text says whether the Server already has this request.
        $status = $transfer?->getResponse()?->getStatusCode() ?? 0;
        $brokenOff = ($status === 409 || in_array(intdiv($status, 100), [2, 5], true))
            && in_array($curlError, [18, 56], true) && $exception instanceof ClientExceptionInterface;

        return new TransportException($message, previous: $exception,
            transientConnectionFailure: $incompleteResponse || $connectionFailure || $brokenOff);
    }
}
