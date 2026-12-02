<?php

declare(strict_types=1);

use DurableWorkflow\Bridge\Laravel\Facades\DurableWorkflow;
use DurableWorkflow\Bridge\Laravel\SignalUrlSigner;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Testing\AssertionFailed;
use DurableWorkflow\Transport\Transport;
use Illuminate\Contracts\Http\Kernel;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Foundation\Exceptions\Handler;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Facade;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Symfony\Component\HttpFoundation\Response;

$directory = $argv[1];
require $directory.'/vendor/autoload.php';
if (!class_exists(SignalUrlSigner::class)) {
    exit(0);
}

$app = require $directory.'/bootstrap/app.php';
$app->instance('request', Request::create('http://localhost/'));
$kernel = $app->make(Kernel::class);
$kernel->bootstrap();
set_exception_handler(static function (Throwable $error): never {
    fwrite(STDERR, $error->getMessage().PHP_EOL);
    exit(1);
});
$app->make('config')->set('app.key', 'base64:'.base64_encode(random_bytes(32)));
$app->make('config')->set('cache.default', 'array');
$app->make('url')->forceRootUrl('http://localhost');
$handler = $app->make(ExceptionHandler::class);
if ($handler instanceof Handler) {
    $handler->reportable(static function (Throwable $error): void {
        fwrite(STDERR, 'Laravel reported '.$error::class.' at '.basename($error->getFile()).':'.$error->getLine().PHP_EOL);
    });
}

$server = new class implements Transport {
    public bool $supported = true;
    public ?TransportException $failure = null;
    private int $posts = 0;
    /** @var array<string, array{string, list<mixed>}> */
    public array $signals = [];

    public function send(string $method, string $uri, array $headers, ?array $body = null): array
    {
        if ($method === 'GET' && str_ends_with($uri, '/cluster/info')) {
            return ['capabilities' => ['command_request_keys' => $this->supported]];
        }
        if ($method !== 'POST' || $body === null) {
            throw new RuntimeException('Unexpected runtime request in signed signal test.');
        }
        if ($this->failure !== null) {
            throw $this->failure;
        }
        ++$this->posts;
        $requestId = $body['request_id'];
        $arguments = (new AvroPayloadCodec())->decodeEnvelope($body['input']);
        $this->signals[$requestId] ??= [$uri, $arguments];

        return ['request_id' => $requestId];
    }

    public function postCount(): int
    {
        return $this->posts;
    }
};
$logger = new class extends AbstractLogger {
    /** @var list<array{mixed, string, array<mixed>}> */
    public array $entries = [];

    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->entries[] = [$level, (string) $message, $context];
    }
};
$app->instance(LoggerInterface::class, $logger);
$app->instance(Client::class, new Client('https://signed-test.invalid', transport: $server));
Facade::clearResolvedInstances();

function signedSignalRequest(
    Kernel $kernel,
    string $method,
    string $url,
    string $body = '',
    string $contentType = 'application/octet-stream',
): Response {
    $request = Request::create(
        $url,
        $method,
        server: ['REMOTE_ADDR' => '192.0.2.1', 'CONTENT_TYPE' => $contentType],
        content: $body,
    );
    $response = $kernel->handle($request);
    $kernel->terminate($request, $response);

    return $response;
}

function assertSignedSignalResponse(Response $response, int $status): void
{
    if ($response->getStatusCode() !== $status) {
        throw new RuntimeException("Expected signed signal response {$status}, received {$response->getStatusCode()}.");
    }
}

$arguments = [['amount' => 1.0], 'note <plain>'];
$url = DurableWorkflow::signalUrl('invoice 1', 'closed-run', 'approve', $arguments, new DateInterval('PT5M'));
if (!DurableWorkflow::signalUrlsSupported()) {
    throw new RuntimeException('The installed Laravel client did not discover signal URL support.');
}
$page = signedSignalRequest($kernel, 'GET', $url);
assertSignedSignalResponse($page, 200);
if (!str_contains((string) $page->getContent(), 'method="post"')
    || !str_contains((string) $page->getContent(), htmlspecialchars($url, ENT_QUOTES | ENT_SUBSTITUTE, 'UTF-8'))
    || $page->headers->get('Referrer-Policy') !== 'no-referrer'
    || !$page->headers->hasCacheControlDirective('no-store')) {
    throw new RuntimeException('Laravel confirmation did not retain the exact signed URL and privacy headers.');
}
$head = signedSignalRequest($kernel, 'HEAD', $url);
assertSignedSignalResponse($head, 200);
if ($head->getContent() !== '' || $server->postCount() !== 0) {
    throw new RuntimeException('Opening the signed signal link performed a mutation.');
}
foreach ([
    'workflow_id' => 'another invoice',
    'run_id' => 'another-run',
    'signal' => 'reject',
    'arguments' => '["overridden"]',
    'request_id' => 'sdk-php-signal-url-'.str_repeat('a', 32),
    'expires' => (string) (time() + 3600),
] as $key => $replacement) {
    $tampered = preg_replace_callback(
        '/([?&]'.preg_quote($key, '/').'=)[^&]+/',
        static fn (array $match): string => $match[1].rawurlencode($replacement),
        $url,
        1,
    );
    if ($tampered === null || $tampered === $url) {
        throw new RuntimeException("The test did not change the signed {$key}.");
    }
    assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $tampered), 403);
}
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $url.'&workflow_id=other'), 403);
$expired = DurableWorkflow::signalUrl('invoice 1', 'closed-run', 'approve', $arguments, new DateTimeImmutable('-3 minutes'));
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $expired), 403);
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $url, str_repeat('x', 1025)), 413);

$server->supported = false;
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $url), 501);
if ($server->postCount() !== 0) {
    throw new RuntimeException('The installed route sent a signal to a Server without command request keys.');
}
$server->supported = true;
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $url), 202);
$bodyOverride = json_encode([
    'workflow_id' => 'another invoice',
    'run_id' => 'another-run',
    'signal' => 'reject',
    'arguments' => ['overridden'],
], JSON_THROW_ON_ERROR);
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $url, $bodyOverride, 'application/json'), 202);
if ($server->postCount() !== 2 || count($server->signals) !== 1) {
    throw new RuntimeException('The installed route did not reuse the signed request ID.');
}
[$requestPath, $wireArguments] = array_values($server->signals)[0];
if (!str_ends_with($requestPath, '/workflows/invoice%201/runs/closed-run/signal/approve') || $wireArguments !== $arguments) {
    throw new RuntimeException('The installed route changed the signed run target or arguments.');
}

$expectedWarnings = [
    501 => 'command_request_keys_unavailable',
    409 => 'request_id_conflict',
    410 => 'http_404',
    502 => 'transport_failure',
];
foreach ([[409, 'request_id_conflict', 409], [404, 'run_not_active', 410], [null, null, 502]] as [$http, $reason, $expected]) {
    $server->failure = new TransportException('Private diagnostic for note <plain>', $http, ['reason' => $reason]);
    $response = signedSignalRequest($kernel, 'POST', $url);
    assertSignedSignalResponse($response, $expected);
    if ($response->getContent() !== 'The signal was not sent.') {
        throw new RuntimeException('The delivery response exposed a runtime error.');
    }
}
$server->failure = null;
$expectedLogs = [];
foreach ($expectedWarnings as $status => $reason) {
    $expectedLogs[] = ['warning', 'Durable Workflow signed signal delivery failed.', [
        'workflow_id' => 'invoice 1',
        'run_id' => 'closed-run',
        'signal' => 'approve',
        'status' => $status,
        'reason' => $reason,
    ]];
}
if ($logger->entries !== $expectedLogs) {
    throw new RuntimeException('Signed-signal warnings did not keep the authorized target and sanitized reason.');
}

try {
    DurableWorkflow::signalUrl('invoice 1', 'closed-run', 'approve', [str_repeat('x', 2047)], 120);
    throw new RuntimeException('Laravel minted a URL with oversized arguments.');
} catch (InvalidArgumentException $error) {
    if (!str_contains($error->getMessage(), '2 KiB')) {
        throw $error;
    }
}

$fake = DurableWorkflow::fake();
$fakeUrl = DurableWorkflow::signalUrl('fake-invoice', 'run-2', 'approve', ['Ada'], 120);
$fake->assertSignalUrlMinted($fakeUrl);
assertSignedSignalResponse(signedSignalRequest($kernel, 'GET', $fakeUrl), 200);
try {
    $fake->assertSignalSent('fake-invoice', 'approve', ['Ada']);
    throw new RuntimeException('The fake sent the signal during confirmation.');
} catch (AssertionFailed) {
}
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $fakeUrl), 202);
$fake->assertSignalSent('fake-invoice', 'approve', ['Ada']);

$app->make('config')->set('durable-workflow.signal_urls.enabled', false);
$app->forgetInstance(SignalUrlSigner::class);
assertSignedSignalResponse(signedSignalRequest($kernel, 'POST', $fakeUrl), 404);
$app->make('config')->set('durable-workflow.signal_urls.enabled', true);
$app->forgetInstance(SignalUrlSigner::class);

for ($attempt = 0; $attempt < 30; ++$attempt) {
    $limited = signedSignalRequest($kernel, 'HEAD', $fakeUrl);
}
assertSignedSignalResponse($limited, 429);

fwrite(STDOUT, 'Laravel signed signal URL feature passed.'.PHP_EOL);
