<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\SignalFailed;
use DurableWorkflow\Exception\TransportException;
use Illuminate\Contracts\View\Factory;
use Illuminate\Http\Request;
use InvalidArgumentException;
use JsonException;
use Psr\Log\LoggerInterface;
use Symfony\Component\HttpFoundation\Response;

/** @internal Stateless endpoint for one run-specific signed signal. */
final class SignedSignalController
{
    private const MAX_BODY_BYTES = 1024;
    private const SAFETY_HEADERS = [
        'Cache-Control' => 'no-store',
        'Referrer-Policy' => 'no-referrer',
        'X-Robots-Tag' => 'noindex',
        'X-Frame-Options' => 'DENY',
        'Content-Security-Policy' => "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    ];

    public function __invoke(
        Request $request,
        SignalUrlSigner $urls,
        SignalUrlRuntime $runtime,
        Factory $views,
        LoggerInterface $logger,
    ): Response {
        if (!$urls->enabled) {
            return $this->response(404);
        }
        if (!$urls->hasValidSignature($request)) {
            return $this->response(403, 'This signal link is invalid or has expired.');
        }
        $post = $request->isMethod('POST');
        if ($post && $this->bodyTooLarge($request)) {
            return $this->response(413, 'The signal request body may contain at most 1024 bytes.');
        }
        try {
            $signed = $urls->read($request);
        } catch (InvalidArgumentException|JsonException) {
            return $this->response(400, 'This link does not identify a workflow signal.');
        }
        if (!$post) {
            $action = $request->url().'?'.(string) $request->server('QUERY_STRING');
            $html = $views->make('durable-workflow::signal-confirm', [
                'signal' => $signed->signal,
                'action' => $action,
            ])->render();

            return new Response($html, 200, self::SAFETY_HEADERS + ['Content-Type' => 'text/html; charset=UTF-8']);
        }
        try {
            if (!$runtime->signalUrlsSupported()) {
                return $this->deliveryFailure(
                    $logger,
                    $signed,
                    501,
                    'command_request_keys_unavailable',
                    'Signal URLs require a Server that deduplicates signal request IDs.',
                );
            }
            $runtime->deliverSignedSignal($signed);
        } catch (SignalFailed $error) {
            $status = match (true) {
                $error->isRequestIdConflict() => 409,
                in_array($error->status, [404, 409, 410], true) => 410,
                default => 502,
            };

            return $this->deliveryFailure($logger, $signed, $status, $this->failureReason($error));
        } catch (ServerException $error) {
            return $this->deliveryFailure($logger, $signed, 502, $this->failureReason($error));
        } catch (TransportException) {
            return $this->deliveryFailure($logger, $signed, 502, 'transport_failure');
        }

        return $this->response(202);
    }

    private function failureReason(ServerException $error): string
    {
        return match (true) {
            $error instanceof SignalFailed && $error->isRequestIdConflict() => 'request_id_conflict',
            $error->status === 0 => 'transport_failure',
            default => 'http_'.$error->status,
        };
    }

    private function deliveryFailure(
        LoggerInterface $logger,
        SignedSignal $signed,
        int $status,
        string $reason,
        string $message = 'The signal was not sent.',
    ): Response {
        $logger->warning('Durable Workflow signed signal delivery failed.', [
            'workflow_id' => $signed->workflowId,
            'run_id' => $signed->runId,
            'signal' => $signed->signal,
            'status' => $status,
            'reason' => $reason,
        ]);

        return $this->response($status, $message);
    }

    private function bodyTooLarge(Request $request): bool
    {
        if ((int) $request->headers->get('Content-Length', '0') > self::MAX_BODY_BYTES) {
            return true;
        }
        $body = $request->getContent(true);

        return strlen((string) stream_get_contents($body, self::MAX_BODY_BYTES + 1)) > self::MAX_BODY_BYTES;
    }

    private function response(int $code, string $message = ''): Response
    {
        return new Response($message, $code, self::SAFETY_HEADERS + ['Content-Type' => 'text/plain; charset=UTF-8']);
    }
}
