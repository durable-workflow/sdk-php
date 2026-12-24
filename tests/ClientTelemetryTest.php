<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Tests\Support\FakeTransport;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class ClientTelemetryTest extends TestCase
{
    public function testCommandsCarryTheCallersContextAndPreserveBusinessInputAndRequestKeys(): void
    {
        $provider = new TracerProvider(new SimpleSpanProcessor(new InMemoryExporter()));
        $caller = $provider->getTracer('application')->spanBuilder('caller')->startSpan();
        $scope = Configurator::create()->withTracerProvider($provider)->withPropagator(TraceContextPropagator::getInstance())
            ->storeInContext($caller->storeInContext(Context::getRoot()))->activate();
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use ($provider): array {
            $http = $provider->getTracer('http-client')->spanBuilder('HTTP '.$method)->startSpan();
            $httpScope = $http->activate();
            try {
                return ['workflow_id' => 'order', 'run_id' => 'run', 'workflow_type' => 'orders', 'status' => 'pending',
                    'accepted' => true, 'duplicate' => false, 'outcome' => 'cancelled', 'cancellation_request' => null];
            } finally {
                $httpScope->detach();
                $http->end();
            }
        });
        $client = (new Client('https://server.example', transport: $transport))->withTelemetry(new ExecutionTelemetry($provider));
        try {
            $input = [['observability_context' => ['business' => 'preserved']]];
            $client->startWorkflow('orders', 'order', 'orders', $input);
            $client->signalWorkflow('order', 'ready', $input, requestId: 'signal-original');
            $client->updateWorkflowReceipt('order', 'status', $input, requestId: 'update-original');
            $client->cancelWorkflow('order', 'requested');
            $commands = $transport->requests;
            self::assertCount(4, $commands);
            foreach ($commands as $command) {
                $context = $command['body']['observability_context'];
                self::assertSame('durable-workflow.trace-context', $context['schema']);
                self::assertSame($caller->getContext()->getSpanId(), substr($context['carrier']['traceparent'], 36, 16));
                self::assertArrayNotHasKey('baggage', $context['carrier']);
            }
            self::assertSame($input, $client->payloadCodec()->decodeEnvelope($commands[0]['body']['input']));
            self::assertSame('signal-original', $commands[1]['body']['request_id']);
            self::assertSame('update-original', $commands[2]['body']['request_id']);
        } finally {
            $scope->detach();
            $caller->end();
        }
    }
}
