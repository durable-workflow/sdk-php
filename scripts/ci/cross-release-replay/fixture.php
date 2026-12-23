<?php

declare(strict_types=1);

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;

const QUEUE = 'php-cross-release-replay';
const CHECKPOINT = 'cross-release-resume';
const ECHO_ACTIVITY = 'release-replay.echo';
const SECOND_ACTIVITY = 'release-replay.second';
const AFTER_CHECKPOINT = 'release-replay.after-checkpoint';
const FAILING_CHILD = 'release-replay.failing-child';
const REORDER = 'reorder-after-restart';
const FAMILIES = [
    'single-activity', 'signal-wait', 'condition-timeout', 'update-wait',
    'version-marker', 'saga-compensation', REORDER,
];

final class ReplayFixtureFailure extends RuntimeException
{
}

function jsonLine(mixed $value): void
{
    echo json_encode($value, JSON_THROW_ON_ERROR), PHP_EOL;
}

function readJson(string $path): array
{
    return json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
}

function client(string $tokenPath): Client
{
    $endpoint = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
    if (!is_string($endpoint) || !preg_match('#^http://127\.0\.0\.1:\d+$#D', $endpoint)) {
        throw new ReplayFixtureFailure('The specimen requires an isolated loopback Native runtime.');
    }
    $token = trim((string) file_get_contents($tokenPath));

    return new Client($endpoint, controlToken: $token, workerToken: $token);
}

function awaitSignal(WorkflowContext $context, string $name, string $key): array
{
    $context->waitCondition(static fn (): bool => $context->signals($name) !== [], $key);

    return $context->signals($name);
}

/** Records the workflow's time after a step, so that the other release has to read the same one. */
function sameClock(WorkflowContext $context): void
{
    try {
        $time = $context->replayNow()->format('Y-m-d\TH:i:s.uP');
    } catch (ReplayClockUnavailable) {
        $time = null;
    }
    if ($context->sideEffect(static fn (): ?string => $time) !== $time) {
        throw new ReplayFixtureFailure('The workflow reads another time than the release that recorded it.');
    }
}

function compensate(WorkflowContext $context): string
{
    try {
        $context->childWorkflow(FAILING_CHILD, [], ['queue' => QUEUE]);
    } catch (ChildWorkflowFailed) {
        return $context->activity(ECHO_ACTIVITY, ['compensated']);
    }
    throw new ReplayFixtureFailure('The fixture child unexpectedly succeeded.');
}

function waitForUpdate(WorkflowContext $context): array
{
    $context->waitCondition(static fn (): bool => $context->updates('record') !== [], 'until-update');

    return $context->updates('record');
}

function orderedActivity(WorkflowContext $context, ?string $control): string
{
    $first = $context->activity(ECHO_ACTIVITY, ['first']);
    // Only the restarted negative specimen observes the second result here.
    $first = $control ?? $first;
    if ($first === 'first') {
        return $context->activity(SECOND_ACTIVITY, ['second']);
    }
    $context->sleep(1);

    return $first;
}

function handler(
    string $family,
    AvroPayloadCodec $codec,
    ?string $control = null,
    ?Closure $observe = null,
): Closure {
    return static function (WorkflowContext $context) use ($family, $codec, $control, $observe): array {
        $outcome = match ($family) {
            'single-activity' => $context->activity(ECHO_ACTIVITY, ['activity-result']),
            'signal-wait' => awaitSignal($context, 'input', 'until-input'),
            'condition-timeout' => $context->waitCondition(static fn (): bool => false, 'timeout', 1),
            'update-wait' => waitForUpdate($context),
            'version-marker' => $context->getVersion('release-replay', 1, 2),
            'saga-compensation' => compensate($context),
            REORDER => orderedActivity($context, $control),
        };
        sameClock($context);
        awaitSignal($context, 'resume', CHECKPOINT);
        $arguments = [$outcome];
        $observe?->__invoke(['activity_type' => AFTER_CHECKPOINT, 'arguments' => $codec->envelope($arguments)]);

        return ['outcome' => $context->activity(AFTER_CHECKPOINT, $arguments)];
    };
}

function mismatch(NonDeterministicWorkflow $failure): array
{
    return [
        'reason' => $failure->reason,
        'sequence' => $failure->sequence,
        'expected' => $failure->expected,
        'actual' => $failure->actual,
    ];
}

function runWorker(Client $client, string $identifier, ?string $negativeResult): void
{
    $codec = new AvroPayloadCodec();
    $control = $negativeResult === null ? null : $codec->decodeEnvelope(readJson($negativeResult));
    if ($negativeResult !== null && $control !== 'second') {
        throw new ReplayFixtureFailure('Invalid synthetic reorder value.');
    }
    $worker = new Worker(
        $client,
        QUEUE,
        workerId: $identifier,
        diagnosticListener: static function (string $event, array $details) use ($control): void {
            if ($event === 'worker.registered') {
                echo "registered\n";
                fflush(STDOUT);
            } elseif ($event === 'worker.handler_failed' && $control !== null
                && ($details['exception'] ?? null) instanceof NonDeterministicWorkflow) {
                echo 'control ';
                jsonLine(mismatch($details['exception']));
                fflush(STDOUT);
            }
        },
        enableActivityContinuation: false,
    );
    foreach ([ECHO_ACTIVITY, SECOND_ACTIVITY, AFTER_CHECKPOINT] as $activity) {
        $worker->registerActivity($activity, static fn (ActivityContext $_, mixed $input): mixed => $input);
    }
    $worker->registerWorkflow(FAILING_CHILD, static function (WorkflowContext $_): never {
        throw new ReplayFixtureFailure('Fixture child failure.');
    });
    foreach (FAMILIES as $family) {
        $worker->registerWorkflow($family, handler($family, $codec, $family === REORDER ? $control : null));
        $worker->declareSignal($family, 'resume', static fn (string $input): string => $input);
    }
    $worker->declareSignal('signal-wait', 'input', static fn (string $input): string => $input);
    $worker->declareSignal('update-wait', 'drive', static fn (string $input): string => $input);
    $worker->registerUpdate('update-wait', 'record', static fn (QueryContext $_, string $input): array => [$input]);
    $worker->run(1);
}

function replay(array $history): array
{
    $codec = new AvroPayloadCodec();
    $fixture = ($history['schema'] ?? null) === 'durable-workflow.cross-release-replay-control.v1';
    $workflow = $history['workflow'] ?? [];
    $family = $fixture ? REORDER : $workflow['workflow_type'];
    $rawInput = $history['payloads']['arguments']['data'] ?? null;
    $input = [];
    if (!$fixture) {
        $input = is_string($rawInput) ? $codec->decode($rawInput) : $codec->decodeEnvelope($rawInput);
    }
    if (!is_array($input)) {
        throw new ReplayFixtureFailure('Expected positional fixture workflow input.');
    }
    $observation = null;
    try {
        $result = (new Replayer($codec))->replay(
            handler($family, $codec, observe: static function (array $activity) use (&$observation): void {
                $observation = $activity;
            }),
            $history['history_events'],
            $input,
            QUEUE,
            ['workflow_type' => $family, 'workflow_id' => $workflow['instance_id'] ?? '', 'run_id' => $workflow['run_id'] ?? ''],
        );
    } catch (NonDeterministicWorkflow $failure) {
        return ['failure' => mismatch($failure)];
    }

    return [
        'completed' => $result->terminalFailure === null
            && in_array('complete_workflow', array_column($result->commands, 'type'), true),
        'commands' => $result->commands,
        'after_checkpoint_activity' => $observation,
    ];
}

require_once $argv[1];
$operation = $argv[2];
$arguments = array_slice($argv, 3);
if ($operation === 'replay') {
    jsonLine(replay(readJson($arguments[0])));
    exit;
}
$runtime = client(array_shift($arguments));
switch ($operation) {
    case 'worker':
        runWorker($runtime, $arguments[0], $arguments[1] ?? null);
        break;
    case 'start':
        $handle = $runtime->startWorkflow(
            $arguments[0], $arguments[1], QUEUE,
            executionTimeoutSeconds: 180, runTimeoutSeconds: 120,
        );
        jsonLine(['workflow_id' => $handle->workflowId, 'run_id' => $handle->selectedRunId]);
        break;
    case 'export':
        jsonLine($runtime->exportWorkflowHistory($arguments[0], $arguments[1]));
        break;
    case 'signal':
        jsonLine($runtime->signalWorkflow($arguments[0], $arguments[2], ['signal-result'], $arguments[1]));
        break;
    case 'update':
        jsonLine($runtime->updateWorkflow($arguments[0], 'record', ['update-result'], waitTimeoutSeconds: 10, runId: $arguments[1]));
        break;
    default:
        throw new ReplayFixtureFailure('Unknown fixture operation.');
}
