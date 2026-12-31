<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\HistoryPages;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A workflow task, a query and the validation of an update read a run's history in the same way (durable-workflow/server#2345). */
final class HistoryPagesTest extends TestCase
{
    private const EVENTS = 7;
    private const PATHS = ['workflow' => 'workflow-tasks', 'query' => 'query-tasks', 'validation' => 'update-validation-tasks'];

    /** @var list<array{string, array<string, mixed>}> */
    private array $sent = [];

    /** @return iterable<string, array{string}> */
    public static function kinds(): iterable
    {
        foreach (array_keys(self::PATHS) as $kind) {
            yield $kind => [$kind];
        }
    }

    #[DataProvider('kinds')]
    public function testEveryPageIsRead(string $kind): void
    {
        $this->runWorker([[$kind, ['history_events' => self::events(1, 3), 'next_history_page_token' => 'a']]],
            ['a' => [self::events(4, 6), 'b'], 'b' => [self::events(7, 7), null]]);

        $this->assertAnswered($kind);
        $pages = $this->bodies("/{$kind}-1/history");
        self::assertSame(['a', 'b'], array_column($pages, 'next_history_page_token'));
        $attempt = ['workflow' => 'workflow_task_attempt', 'query' => 'query_task_attempt', 'validation' => 'update_validation_attempt'][$kind];
        self::assertSame(['worker', 1], [$pages[0]['lease_owner'], $pages[0][$attempt]]);
    }

    /** @return iterable<string, array{string, array<string, array{list<array<string, mixed>>, ?string}>, string}> */
    public static function parts(): iterable
    {
        foreach (array_keys(self::PATHS) as $kind) {
            yield "{$kind}, last page missing" => [$kind, ['a' => [self::events(4, 6), null]], 'it ends with event 6 instead of 7'];
            yield "{$kind}, middle page missing" => [$kind, ['a' => [self::events(6, 7), null]], 'event 4 is missing'];
            yield "{$kind}, the same page again" => [$kind, ['a' => [self::events(4, 5), 'a']], 'the same page of the history twice'];
        }
    }

    /** @param array<string, array{list<array<string, mixed>>, ?string}> $pages */
    #[DataProvider('parts')]
    public function testAPartOfTheHistoryNeverGivesAnAnswer(string $kind, array $pages, string $message): void
    {
        $this->runWorker([[$kind, ['history_events' => self::events(1, 3), 'next_history_page_token' => 'a']]], $pages);

        self::assertSame([], [...$this->bodies("/{$kind}-1/complete"), ...$this->bodies("/{$kind}-1/approve")]);
        $failures = [...$this->bodies("/{$kind}-1/fail"), ...$this->bodies("/{$kind}-1/reject")];
        self::assertCount(1, $failures);
        self::assertStringContainsString($message, json_encode($failures[0], JSON_THROW_ON_ERROR));
        if ($kind === 'validation') {
            self::assertSame('update_validation_worker_failed', $failures[0]['failure']['reason'], "It isn't the validator's rejection.");
        }
    }

    /** The first task keeps the run, the query and the validation leave it in place, and the last task still finds it. */
    public function testAWorkerThatStillHasTheRunReadsOnlyWhatIsNew(): void
    {
        $kept = ['history_after_sequence' => 5, 'sticky_replay_mode' => 'sticky_hit_expected'];
        $new = $kept + ['history_events' => self::events(6, 7)];
        $worker = $this->runWorker([
            ['workflow', ['history_events' => self::events(1, 5), 'history_last_sequence' => 5]],
            ['query', $new],
            ['query', $kept + ['history_events' => [], 'last_history_sequence' => 5]],
            ['validation', $kept + ['history_events' => self::events(6, 6), 'next_history_page_token' => 'b']],
            ['workflow', $new],
        ], ['b' => [self::events(7, 7), null]]);

        self::assertSame([self::EVENTS, 5], array_map(static fn (array $body): mixed =>
            (new AvroPayloadCodec())->decodeEnvelope($body['result_envelope']), $this->bodies('/complete', 'query')));
        self::assertCount(1, $this->bodies('/approve'));
        self::assertCount(2, $this->bodies('/complete', 'workflow'));
        self::assertCount(1, $this->bodies('/history'), 'Only the second page of the validation.');
        self::assertSame(1, $worker->stickyCacheMetrics()['hit']);
    }

    #[DataProvider('kinds')]
    public function testAWorkerWithoutTheRunReadsAllOfIt(string $kind): void
    {
        $this->runWorker([[$kind, ['history_after_sequence' => 5, 'sticky_replay_mode' => 'sticky_hit_expected', 'history_events' => self::events(6, 7)]]],
            ['' => [self::events(1, 4), 'b'], 'b' => [self::events(5, 7), null]]);

        $this->assertAnswered($kind);
        self::assertSame([false, true], array_map(static fn (array $body): bool => isset($body['next_history_page_token']), $this->bodies('/history')));
    }

    /** If the run goes on meanwhile, the Server's pages do too. The workflow gets the new events with its next task. */
    #[DataProvider('kinds')]
    public function testTheHistoryEndsWithTheTasksLastEvent(string $kind): void
    {
        $this->runWorker([[$kind, ['history_events' => self::events(1, 3), 'next_history_page_token' => 'a']]], ['a' => [self::events(4, 9), 'b']]);

        $this->assertAnswered($kind);
        self::assertCount(1, $this->bodies('/history'));
        if ($kind === 'workflow') {
            self::assertSame(self::EVENTS, $this->bodies('/complete')[0]['sticky_cache']['history_last_sequence']);
        }
    }

    /** As after a checkpoint or the delivery of a cancellation: the task's own end is older than that. */
    public function testANewReadingEndsWhereItsFirstPageSays(): void
    {
        $pages = [
            'start' => ['history_events' => self::events(1, 3), 'next_history_page_token' => 'a', 'last_history_sequence' => 5],
            'a' => ['history_events' => self::events(4, 6), 'next_history_page_token' => 'b', 'last_history_sequence' => 7],
        ];
        $read = [];
        $page = static function (?string $token) use (&$pages, &$read): array {
            $read[] = $token;

            return $pages[$token];
        };

        self::assertSame(self::events(1, 5), HistoryPages::from($page, 'start'));
        self::assertSame(['start', 'a'], $read, 'The last page has only events that arrived meanwhile.');

        $pages['a'] = ['history_events' => self::events(4, 4), 'next_history_page_token' => null, 'last_history_sequence' => 5];
        $this->expectExceptionMessage('it ends with event 4 instead of 5');
        HistoryPages::from($page, 'start');
    }

    private function assertAnswered(string $kind): void
    {
        self::assertSame([], [...$this->bodies('/fail'), ...$this->bodies('/reject')]);
        $answers = $this->bodies("/{$kind}-1/".($kind === 'validation' ? 'approve' : 'complete'));
        self::assertCount(1, $answers);
        if ($kind === 'query') {
            self::assertSame(self::EVENTS, (new AvroPayloadCodec())->decodeEnvelope($answers[0]['result_envelope']));
        }
        if ($kind === 'workflow') {
            self::assertSame('start_timer', $answers[0]['commands'][0]['type'], 'The replay went through every recorded timer.');
        }
    }

    /**
     * @param list<array{string, array<string, mixed>}> $tasks
     * @param array<string, array{list<array<string, mixed>>, ?string}> $pages by their token
     */
    private function runWorker(array $tasks, array $pages = []): Worker
    {
        $number = 0;
        $transport = FakeTransport::forWorker(handler: function (string $method, string $uri, array $headers, ?array $body) use (&$tasks, &$number, $pages): array {
            $path = substr($uri, strlen('https://server.example/api/worker'));
            $this->sent[] = [$path, $body ?? []];
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.83.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['update_validation_tasks' => true,
                    'synchronous_update_validation' => ['supported' => true, 'acceptance_boundary' => 'validator_approved',
                        'worker_capability' => 'update_validation_tasks', 'workflow_contract_field' => 'update_validators']]]];
            }
            if (preg_match('~\A/(workflow|query)-tasks/poll\z~', $path, $polled) === 1) {
                $kind = $tasks[0][0] ?? null;
                if ($kind === null) {
                    return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
                }
                if (($kind === 'query') !== ($polled[1] === 'query')) {
                    return ['task' => null, 'poll_status' => 'empty'];
                }

                return ['poll_status' => 'leased', 'task' => array_shift($tasks)[1] + self::task($kind, "{$kind}-".++$number)];
            }
            if (str_ends_with($path, '/history')) {
                [$events, $next] = $pages[$body['next_history_page_token'] ?? ''];

                return ['history_events' => $events, 'next_history_page_token' => $next];
            }
            if (preg_match('~\A/workflow-tasks/([^/]+)/heartbeat\z~', $path, $task) === 1) {
                return ['task_id' => $task[1], 'workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'renewed' => true];
            }

            return str_ends_with($path, '/poll') ? ['task' => null, 'poll_status' => 'empty'] : ['registered' => true];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders', workerId: 'worker');
        $worker->registerWorkflow('waiting', static function (WorkflowContext $context): void {
            while (true) {
                $context->sleep(1);
            }
        });
        $worker->registerQuery('waiting', 'events', static fn (QueryContext $context): int => count($context->history));
        $worker->registerUpdate('waiting', 'go', static fn (QueryContext $context): string => 'gone');
        $worker->registerUpdateValidator('waiting', 'go', static fn (QueryContext $context): bool => count($context->history) === self::EVENTS);
        $worker->run(0);

        return $worker;
    }

    /** @return array<string, mixed> */
    private static function task(string $kind, string $id): array
    {
        return ['workflow_id' => 'wf', 'run_id' => 'run', 'workflow_type' => 'waiting', 'lease_owner' => 'worker', 'payload_codec' => 'avro',
            'last_history_sequence' => self::EVENTS, 'history_after_sequence' => 0, 'next_history_page_token' => null] + match ($kind) {
                'workflow' => ['task_id' => $id, 'workflow_task_attempt' => 1],
                'query' => ['query_task_id' => $id, 'query_task_attempt' => 1, 'query_name' => 'events',
                    'query_arguments' => (new AvroPayloadCodec())->envelope([])],
                default => ['task_kind' => 'update_validation', 'update_validation_task_id' => $id, 'update_validation_attempt' => 1,
                    'update_name' => 'go', 'update_arguments' => (new AvroPayloadCodec())->envelope([])],
            };
    }

    /**
     * WorkflowStarted, then timers that are scheduled and fire.
     *
     * @return list<array<string, mixed>>
     */
    private static function events(int $from, int $to): array
    {
        return array_map(static fn (int $sequence): array => ['id' => "event-{$sequence}", 'sequence' => $sequence,
            'event_type' => $sequence === 1 ? 'WorkflowStarted' : ($sequence % 2 === 0 ? 'TimerScheduled' : 'TimerFired'),
            'payload' => $sequence === 1 ? [] : ['sequence' => intdiv($sequence, 2), 'timer_id' => 'timer-'.intdiv($sequence, 2), 'delay_seconds' => 1]],
            range($from, $to));
    }

    /** @return list<array<string, mixed>> */
    private function bodies(string $end, string $kind = ''): array
    {
        return array_column(array_filter($this->sent, static fn (array $request): bool =>
            str_ends_with($request[0], $end) && ($kind === '' || str_starts_with($request[0], '/'.self::PATHS[$kind]))), 1);
    }
}
