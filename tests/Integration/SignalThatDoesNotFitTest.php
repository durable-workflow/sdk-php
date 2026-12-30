<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** One signal with wrong arguments doesn't stop a run: the Server withdraws it (durable-workflow/server#2331). */
final class SignalThatDoesNotFitTest extends TestCase
{
    private string $id;
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'unfit-signal-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'unfit');
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{?Closure, mixed, mixed, mixed, 4?: ?PayloadProtection, 5?: ?PayloadProtection}> */
    public static function unfit(): iterable
    {
        $number = static function (int $value): void {};
        $record = ['count' => ActivityResultKind::Long];
        $own = self::keys('k');
        yield 'no signature, read as a number' => [null, ActivityResultKind::Long, 'private', 7];
        yield 'no signature and no arguments' => [null, ActivityResultKind::Long, [], 7];
        yield 'an array, read as a record' => [static function (array $order): void {}, $record, ['count' => 'private'], ['count' => 7]];
        yield 'sent before the first worker' => [$number, null, 'private', 7, null, null, true];
        yield 'encrypted, of another type' => [$number, null, 'private', 7, $own, $own];
        yield 'not encrypted' => [$number, null, 7, 7, $own, null];
        yield 'encrypted with another key of the same name' => [$number, null, 7, 7, $own, self::keys('x')];
    }

    /** @param ActivityResultKind|array<string, ActivityResultKind>|null $kind */
    #[DataProvider('unfit')]
    public function testItIsWithdrawnAndTheRunTakesTheNextOne(
        ?Closure $declaration, ActivityResultKind|array|null $kind, mixed $wrong, mixed $right,
        ?PayloadProtection $worker = null, ?PayloadProtection $sender = null, bool $early = false,
    ): void {
        $client = $this->client($worker);
        if (!$early) {
            $this->startWorker($declaration, $kind, $worker);
        }
        $client->startWorkflow('takes', $this->id, $this->id);
        if (!$early) {
            $this->eventually(fn (): bool => in_array('ConditionWaitOpened', $this->events($client), true));
        }
        $this->client($sender)->signalWorkflow($this->id, 'go', $wrong === [] ? [] : [$wrong]);
        if ($early) {
            $this->startWorker($declaration, $kind, $worker);
        }
        $this->eventually(fn (): bool => in_array('SignalRejected', $this->events($client), true));
        $client->signalWorkflow($this->id, 'go', [$right]);

        self::assertSame([[$right]], $client->workflowHandle($this->id)->result(40));
        self::assertSame(1, count(array_keys($this->events($client), 'SignalRejected', true)));
        self::assertSame(1, substr_count($this->logged(), "worker.signal_rejected\n"));
        self::assertStringNotContainsString('worker.handler_failed', $this->logged());
    }

    /** @return iterable<string, array{Closure, mixed, mixed}> */
    public static function accepted(): iterable
    {
        $array = static function (array $value): void {};
        $year = AvroMapValue::fromPairs([['2024', 5]]);
        yield 'array, an empty map' => [$array, AvroMapValue::fromPairs([]), AvroMapValue::fromPairs([])];
        yield 'array, a year as the key' => [$array, $year, $year];
        yield 'array, an empty list' => [$array, [], []];
        yield 'array or null, null' => [static function (?array $value): void {}, null, null];
        yield 'array or text, a year as the key' => [static function (array|string $value): void {}, $year, $year];
        yield 'iterable, a map' => [static function (iterable $value): void {}, $year, $year];
        yield 'float, a whole number' => [static function (float $value): void {}, 1, 1];
        yield 'object, a map' => [static function (object $value): void {}, ['a' => 1], ['a' => 1]];
        yield 'object, bytes' => [static function (object $value): void {}, AvroBinaryValue::fromBytes("\xff"), AvroBinaryValue::fromBytes("\xff")];
        yield 'class, a map' => [static function (\DateTimeInterface $value): void {}, ['a' => 1], ['a' => 1]];
    }

    /** The Server compares a signal with the same declaration, so what it accepts isn't withdrawn. */
    #[DataProvider('accepted')]
    public function testOneThatTheServerAcceptsStays(Closure $declaration, mixed $value, mixed $expected): void
    {
        $client = $this->client();
        $this->startWorker($declaration, null);
        $client->startWorkflow('takes', $this->id, $this->id);
        $this->eventually(fn (): bool => in_array('ConditionWaitOpened', $this->events($client), true));
        $client->signalWorkflow($this->id, 'go', [$value]);

        self::assertEquals([[$expected]], $client->workflowHandle($this->id)->result(40));
        self::assertNotContains('SignalRejected', $this->events($client));
    }

    /** The signal fits its declaration, so the code is wrong. */
    public function testOneThatFitsItsDeclarationWaitsForCorrectedCode(): void
    {
        $client = $this->client();
        $declaration = static function (string $value): void {};
        $this->startWorker($declaration, ActivityResultKind::Long);
        $client->startWorkflow('takes', $this->id, $this->id);
        $this->eventually(fn (): bool => in_array('ConditionWaitOpened', $this->events($client), true));
        $client->signalWorkflow($this->id, 'go', ['good']);
        $this->eventually(fn (): bool => str_contains($this->logged(), "worker.handler_failed\n"));

        $this->stopWorker();
        $this->startWorker($declaration, ActivityResultKind::Text);
        self::assertSame([['good']], $client->workflowHandle($this->id)->result(60));
        self::assertNotContains('SignalRejected', $this->events($client));
    }

    public function testOneWhoseKeyIsMissingStaysAndWaitsForTheKeyOnlyIfItIsRead(): void
    {
        $both = new PayloadProtection(['live' => str_repeat('k', 32), 'new' => str_repeat('n', 32)], 'new');
        $declaration = static function (int $value): void {};
        $client = $this->client($both);
        $starter = $this->client(self::keys('k'));
        $starter->startWorkflow('takes', $this->id, $this->id);
        $starter->startWorkflow('ignores', "{$this->id}-ignores", $this->id);
        $client->signalWorkflow($this->id, 'go', [7]);
        $client->signalWorkflow("{$this->id}-ignores", 'go', [7]);
        $this->startWorker($declaration, null, self::keys('k'));
        self::assertSame('done', $client->workflowHandle("{$this->id}-ignores")->result(40));
        $this->eventually(fn (): bool => str_contains($this->logged(), "worker.handler_failed\n"));

        $this->stopWorker();
        $this->startWorker($declaration, null, $both);
        self::assertSame([[7]], $client->workflowHandle($this->id)->result(60));
        self::assertNotContains('SignalRejected', $this->events($client));
    }

    private static function keys(string $byte): PayloadProtection
    {
        return new PayloadProtection(['live' => str_repeat($byte, 32)], 'live');
    }

    private function client(?PayloadProtection $protection = null): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'),
            controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client', payloadProtection: $protection);
    }

    /** @return list<string> */
    private function events(Client $client): array
    {
        return array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflowForObservation($this->id)->runId), false), 'event_type');
    }

    private function logged(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function eventually(callable $look): void
    {
        $deadline = microtime(true) + 45;
        while (!$look()) {
            self::assertLessThan($deadline, microtime(true), 'It took too long. The log has: '.$this->logged());
            usleep(200_000);
        }
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = null;
        }
    }

    /** @param ActivityResultKind|array<string, ActivityResultKind>|null $kind */
    private function startWorker(?Closure $declaration, ActivityResultKind|array|null $kind, ?PayloadProtection $protection = null): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'),
                workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker', payloadProtection: $protection), $this->id,
                diagnosticListener: static fn (string $event): mixed => file_put_contents($file, "{$event}\n", FILE_APPEND));
            $worker->registerWorkflow('takes', static function (WorkflowContext $context) use ($kind): array {
                $context->waitCondition(static fn (): bool => $context->signals('go', $kind) !== [], 'go');

                return $context->signals('go', $kind);
            });
            $worker->registerWorkflow('ignores', static fn (WorkflowContext $context): string => 'done');
            $worker->declareSignal('takes', 'go', $declaration);
            $worker->declareSignal('ignores', 'go', $declaration);
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
