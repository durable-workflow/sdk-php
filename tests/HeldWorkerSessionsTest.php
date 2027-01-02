<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\HeldWorkerSessions;
use DurableWorkflow\Worker\WorkerSessionOptions;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class HeldWorkerSessionsTest extends TestCase
{
    private const OPEN = ['run_closed_at' => null];
    private const ENDED = ['run_closed_at' => '2027-01-02T00:00:00.000000Z', 'run_closed_reason' => 'completed'];

    private float $now = 100.0;
    /** @var list<string> */
    private array $lost = [];

    public function testTheLeaseIsRenewedAtHalfItsLengthUntilTheWorkflowHasEnded(): void
    {
        $held = $this->held();
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'first'));
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'second'));
        self::assertSame(2.0, $held->dueIn());
        self::assertSame([], $this->renew($held, 1.9));
        self::assertSame(['second/status', 's/heartbeat'], $this->renew($held, 0.1, self::OPEN, []));
        self::assertSame(2.0, $held->dueIn());
        self::assertSame(['second/status'], $this->renew($held, 2, self::ENDED));
        self::assertSame([[], [], INF], [$held->ids(), $this->lost, $held->dueIn()]);
    }

    public function testOneOpenWorkflowKeepsASessionThatSeveralUse(): void
    {
        $held = $this->held();
        foreach (['open', 'gone', 'ended'] as $workflow) {
            $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity($workflow, $workflow));
        }
        $gone = new ServerException('Unknown.', 404, 'task_not_found');
        self::assertSame(['ended/status', 'gone/status', 'open/status', 's/heartbeat'], $this->renew($held, 2, self::ENDED, $gone, self::OPEN, []));
        self::assertSame(['open/status', 's/heartbeat'], $this->renew($held, 2, self::OPEN, []));
    }

    public function testAWorkflowThatContinuesAsNewKeepsTheSession(): void
    {
        $held = $this->held();
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'a'));
        self::assertSame(['a/status', 's/heartbeat'], $this->renew($held, 2, ['run_closed_reason' => 'continued'] + self::ENDED, []));
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'b'));
        self::assertSame(['b/status'], $this->renew($held, 2, self::ENDED), 'The new run has taken the place of the one before.');
    }

    /** Its attempt is over, and it waits for the next one. */
    public function testAnActivityThatWaitsForItsRetryKeepsTheSession(): void
    {
        $held = $this->held();
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'a'));
        $over = new ServerException('Over.', 409, 'stale_attempt', ['run_closed_at' => null]);
        self::assertSame(['a/status', 's/heartbeat'], $this->renew($held, 2, $over, []));
        self::assertSame(['s'], $held->ids());
    }

    #[TestWith([503])]
    #[TestWith([401])]
    #[TestWith([0])]
    public function testARequestWithoutAnAnswerIsRepeated(int $status): void
    {
        $held = $this->held();
        foreach (['s', 't'] as $id) {
            $held->hold(new WorkerSessionOptions($id, leaseSeconds: 5), self::activity('workflow', $id));
        }
        $error = $status === 0 ? new TransportException('Refused.') : new ServerException('Later.', $status);
        self::assertSame(['s/status'], $this->renew($held, 2, $error), 'The second session would only wait as well.');
        self::assertSame(1.0, $held->dueIn());
        self::assertSame(['s/status', 's/heartbeat'], $this->renew($held, 1, self::OPEN, $error));
        self::assertSame(['s/status', 's/heartbeat', 't/status', 't/heartbeat'], $this->renew($held, 1, self::OPEN, [], self::OPEN, []));
        self::assertSame([], $this->lost);
    }

    #[TestWith([409, 'session_not_active', 'expired', ['s']])]
    #[TestWith([409, 'session_not_active', 'closed', []])]
    #[TestWith([409, 'session_owner_mismatch', 'active', ['s']])]
    #[TestWith([404, 'session_not_found', null, ['s']])]
    #[TestWith([412, 'worker_not_registered', null, ['s']])]
    public function testARefusalEndsTheRenewals(int $status, string $reason, ?string $session, array $lost): void
    {
        $held = $this->held();
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5), self::activity('workflow', 'a'));
        $this->renew($held, 2, self::OPEN, new ServerException('No.', $status, $reason, ['session' => ['status' => $session]]));
        self::assertSame([[], $lost], [$held->ids(), $this->lost]);
    }

    public function testTheTtlEndsTheRenewalsAndALaterActivityDoesNotMoveIt(): void
    {
        $held = $this->held();
        $options = new WorkerSessionOptions('s', leaseSeconds: 5, ttlSeconds: 6);
        $held->hold($options, self::activity('workflow', 'a'));
        $this->now += 4;
        $held->hold($options, self::activity('workflow', 'b'));
        self::assertSame([], $this->renew($held, 2));
        self::assertSame([], $held->ids());
    }

    public function testTheApplicationRenewsASessionThatNoActivityHasUsed(): void
    {
        $held = $this->held();
        $held->hold(new WorkerSessionOptions('s', leaseSeconds: 5));
        self::assertSame([], $this->renew($held, 60));
        self::assertSame(['s'], $held->ids());
    }

    public function testAnotherProcessRenewsThemWhileAnActivityRuns(): void
    {
        $held = $this->held();
        foreach (['s', 't'] as $id) {
            $held->hold(new WorkerSessionOptions($id, leaseSeconds: 5), self::activity('workflow', $id));
        }
        $this->now += 1;
        $message = json_decode(json_encode($held->export('t'), JSON_THROW_ON_ERROR), true, 8, JSON_THROW_ON_ERROR);
        $this->now = 5000;
        $helper = $this->held();
        $helper->import($message);
        self::assertSame([['s'], 1.0], [$helper->ids(), $helper->dueIn()]);
        self::assertSame(['s/status', 's/heartbeat'], $this->renew($helper, 1, self::OPEN, []));
    }

    /** A longer message would end the activity. */
    public function testTheMessageToTheOtherProcessStaysSmall(): void
    {
        $held = $this->held();
        for ($i = 0; $i < 500; ++$i) {
            $held->hold(new WorkerSessionOptions(str_repeat('s', 250).($i % 100), leaseSeconds: 5), self::activity(str_repeat('r', 23).$i, str_repeat('a', 23).$i));
        }
        self::assertLessThan(50_000, strlen(json_encode($held->export(), JSON_THROW_ON_ERROR)));
    }

    private function held(): HeldWorkerSessions
    {
        return new HeldWorkerSessions(fn (): float => $this->now, function (string $id): void {
            $this->lost[] = $id;
        });
    }

    /** @return array<string, string> */
    private static function activity(string $workflow, string $task): array
    {
        return ['workflow_id' => $workflow, 'run_id' => $workflow.$task, 'task_id' => $task, 'activity_attempt_id' => $task.'-1'];
    }

    /**
     * @param array<string, mixed>|\Throwable ...$answers
     * @return list<string> the requests
     */
    private function renew(HeldWorkerSessions $held, float $later, array|\Throwable ...$answers): array
    {
        $this->now += $later;
        $transport = new FakeTransport(array_values($answers));
        $held->renewDue(new Client('http://server', transport: $transport), 'worker');

        return array_map(static fn (array $request): string => implode('/', array_slice(explode('/', $request['uri']), -2)), $transport->requests);
    }
}
