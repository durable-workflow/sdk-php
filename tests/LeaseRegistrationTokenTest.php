<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use PHPUnit\Framework\TestCase;

/**
 * A lease owner and attempt are visible to other workers, so lease requests carry the
 * owner's registration token once its registration acknowledged server support.
 */
final class LeaseRegistrationTokenTest extends TestCase
{
    private const TOKEN = '0123456789abcdef0123456789abcdef';

    /** @return iterable<string, array{string}> */
    public static function leasePaths(): iterable
    {
        foreach ([
            '/worker/workflow-tasks/t-1/complete', '/worker/workflow-tasks/t-1/fail',
            '/worker/workflow-tasks/t-1/heartbeat', '/worker/workflow-tasks/t-1/history',
            '/worker/workflow-tasks/t-1/deliver-cancellation',
            '/worker/workflow-tasks/t-1/cancellation-scopes/open', '/worker/workflow-tasks/t-1/cancellation-scopes/prepare',
            '/worker/workflow-tasks/t-1/cancellation-scopes/deliver', '/worker/workflow-tasks/t-1/cancellation-scopes/checkpoint',
            '/worker/workflow-tasks/t-1/local-activities/prepare', '/worker/workflow-tasks/t-1/local-activities/recover',
            '/worker/workflow-tasks/t-1/local-activities/checkpoint', '/worker/workflow-tasks/t-1/local-activities/checkpoint-group',
            '/worker/workflow-tasks/t-1/local-activities/a-1/control', '/worker/workflow-tasks/t-1/local-activities/a-1/heartbeat',
            '/worker/workflow-tasks/t-1/local-activities/a-1/outcome',
            '/worker/workflow-tasks/t-1/local-activities/a-1/acknowledge-cancellation',
            '/worker/activity-tasks/t-1/complete', '/worker/activity-tasks/t-1/fail',
            '/worker/activity-tasks/t-1/heartbeat', '/worker/activity-tasks/t-1/renew-lease',
            '/worker/activity-tasks/t-1/acknowledge-cancellation', '/worker/activity-tasks/t-1/continuation/complete',
            '/worker/activity-tasks/t-1/continuation/history',
            '/worker/query-tasks/q-1/complete', '/worker/query-tasks/q-1/fail',
            '/worker/update-validation-tasks/t-1/approve', '/worker/update-validation-tasks/t-1/reject',
        ] as $path) {
            yield $path => [$path];
        }
    }

    /** @dataProvider leasePaths */
    #[\PHPUnit\Framework\Attributes\DataProvider('leasePaths')]
    public function testEachLeaseRequestCarriesTheOwnersToken(string $path): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);

        self::assertSame(['lease_owner' => 'worker-a', 'registration_token' => self::TOKEN],
            $this->credential($client, 'POST', $path, ['lease_owner' => 'worker-a']));
    }

    public function testTheTokenFollowsTheLeaseOwnerAndOnlyLeasePaths(): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);

        self::assertSame(['lease_owner' => 'worker-b'],
            $this->credential($client, 'POST', '/worker/workflow-tasks/t-1/complete', ['lease_owner' => 'worker-b']));
        foreach (['/worker/workflow-tasks/poll', '/worker/activity-tasks/poll',
            '/worker/activity-tasks/t-1/status'] as $path) {
            self::assertArrayNotHasKey('registration_token',
                $this->credential($client, 'POST', $path, ['lease_owner' => 'worker-a']), $path);
        }
        $explicit = ['lease_owner' => 'worker-a', 'registration_token' => str_repeat('f', 32)];
        self::assertSame($explicit, $this->credential($client, 'POST', '/worker/workflow-tasks/t-1/complete', $explicit));
    }

    public function testAClearedTokenIsNoLongerSentAndMalformedTokensAreRefused(): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);
        $client->setLeaseRegistrationToken('worker-a', null);

        self::assertSame(['lease_owner' => 'worker-a'],
            $this->credential($client, 'POST', '/worker/activity-tasks/t-1/heartbeat', ['lease_owner' => 'worker-a']));
        $this->expectException(\InvalidArgumentException::class);
        $client->setLeaseRegistrationToken('worker-a', 'not-a-token');
    }

    public function testTheActivityLeaseHelperProvesRenewalsWithTheWorkersToken(): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);
        $configuration = $client->activityLeaseProcessConfiguration();
        self::assertSame(['worker-a' => self::TOKEN], $configuration['lease_registration_tokens']);

        $build = new \ReflectionMethod(\DurableWorkflow\Worker\ActivityLeaseMaintainer::class, 'client');
        $helper = $build->invoke(null, $configuration);
        self::assertInstanceOf(Client::class, $helper);
        self::assertSame(['lease_owner' => 'worker-a', 'registration_token' => self::TOKEN],
            $this->credential($helper, 'POST', '/worker/activity-tasks/t-1/renew-lease', ['lease_owner' => 'worker-a']));
        self::assertSame(['worker_id' => 'worker-a', 'registration_token' => self::TOKEN],
            $this->credential($helper, 'POST', '/worker/heartbeat', ['worker_id' => 'worker-a']));

        $this->expectException(\UnexpectedValueException::class);
        $build->invoke(null, ['lease_registration_tokens' => 'not-a-map'] + $configuration);
    }

    public function testWorkerSessionRequestsCarryTheHoldersToken(): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);

        foreach ([['POST', '/worker/sessions'], ['POST', '/worker/sessions/s-1/heartbeat'],
            ['DELETE', '/worker/sessions/s-1']] as [$method, $path]) {
            self::assertSame(['worker_id' => 'worker-a', 'registration_token' => self::TOKEN],
                $this->credential($client, $method, $path, ['worker_id' => 'worker-a']), "{$method} {$path}");
        }
        self::assertSame(['worker_id' => 'worker-b'],
            $this->credential($client, 'POST', '/worker/sessions', ['worker_id' => 'worker-b']));
        self::assertArrayNotHasKey('registration_token',
            $this->credential($client, 'DELETE', '/worker/sessions/s-1/heartbeat', ['worker_id' => 'worker-a']));
    }

    public function testTheFleetHeartbeatCarriesTheWorkersOwnToken(): void
    {
        $client = $this->client();
        $client->setLeaseRegistrationToken('worker-a', self::TOKEN);

        self::assertSame(['worker_id' => 'worker-a', 'registration_token' => self::TOKEN],
            $this->credential($client, 'POST', '/worker/heartbeat', ['worker_id' => 'worker-a']));
        self::assertSame(['worker_id' => 'worker-b'],
            $this->credential($client, 'POST', '/worker/heartbeat', ['worker_id' => 'worker-b']));
    }

    private function client(): Client
    {
        return new Client('https://runtime.example');
    }

    /**
     * @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    private function credential(Client $client, string $method, string $path, array $body): array
    {
        $attach = (new \ReflectionMethod(Client::class, 'withLeaseCredential'))->getClosure($client);

        return $attach($method, $path, $body);
    }
}
