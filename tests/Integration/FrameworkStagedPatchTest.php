<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** An application in Laravel or Symfony lists its staged patches in its configuration (.github#989). */
final class FrameworkStagedPatchTest extends TestCase
{
    private string $url;
    private string $token;
    private string $id;
    private string $log;
    private string $autoload;

    /** @var resource|null */
    private $worker = null;

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        $autoload = getenv('DURABLE_WORKFLOW_FRAMEWORKS_AUTOLOAD');
        if (!is_string($url) || !is_string($autoload)) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and DURABLE_WORKFLOW_FRAMEWORKS_AUTOLOAD.');
        }
        $this->url = $url;
        $this->autoload = $autoload;
        $this->token = getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-token';
        $this->id = 'framework-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'framework');
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if (isset($this->log)) {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string}> */
    public static function frameworks(): iterable
    {
        yield 'Laravel' => ['laravel'];
        yield 'Symfony' => ['symfony'];
    }

    #[DataProvider('frameworks')]
    public function testTheSettingListsThePatch(string $framework): void
    {
        self::assertSame(200, $this->change(''), 'The Server staged the patch.');
        $client = new Client($this->url, controlToken: $this->token);

        $this->startWorker($framework, null);
        $run = $client->startWorkflow('staged.framework', $this->id, $this->id);
        $this->until(fn (): bool => str_contains($this->log(), 'The patch "framework-rate" is staged on the task queue'));
        $this->stopWorker();
        self::assertContains($client->describeWorkflow($this->id)->status, ['pending', 'running', 'waiting']);

        $this->startWorker($framework, ['framework-rate']);
        self::assertFalse($run->result(30), 'The patch is staged and not active.');
        self::assertSame(200, $this->change('/activate'));
        self::assertTrue($client->startWorkflow('staged.framework', "{$this->id}-2", $this->id)->result(30), 'The patch is active.');
    }

    private function change(string $action): int
    {
        file_get_contents("{$this->url}/api/task-queues/{$this->id}/staged-workflow-patches{$action}", context: stream_context_create(['http' => [
            'method' => 'POST', 'ignore_errors' => true, 'content' => json_encode(['change_id' => 'framework-rate']),
            'header' => ['Content-Type: application/json', "Authorization: Bearer {$this->token}",
                'X-Namespace: default', 'X-Durable-Workflow-Control-Plane-Version: 2'],
        ]]));

        return (int) explode(' ', $http_response_header[0])[1];
    }

    /** @param list<string>|null $patches the setting, or null for an application without it */
    private function startWorker(string $framework, ?array $patches): void
    {
        file_put_contents($this->log, '');
        $worker = proc_open([PHP_BINARY, dirname(__DIR__).'/Support/framework-worker.php', $this->autoload, $framework, $this->url,
            $this->token, $this->id, json_encode($patches, JSON_THROW_ON_ERROR)],
            [['file', '/dev/null', 'r'], ['file', $this->log, 'a'], ['file', $this->log, 'a']], $pipes);
        self::assertIsResource($worker);
        $this->worker = $worker;
        $this->until(fn (): bool => str_contains($this->log(), 'worker.registered'));
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            proc_terminate($this->worker);
            $this->until(fn (): bool => !proc_get_status($this->worker)['running']);
            proc_close($this->worker);
            $this->worker = null;
        }
    }

    private function log(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function until(callable $holds): void
    {
        $deadline = microtime(true) + 30;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in 30 seconds.\n".$this->log());
            usleep(200_000);
        }
    }
}
