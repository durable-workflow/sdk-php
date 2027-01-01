<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker\StickyWorkflowCache;
use PHPUnit\Framework\TestCase;

final class StickyWorkflowCacheTest extends TestCase
{
    public function testEachCacheHasItsOwnHistoriesAndTakesThemAlong(): void
    {
        $first = new StickyWorkflowCache(capacity: 2);
        $second = new StickyWorkflowCache(capacity: 2);
        $before = self::histories();
        foreach (['a', 'b', 'c'] as $run) {
            $first->remember('workflow', $run, 'build', self::history(2));
            $first->rememberContext('workflow', $run, 'build', ['workflow_type' => $run]);
        }
        $second->remember('workflow', 'c', 'build', self::history(3));

        self::assertNull($first->cachedHistory('workflow', 'a', 'build'), 'The capacity is two.');
        self::assertNull($second->cachedHistory('workflow', 'b', 'build'));
        self::assertSame([2, 3], [$first->lastSequence('workflow', 'c', 'build'), $second->lastSequence('workflow', 'c', 'build')]);
        self::assertSame([['workflow_type' => 'c'], null], [$first->context('workflow', 'c', 'build'), $second->context('workflow', 'c', 'build')]);
        self::assertSame($before + 3, self::histories());

        $second->forget('workflow', 'c', 'build');
        self::assertSame($before + 2, self::histories());
        unset($first);
        self::assertSame($before, self::histories());
    }

    /** With 100 runs of 300 events, the collector took 80 ms for each workflow task (#1019). */
    public function testTheCycleCollectorDoesntWalkTheOtherHistories(): void
    {
        $cache = new StickyWorkflowCache();
        $object = new \ArrayObject();
        for ($run = 0; $run < 100; ++$run) {
            $cache->remember('workflow', "run-{$run}", 'build', self::history(200));
            $object["run-{$run}"] = self::history(200);
        }
        $last = 200;
        $inTheCache = self::collectorTime(static function () use ($cache, &$last): void {
            $cache->lastSequence('workflow', 'run-5', 'build');
            $cache->cachedHistory('workflow', 'run-5', 'build');
            $cache->history('workflow', 'run-5', 'build', [], $last, null);
            $cache->rememberContext('workflow', 'run-5', 'build', ['workflow_type' => 'booking']);
            self::assertTrue($cache->appendTail('workflow', 'run-5', 'build', $last, $last + 1, [['sequence' => $last + 1, 'event_type' => 'TimerFired', 'payload' => []]]));
            ++$last;
            $cache->remember('workflow', "new-{$last}", 'build', self::history(2));
        });
        $inAnObject = self::collectorTime(static function () use ($object): void {
            $touched = $object;
            unset($touched);
        });

        self::assertLessThan($inAnObject / 5, $inTheCache);
    }

    /** @param \Closure(): void $between */
    private static function collectorTime(\Closure $between): int
    {
        $times = [];
        for ($round = 0; $round < 20; ++$round) {
            $between();
            $garbage = new \stdClass();
            $garbage->itself = $garbage;
            unset($garbage);
            $start = hrtime(true);
            gc_collect_cycles();
            $times[] = hrtime(true) - $start;
        }

        return min($times);
    }

    private static function histories(): int
    {
        return count((new \ReflectionClass(StickyWorkflowCache::class))->getStaticPropertyValue('histories'));
    }

    /** @return list<array<string, mixed>> */
    private static function history(int $events): array
    {
        $history = [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => ['input' => ['blob' => 'x']]]];
        for ($sequence = 2; $sequence <= $events; ++$sequence) {
            $history[] = ['sequence' => $sequence, 'event_type' => 'ActivityCompleted',
                'payload' => ['sequence' => $sequence, 'activity' => ['id' => "activity-{$sequence}", 'retry' => ['backoff' => [$sequence]]]]];
        }

        return $history;
    }
}
