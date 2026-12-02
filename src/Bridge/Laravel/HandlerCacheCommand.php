<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Illuminate\Console\Command;

/** @internal */
final class HandlerCacheCommand extends Command
{
    protected $signature = 'durable-workflow:cache';

    protected $description = 'Cache the discovered Durable Workflow handlers';

    public function handle(HandlerRegistry $registry): int
    {
        $registry->cache();
        $this->components->info('Durable Workflow handler cache refreshed.');

        return self::SUCCESS;
    }
}
