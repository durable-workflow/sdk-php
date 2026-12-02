<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Illuminate\Console\Command;

/** @internal */
final class HandlerClearCommand extends Command
{
    protected $signature = 'durable-workflow:clear';

    protected $description = 'Clear the Durable Workflow handler cache';

    public function handle(HandlerRegistry $registry): int
    {
        $registry->clear();
        $this->components->info('Durable Workflow handler cache cleared.');

        return self::SUCCESS;
    }
}
