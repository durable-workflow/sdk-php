<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\Laravel\UnregisteredHandlerFinder;
use PHPUnit\Framework\TestCase;

final class LaravelUnregisteredHandlerTest extends TestCase
{
    public function testFindsOnlyUnregisteredAttributedClassesWithoutCreatingThem(): void
    {
        $directory = sys_get_temp_dir().'/dw-handler-warning-'.bin2hex(random_bytes(8));
        mkdir($directory.'/Handlers', recursive: true);
        $files = [];
        foreach (['WarningWorkflow', 'WarningActivity', 'WarningOrdinaryClass'] as $name) {
            $file = $directory.'/Handlers/'.$name.'.php';
            touch($file);
            $files[] = $file;
        }

        try {
            self::assertSame(
                [Handlers\WarningWorkflow::class],
                UnregisteredHandlerFinder::find($directory, __NAMESPACE__, ['Handlers', '.', 'Missing'], [
                    Handlers\WarningActivity::class,
                ]),
            );
            self::assertSame([], UnregisteredHandlerFinder::find($directory, __NAMESPACE__, [], []));
        } finally {
            foreach ($files as $file) {
                unlink($file);
            }
            rmdir($directory.'/Handlers');
            rmdir($directory);
        }
    }
}

namespace DurableWorkflow\Tests\Handlers;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

final class WarningWorkflow
{
    public function __construct()
    {
        throw new RuntimeException('The warning scanner must never instantiate this class.');
    }

    #[Workflow('warning.workflow')]
    public function run(WorkflowContext $context): void {}
}

final class WarningActivity
{
    #[Activity('warning.activity')]
    public function run(ActivityContext $context): void {}
}

final class WarningOrdinaryClass {}
