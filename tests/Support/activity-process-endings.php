<?php

declare(strict_types=1);

/**
 * Runs one activity process that ends with exit() or a fatal error, and prints
 * what PHP still ran in it. A separate script, because PHPUnit registers a
 * shutdown function of its own.
 */

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\CooperativeActivityExecutor;

require dirname(__DIR__, 2).'/vendor/autoload.php';

ini_set('display_errors', '0');
ini_set('log_errors', '0');

final class SharedWithTheWorker
{
    public function __destruct()
    {
        fwrite(STDOUT, "destructor\n");
    }
}

$shared = new SharedWithTheWorker();
$ending = $argv[1];
try {
    (new CooperativeActivityExecutor(new AvroPayloadCodec()))->execute(static function () use ($ending): int {
        register_shutdown_function(static function (): void {
            usleep(20_000); // Longer than the relay needs to notice a closed socket.
            fwrite(STDOUT, "handler shutdown\n");
        });
        if ($ending === 'exit') {
            exit(0);
        }
        ini_set('memory_limit', (string) (memory_get_usage(true) + 8_000_000));
        $filled = [];
        while (true) {
            $filled[] = str_repeat('x', 100_000);
        }
    }, static fn (array $details): mixed => null, static function (): void {
    }, static function (): void {
    });
} catch (Throwable $error) {
    fwrite(STDOUT, $error->getMessage()."\n");
}
fwrite(STDOUT, "worker ends\n");
