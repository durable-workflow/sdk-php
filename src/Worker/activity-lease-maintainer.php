<?php

declare(strict_types=1);

// Launched directly by PHP. Credentials and original metadata arrive only over stdin.
if (PHP_SAPI !== 'cli' || !isset($argv[1]) || !is_file($argv[1])) {
    exit(1);
}
require_once $argv[1];
// Systemd and a terminal send these to every process of the worker, which may still finish its activity (sdk-php#831).
// This process ends with its worker.
if (function_exists('pcntl_signal')) {
    foreach ([SIGINT, SIGTERM] as $signal) {
        pcntl_signal($signal, static function (): void {});
    }
}
($argv[2] ?? null) === 'workflow'
    ? DurableWorkflow\Worker\WorkflowLeaseHelper::run()
    : DurableWorkflow\Worker\ActivityLeaseMaintainer::run();
