<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Symfony;

use DurableWorkflow\Bridge\FrameworkRuntimeException;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Bridge\WorkerRunLimits;
use DurableWorkflow\ConsoleLogger;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Formatter\OutputFormatter;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\ConsoleOutputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Throwable;

/** Runs a supervised service-mode worker from Symfony Console. */
final class WorkerCommand extends Command
{
    public function __construct(private readonly WorkerFactory $workers)
    {
        parent::__construct('durable-workflow:worker');
    }

    protected function configure(): void
    {
        $this
            ->setDescription('Run the Durable Workflow service-mode worker')
            ->addOption('queue', null, InputOption::VALUE_REQUIRED, 'Override the configured task queue')
            ->addOption('poll-timeout', null, InputOption::VALUE_REQUIRED, 'Long-poll timeout in seconds (0-60)');
        foreach (WorkerRunLimits::OPTIONS as $name => $description) {
            $this->addOption($name, null, InputOption::VALUE_REQUIRED, $description);
        }
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        try {
            ServiceConfiguration::assertWorkerExtensions();
            $queue = $input->getOption('queue');
            $limits = WorkerRunLimits::fromOptions($input->getOption(...));
            $worker = $this->workers->make(is_string($queue) && $queue !== '' ? $queue : null);
            $contracts = $worker->contracts();
            $output->writeln(sprintf(
                '<info>Starting Durable Workflow worker on task queue %s. Workflows [%s]. Activities [%s].</info>',
                OutputFormatter::escape($worker->taskQueue),
                OutputFormatter::escape(implode(', ', $contracts['workflows'])),
                OutputFormatter::escape(implode(', ', $contracts['activities'])),
            ));
            $errors = $output instanceof ConsoleOutputInterface ? $output->getErrorOutput() : $output;
            $console = new ConsoleLogger(static function (string $line) use ($errors): void {
                $errors->writeln(OutputFormatter::escape($line));
            });
            $worker->showMessagesOn(static function (string $event, array $context, string $level) use ($console): void {
                $console->log($level, $event, $context);
            });
            $worker->run($this->pollTimeout($input->getOption('poll-timeout')), ...$limits);

            return self::SUCCESS;
        } catch (FrameworkRuntimeException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw FrameworkRuntimeException::fromThrowable($exception);
        }
    }

    private function pollTimeout(mixed $value): int
    {
        if ($value === null || $value === '') {
            return $this->workers->pollTimeoutSeconds();
        }
        if (!is_string($value) || !ctype_digit($value) || (int) $value > 60) {
            throw new \InvalidArgumentException('The --poll-timeout option must be an integer between 0 and 60.');
        }

        return (int) $value;
    }
}
