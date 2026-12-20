<?php

declare(strict_types=1);

namespace DurableWorkflow;

use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Transport\RuntimePayloads;
use InvalidArgumentException;

/** Persisted wire intent for a protected control-plane command. Contains no keys. */
final class PreparedPayloadCommand
{
    private const SCHEMA = 'durable-workflow.php.prepared-payload-command.v1';
    private const FIELDS = [
        'schema', 'operation', 'namespace', 'workflow_id', 'run_id', 'name',
        'request_id', 'input', 'wait_for', 'wait_timeout_seconds',
    ];
    private const START_FIELDS = [
        'workflow_type', 'task_queue', 'duplicate_policy', 'closed_run_policy', 'execution_timeout_seconds',
        'run_timeout_seconds', 'memo', 'search_attributes', 'business_key', 'priority', 'fairness_key', 'fairness_weight',
        'timeout_cleanup_seconds',
    ];

    /** @param array<string, mixed> $record */
    private function __construct(private readonly array $record)
    {
    }

    /** @param array<string, mixed> $record */
    public static function fromArray(array $record): self
    {
        $operation = $record['operation'] ?? null;
        $atomic = $operation === 'signal-with-start';
        $fields = $atomic ? [...self::FIELDS, 'start', 'signal_input'] : self::FIELDS;
        if (count($record) !== count($fields) || array_diff($fields, array_keys($record)) !== []
            || $record['schema'] !== self::SCHEMA || ! in_array($operation, ['signal', 'update', 'signal-with-start'], true)) {
            throw new InvalidArgumentException('Invalid prepared payload command.');
        }
        foreach (['namespace', 'workflow_id', 'name', 'request_id'] as $field) {
            if (! is_string($record[$field]) || trim($record[$field]) === '') {
                throw new InvalidArgumentException('Invalid prepared payload command identity.');
            }
        }
        if ($record['run_id'] !== null && (! is_string($record['run_id']) || trim($record['run_id']) === '')) {
            throw new InvalidArgumentException('Invalid prepared payload command run ID.');
        }
        if ($operation !== 'update'
            ? ($record['wait_for'] !== null || $record['wait_timeout_seconds'] !== null)
            : (! in_array($record['wait_for'], ['accepted', 'completed'], true)
                || ($record['wait_timeout_seconds'] !== null && ! is_int($record['wait_timeout_seconds'])))
        ) {
            throw new InvalidArgumentException('Invalid prepared payload command wait options.');
        }
        $context = new PayloadProtectionContext($record['namespace'], $atomic ? 'workflow_input' : $operation.'_input');
        $record['namespace'] = $context->namespace;
        self::validateInput($record['input']);
        if ($atomic) {
            $start = $record['start'];
            if ($record['run_id'] !== null || !is_array($start)
                || array_diff(array_keys($start), self::START_FIELDS) !== []
                || !is_string($start['workflow_type'] ?? null) || trim($start['workflow_type']) === ''
                || !is_string($start['task_queue'] ?? null) || trim($start['task_queue']) === '') {
                throw new InvalidArgumentException('Invalid prepared signal-with-start metadata.');
            }
            self::validateInput($record['signal_input']);
        }

        return new self($record);
    }

    private static function validateInput(mixed $input): void
    {
        if (! is_array($input) || count($input) !== 2 || ($input['codec'] ?? null) !== 'avro') {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        if (is_string($input['blob'] ?? null)) {
            PayloadProtection::assertFrame($input['blob']);
        } else {
            RuntimePayloads::validateReference($input['external_payload'] ?? null);
        }
    }

    /**
     * @internal
     * @param array<string, mixed> $intent
     */
    public static function prepared(array $intent): self
    {
        return self::fromArray(['schema' => self::SCHEMA] + $intent);
    }

    /** @return array<string, mixed> */
    public function toArray(): array
    {
        return $this->record;
    }
}
