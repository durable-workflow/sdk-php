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

    /** @param array<string, mixed> $record */
    private function __construct(private readonly array $record)
    {
    }

    /** @param array<string, mixed> $record */
    public static function fromArray(array $record): self
    {
        if (count($record) !== count(self::FIELDS) || array_diff(self::FIELDS, array_keys($record)) !== []
            || $record['schema'] !== self::SCHEMA || ! in_array($record['operation'], ['signal', 'update'], true)) {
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
        if ($record['operation'] === 'signal'
            ? ($record['wait_for'] !== null || $record['wait_timeout_seconds'] !== null)
            : (! in_array($record['wait_for'], ['accepted', 'completed'], true)
                || ($record['wait_timeout_seconds'] !== null && ! is_int($record['wait_timeout_seconds'])))
        ) {
            throw new InvalidArgumentException('Invalid prepared payload command wait options.');
        }
        $context = new PayloadProtectionContext($record['namespace'], $record['operation'].'_input');
        $record['namespace'] = $context->namespace;

        $input = $record['input'];
        if (! is_array($input) || count($input) !== 2 || ($input['codec'] ?? null) !== 'avro') {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        if (is_string($input['blob'] ?? null)) {
            PayloadProtection::assertFrame($input['blob']);
        } else {
            RuntimePayloads::validateReference($input['external_payload'] ?? null);
        }

        return new self($record);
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
