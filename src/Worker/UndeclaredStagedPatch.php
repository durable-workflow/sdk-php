<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;
use Throwable;

/**
 * @internal The workflow asks for a patch that is staged on the task queue, and the worker doesn't list it (.github#989).
 *
 * The task fails, and the run waits. The Server takes no decision about such a patch from any worker, and the patch
 * can't be activated while this worker runs.
 */
final class UndeclaredStagedPatch extends WorkflowClaimAborted
{
    /** The Server judges a report without a reason by its text, and a change ID can be any text. */
    public readonly string $reason;

    /**
     * @param non-empty-list<string> $changeIds more than one if the Server refused them together
     * @param bool $patched whether the workflow asked with patched(), and not with getVersion()
     */
    public function __construct(array $changeIds, bool $patched = true, ?Throwable $previous = null)
    {
        $this->reason = 'staged_patch_undeclared';
        $names = implode(', ', array_map(static fn (string $id): string => "\"{$id}\"", $changeIds));
        $one = count($changeIds) === 1;
        parent::__construct(($one ? "The patch {$names}" : "One of the patches {$names}")
            ." is staged on the task queue, and the worker's supportedPatchIds doesn't list it. "
            .($patched ? '' : 'Ask for it with patched() instead of getVersion(). ')
            .'Add '.($one ? $names : 'the staged one').' to supportedPatchIds and deploy the worker again. The run waits, and goes on then.',
            previous: $previous);
    }

    /**
     * What a refusal of these commands means. A worker without supportedPatchIds, and a run without patch states, learn
     * only from the Server that a patch is staged.
     *
     * @param list<array<string, mixed>> $commands
     * @param list<string>|null $supportedPatchIds
     */
    public static function behind(Throwable $error, array $commands, ?array $supportedPatchIds): ?self
    {
        if (!$error instanceof ServerException || $error->reason !== 'staged_workflow_patch_unready') {
            return null;
        }
        $ids = [];
        $patched = true;
        foreach ($commands as $command) {
            $id = $command['change_id'] ?? null;
            if (($command['type'] ?? null) === 'record_version_marker' && is_string($id) && !in_array($id, $supportedPatchIds ?? [], true)) {
                $ids[] = $id;
                $patched = $patched && ($command['min_supported'] ?? null) === -1 && ($command['max_supported'] ?? null) === 1;
            }
        }

        return $ids === [] ? null : new self($ids, $patched, $error);
    }
}
