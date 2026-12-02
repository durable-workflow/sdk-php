<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

/** @internal Laravel delivery operations used by the stateless signal route. */
interface SignalUrlRuntime
{
    public function signalUrlsSupported(): bool;

    public function deliverSignedSignal(SignedSignal $signal): void;
}
