<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** A payload could not be protected or opened at its authoritative boundary. */
final class PayloadProtectionException extends DurableWorkflowException
{
}
