<?php

declare(strict_types=1);

namespace DurableWorkflow\Testing;

use PHPUnit\Framework\Assert;

/**
 * Reports a check that held to PHPUnit, if the test runs in PHPUnit or Pest.
 *
 * @internal
 */
final class PassedCheck
{
    public static function count(): void
    {
        if (class_exists(Assert::class, false)) {
            Assert::assertThat(true, Assert::isTrue());
        }
    }
}
