<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker;
use PHPUnit\Framework\TestCase;

final class DependencyBoundaryTest extends TestCase
{
    /** @return array<string, mixed> */
    private function manifest(): array
    {
        return json_decode((string) file_get_contents(dirname(__DIR__).'/composer.json'), true, 512, JSON_THROW_ON_ERROR);
    }

    /** @return array<string, mixed> */
    private function quickstartContract(): array
    {
        return json_decode((string) file_get_contents(dirname(__DIR__).'/docs/quickstart-contract.json'), true, 512, JSON_THROW_ON_ERROR);
    }

    public function testProductionManifestHasNoEmbeddedFrameworkDependencies(): void
    {
        $manifest = $this->manifest();
        $requirements = array_keys($manifest['require']);
        $forbidden = [
            'laravel/',
            'illuminate/',
            'durable-workflow/workflow',
            'durable-workflow/server',
        ];

        $policy = json_decode((string) file_get_contents(dirname(__DIR__).'/resources/dependency-boundary.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($requirements as $requirement) {
            if (str_starts_with($requirement, 'symfony/')) {
                self::assertContains($requirement, $policy['allowed_symfony_packages']);
            }
            foreach ($forbidden as $prefix) {
                self::assertFalse(str_starts_with(strtolower($requirement), $prefix), "Forbidden dependency {$requirement}");
            }
        }
    }

    public function testReleaseMetadataDeclaresExactArtifacts(): void
    {
        $metadata = $this->manifest()['extra']['durable-workflow'];
        $quickstart = $this->quickstartContract();

        $versionPattern = '/^[1-9][0-9]*\.[0-9]+\.[0-9]+(?:-(?:alpha|beta|rc)\.[0-9]+)?$/D';
        self::assertMatchesRegularExpression($versionPattern, $metadata['product-train']);
        self::assertSame((new \ReflectionClassConstant(Worker::class, 'MINIMUM_SERVER_VERSION'))->getValue(), $metadata['minimum-server-version']);
        self::assertSame('1.20', $metadata['worker-protocol-version']);
        self::assertSame($metadata['product-train'], $quickstart['package']['published_version']);
        self::assertSame($metadata['product-train'], $quickstart['package']['composer_requirement']);
        $series = implode('.', array_slice(explode('.', $metadata['product-train']), 0, 2));
        $channel = str_contains($metadata['product-train'], '-') ? '@RC' : '';
        self::assertSame('^'.$series.$channel, $quickstart['package']['onboarding_requirement']);
    }

    /** The quickstart and the random programs name the Server that the live tests use, so moving one moves the others too. */
    public function testTheQuickstartStartsTheServerThatCiTests(): void
    {
        $workflow = (string) file_get_contents(dirname(__DIR__).'/.github/workflows/live-tests.yml');
        self::assertSame(1, preg_match('/^  SERVER_IMAGE: ghcr\.io\/durable-workflow\/server:([^@]+)@sha256:\w+$/m', $workflow, $tested));
        self::assertStringContainsString($tested[0], (string) file_get_contents(dirname(__DIR__).'/.github/workflows/random-programs.yml'));
        self::assertSame(['server'], array_keys($this->quickstartContract()['runtime_targets']));
        self::assertSame('durableworkflow/server:'.$tested[1], $this->quickstartContract()['runtime_targets']['server']['image']);
    }
}
