<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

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
        self::assertMatchesRegularExpression($versionPattern, $metadata['supported-server-versions']);
        $baselines = $metadata['supported-server-release-baselines'];
        self::assertIsArray($baselines);
        self::assertNotEmpty($baselines);
        foreach ($baselines as $major => $minimum) {
            self::assertMatchesRegularExpression('/^[1-9][0-9]*$/D', (string) $major);
            self::assertIsString($minimum);
            self::assertMatchesRegularExpression('/^[1-9][0-9]*\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$/D', $minimum);
            self::assertSame((string) $major, explode('.', $minimum)[0]);
        }
        self::assertSame($metadata['supported-server-versions'], $baselines[2]);
        self::assertSame('3.0.0', $baselines[3]);
        self::assertSame('1.20', $metadata['worker-protocol-version']);
        self::assertTrue($metadata['durable-selection']);
        self::assertSame('1.19', $metadata['durable-selection-minimum-worker-protocol-version']);
        self::assertTrue($metadata['message-streams']);
        self::assertSame('1.15', $metadata['message-streams-minimum-worker-protocol-version']);
        self::assertSame($metadata['product-train'], $quickstart['package']['published_version']);
        self::assertSame($metadata['product-train'], $quickstart['package']['composer_requirement']);
        $series = implode('.', array_slice(explode('.', $metadata['product-train']), 0, 2));
        $channel = str_contains($metadata['product-train'], '-') ? '@RC' : '';
        self::assertSame('^'.$series.$channel, $quickstart['package']['onboarding_requirement']);
    }

    /** The quickstart names the Server that CI's connected lanes test, so moving the lanes moves it too. */
    public function testTheQuickstartStartsTheServerThatCiTests(): void
    {
        $workflow = (string) file_get_contents(dirname(__DIR__).'/.github/workflows/ci.yml');
        self::assertSame(3, preg_match_all("/^ +(?:NATIVE|SCOPES|PARITY)_VERSION: '([^']+)'$/m", $workflow, $lanes));
        self::assertCount(1, array_unique($lanes[1]), 'The connected lanes test different Servers.');
        self::assertSame(['server'], array_keys($this->quickstartContract()['runtime_targets']));
        self::assertSame('durableworkflow/server:'.$lanes[1][0], $this->quickstartContract()['runtime_targets']['server']['image']);
    }
}
