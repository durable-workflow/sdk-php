import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import Ajv2020 from 'ajv/dist/2020.js';
import {assertPrimaryGuideNavigation} from './check-docs-portal-navigation.mjs';
import {fragmentLinks} from './check-docs-portal-links.mjs';

const projectDirectory = path.resolve(process.env.DOCS_SOURCE_DIRECTORY || path.join(import.meta.dirname, '..'));
if (process.argv[2] && process.argv[2] !== 'build/site') {
  throw new Error('The portal check accepts only the build/site output.');
}
const siteDirectory = path.resolve('build/site');
const composer = JSON.parse(fs.readFileSync(path.join(projectDirectory, 'composer.json'), 'utf8'));
const navigation = JSON.parse(fs.readFileSync(path.join(projectDirectory, 'docs/portal/_data/navigation.json'), 'utf8'));
const quickstartContract = JSON.parse(fs.readFileSync(path.join(projectDirectory, 'docs/quickstart-contract.json'), 'utf8'));
const quickstartSchemaFile = path.basename(new URL(quickstartContract.$schema).pathname);
const quickstartSchema = JSON.parse(fs.readFileSync(path.join(projectDirectory, 'docs', quickstartSchemaFile), 'utf8'));
const laravelAdoptionContract = JSON.parse(
  fs.readFileSync(path.join(projectDirectory, 'docs/laravel-adoption-contract.json'), 'utf8'),
);
const laravelAdoptionSchema = JSON.parse(
  fs.readFileSync(path.join(projectDirectory, 'docs/laravel-adoption-contract.schema.json'), 'utf8'),
);
const release = composer.extra['durable-workflow'];
const sdkVersion = release['product-train'];
const composerCommand = `composer require ${quickstartContract.package.name}:${quickstartContract.package.onboarding_requirement}`;
const sdkSeries = sdkVersion.split('.').slice(0, 2).join('.');
const sdkChannel = sdkVersion.includes('-') ? `${sdkSeries} prerelease` : sdkSeries;
const onboardingRequirement = sdkVersion.includes('-') ? `^${sdkSeries}@RC` : `^${sdkSeries}`;

function filesUnder(directory, extension) {
  return fs.readdirSync(directory, {withFileTypes: true}).flatMap((entry) => {
    const target = path.join(directory, entry.name);
    if (entry.isDirectory()) return filesUnder(target, extension);
    return entry.isFile() && target.endsWith(extension) ? [target] : [];
  });
}

function outputPath(url) {
  const pathname = new URL(url, 'https://php.durable-workflow.com').pathname;
  if (pathname.endsWith('/')) return path.join(siteDirectory, pathname, 'index.html');
  return path.join(siteDirectory, pathname);
}

const navigationItems = assertPrimaryGuideNavigation(navigation);
assert.deepEqual(
  navigation
    .filter(({items}) => items.some(({url}) => url === '/frameworks/laravel/'))
    .map(({label}) => label),
  ['Frameworks'],
  'Laravel adoption must belong to the framework guide sequence.',
);
for (const item of navigationItems) {
  const target = outputPath(item.url);
  assert(fs.existsSync(target), `Navigation target does not exist: ${item.url}`);
  if (item.url !== '/') {
    const html = fs.readFileSync(target, 'utf8');
    assert.equal(
      html.match(/aria-current="page"/g)?.length,
      1,
      `Guide route must render exactly one current-page marker: ${item.url}`,
    );
  }
}
assert(fs.existsSync(path.join(siteDirectory, 'api/index.html')), 'Generated API Reference must live under /api/.');
assert(
  filesUnder(path.join(siteDirectory, 'api'), '.html').length > 2,
  'Generated API Reference must contain useful nested symbol pages.',
);

const htmlFiles = filesUnder(siteDirectory, '.html');
const rejectRetiredService = process.argv.includes('--reject-retired-service');
const retiredService = /(?:cloud|status)\.durable-workflow\.com|durable\s+workflow\s+cloud|managed\s+cloud|cloud\s+namespaces?|server\s+or\s+cloud/i;
const oneIdentity = fs.existsSync(path.join(siteDirectory, 'assets/identity.css'));
// Ids are indexed from the enumerated pages, so fragment checks look up link
// targets without reading a path taken from page content.
const pageIds = new Map(htmlFiles.map((file) => [
  file,
  new Set([...fs.readFileSync(file, 'utf8').matchAll(/\sid="([^"]+)"/g)].map((match) => match[1])),
]));
const elementIds = (file) => pageIds.get(file) ?? new Set();
for (const file of htmlFiles) {
  const html = fs.readFileSync(file, 'utf8');
  const relative = path.relative(siteDirectory, file).replaceAll(path.sep, '/');
  if (rejectRetiredService) {
    assert(!retiredService.test(html), `${relative} references the retired hosted service.`);
  }
  if (oneIdentity) {
    for (const control of ['site-header', 'theme-toggle', 'sdk-switcher', 'site-footer']) {
      assert.equal(html.split(`class="${control}"`).length - 1, 1,
        `${relative} must render one shared identity control: ${control}`);
    }
  }
  if (!relative.startsWith('api/')) {
    assert(
      !/\b\d+\.\d+\.\d+-(?:alpha|beta|rc)\.\d+\b/.test(html),
      `${relative} exposes an exact prerelease instead of channel-level onboarding guidance.`,
    );
  }
  for (const required of [
    '<meta name="description"',
    '<link rel="canonical"',
    '<link rel="icon" href="/assets/favicon.svg"',
    '<meta property="og:title"',
    '<meta property="og:description"',
    '<meta property="og:image"',
    '<meta name="twitter:card"',
  ]) {
    assert(html.includes(required), `${relative} is missing metadata: ${required}`);
  }
  const canonical = html.match(/<link rel="canonical" href="([^"]+)"/)?.[1];
  assert(canonical?.startsWith('https://php.durable-workflow.com/'), `${relative} has an invalid canonical URL.`);
  assert(!canonical.includes('/index.html'), `${relative} exposes index.html in its canonical URL.`);

  if (relative.startsWith('api/')) {
    assert.equal(
      html.match(/<base href="\/api\/">/g)?.length,
      1,
      `${relative} must resolve generated references from the deployed /api/ mount.`,
    );

    for (const match of html.matchAll(/(?:href|src)="([^"]*)"/g)) {
      const reference = match[1];
      assert(
        reference === '' || /^(?:[a-z][a-z0-9+.-]*:|\/|#|\?)/i.test(reference),
        `${relative} contains an unrooted local API reference: ${reference}`,
      );
    }
  }

  for (const href of html.matchAll(/href="(\/[^"]*)"/g)) {
    const url = href[1];
    if (url.startsWith('//')) continue;
    const target = outputPath(url.split('#')[0].split('?')[0]);
    assert(fs.existsSync(target), `${relative} links to a missing local target: ${url}`);
  }

  if (!relative.startsWith('api/')) {
    for (const link of fragmentLinks(html, relative)) {
      assert(
        elementIds(outputPath(link.url)).has(link.fragment),
        `${relative} links to a missing fragment: ${link.href}`,
      );
    }
  }
}

const workflowsActivities = path.join(siteDirectory, 'build/workflows-activities/index.html');
assert(
  elementIds(workflowsActivities).has('durations'),
  'Guide headings must render GitHub-style ids; /build/workflows-activities/#durations is linked from durable-workflow.com.',
);

const graphDirectory = path.join(siteDirectory, 'api/graphs');
const graphPages = fs.existsSync(graphDirectory) ? filesUnder(graphDirectory, '.html') : [];
for (const file of graphPages) {
  const html = fs.readFileSync(file, 'utf8');
  const relative = path.relative(siteDirectory, file).replaceAll(path.sep, '/');
  const graphAssets = [...html.matchAll(/src="(\/api\/graphs\/[^"?#]+\.svg)(?:[?#][^"]*)?"/g)]
    .map((match) => match[1]);
  assert(graphAssets.length > 0, `${relative} does not reference a generated SVG graph.`);
  for (const asset of graphAssets) {
    assert(fs.existsSync(outputPath(asset)), `${relative} references a missing generated graph: ${asset}`);
  }
}

for (const relative of ['api/packages/Application.html', 'api/reports/deprecated.html']) {
  const file = path.join(siteDirectory, relative);
  assert(fs.existsSync(file), `Nested API regression page does not exist: ${relative}`);
  const html = fs.readFileSync(file, 'utf8');
  const localTargets = [...html.matchAll(/(?:href|src)="([^"]*)"/g)].flatMap((match) => {
    const url = new URL(match[1], `https://php.durable-workflow.com/${relative}`);
    return url.origin === 'https://php.durable-workflow.com' ? [url] : [];
  });
  assert(localTargets.length > 0, `${relative} has no local API references to validate.`);
  for (const url of localTargets) {
    assert(
      fs.existsSync(outputPath(url)),
      `${relative} resolves a missing deployed reference: ${url.pathname}${url.hash}`,
    );
  }
}

const home = fs.readFileSync(path.join(siteDirectory, 'index.html'), 'utf8');
const quickstart = fs.readFileSync(path.join(siteDirectory, 'getting-started/first-workflow/index.html'), 'utf8');
const laravel = fs.readFileSync(path.join(siteDirectory, 'frameworks/laravel/index.html'), 'utf8');
const symfony = fs.readFileSync(path.join(siteDirectory, 'frameworks/symfony/index.html'), 'utf8');
const deployment = fs.readFileSync(path.join(siteDirectory, 'operate/deployment/index.html'), 'utf8');
const deployedQuickstartContract = JSON.parse(fs.readFileSync(path.join(siteDirectory, 'quickstart-contract.json'), 'utf8'));
const deployedQuickstartSchema = JSON.parse(fs.readFileSync(path.join(siteDirectory, quickstartSchemaFile), 'utf8'));
const deployedLaravelAdoptionContract = JSON.parse(
  fs.readFileSync(path.join(siteDirectory, 'laravel-adoption-contract.json'), 'utf8'),
);
const deployedLaravelAdoptionSchema = JSON.parse(
  fs.readFileSync(path.join(siteDirectory, 'laravel-adoption-contract.schema.json'), 'utf8'),
);
assert.deepEqual(deployedQuickstartContract, quickstartContract, 'Deployed quickstart contract must match its release-owned source.');
assert.deepEqual(deployedQuickstartSchema, quickstartSchema, 'Deployed quickstart schema must match its release-owned source.');
assert.deepEqual(
  deployedLaravelAdoptionContract,
  laravelAdoptionContract,
  'Deployed Laravel adoption contract must match its package-owned source.',
);
assert.deepEqual(
  deployedLaravelAdoptionSchema,
  laravelAdoptionSchema,
  'Deployed Laravel adoption schema must match its package-owned source.',
);
const adoptionValidator = new Ajv2020({allErrors: true});
const validateLaravelAdoption = adoptionValidator.compile(laravelAdoptionSchema);
assert(
  validateLaravelAdoption(laravelAdoptionContract),
  adoptionValidator.errorsText(validateLaravelAdoption.errors),
);
assert.equal(
  laravelAdoptionContract.modes.service_v2.channel,
  quickstartContract.package.onboarding_requirement,
  'Laravel adoption must publish the same SDK channel as the quickstart onboarding requirement.',
);
assert.equal(
  laravelAdoptionContract.framework.constraint,
  release.frameworks.laravel,
  'Laravel adoption and Composer framework compatibility must stay aligned.',
);
assert(home.includes(`PHP SDK ${sdkChannel}`), 'Home release badge must identify the SDK release channel.');
assert(
  home.includes('<a class="button primary" href="/getting-started/first-workflow/">')
    || home.includes('<a class="button primary" href="/frameworks/laravel/">'),
  'Home must keep a primary entry to the first workflow or Laravel guide.',
);
assert([2, 3].includes(quickstartContract.schema_version), 'Quickstart contract must use a known schema version.');
assert.equal(quickstartContract.$schema, quickstartSchema.$id, 'Quickstart contract must identify its deployed schema.');
assert.equal(quickstartContract.package.name, composer.name, 'Quickstart package must match Composer metadata.');
assert.equal(quickstartContract.package.published_version, sdkVersion, 'Quickstart version must match Composer metadata.');
assert.equal(quickstartContract.package.onboarding_requirement, onboardingRequirement);
assert.equal(
  quickstartContract.integrations.embedded_laravel,
  'https://php.durable-workflow.com/frameworks/laravel/',
  'Embedded Laravel adopters must enter through the ownership-first guide.',
);
assert.match(
  quickstartContract.runtime_targets.server.image,
  /^durableworkflow\/server:[1-9]\d*\.\d+\.\d+$/,
  'Quickstart Server image must name an exact release.',
);
assert.equal(quickstartContract.reference_resolution.version, 1, 'Quickstart references must use declared resolution semantics.');
const provenance = quickstartContract.qualification_provenance;
const qualificationBase = quickstartContract.reference_resolution.bases[provenance.subject_base];
assert.deepEqual(
  qualificationBase,
  {kind: 'composer_package', package_pointer: '/package'},
  'Quickstart qualification must resolve the immutable Composer package.',
);
assert.equal(provenance.evidence.kind, 'github_actions_workflow');
assert.match(provenance.evidence.api_url, /^https:\/\/api\.github\.com\/repos\/durable-workflow\/sdk-php\/actions\/workflows\//);
assert.match(provenance.evidence.web_url, /^https:\/\/github\.com\/durable-workflow\/sdk-php\/actions\/workflows\//);
assert.deepEqual(
  provenance.evidence.version_input,
  {name: 'sdk_version', value_pointer: '/package/published_version'},
  'Quickstart qualification must bind its workflow input to the published SDK version.',
);
assert(quickstart.includes(composerCommand), 'First-workflow install command must be rendered from the quickstart contract.');
assert(
  // Pages published up to 3.68.0 read the image from the contract with a command.
  quickstart.includes(quickstartContract.runtime_targets.server.image) || quickstart.includes('/quickstart-contract.json'),
  'First workflow must start the Server image of the quickstart contract.',
);
const continuationUrls = (html) => {
  const continuation = html.match(/<nav class="next-links"[^>]*>([\s\S]*?)<\/nav>/)?.[1] ?? '';
  return [...continuation.matchAll(/<a href="([^"]+)"/g)].map((match) => match[1]);
};
assert.deepEqual(
  continuationUrls(quickstart),
  ['/getting-started/client-setup/'],
  'The plain PHP first-workflow path must continue to client setup.',
);
assert.deepEqual(
  continuationUrls(laravel),
  ['/build/testing/', '/frameworks/symfony/'],
  'Laravel adoption must sit between testing and Symfony.',
);
assert.deepEqual(
  continuationUrls(symfony),
  ['/frameworks/laravel/', '/operate/deployment/'],
  'Symfony must continue the framework path into deployment.',
);
for (const [name, html] of [['first workflow', quickstart], ['deployment', deployment]]) {
  assert(
    !/&amp;(?:quot|#39|#92);/.test(html),
    `${name} must not double-escape its machine-derived Server image command.`,
  );
}

for (const reference of Object.values(quickstartContract.sources)) {
  assert.equal(reference.kind, 'composer_package_path', 'Quickstart source must be a Composer package path.');
  assert.equal(reference.base, provenance.subject_base, 'Quickstart source must use the qualified package base.');
  const sourcePath = reference.path;
  const source = path.join(projectDirectory, sourcePath);
  assert(fs.existsSync(source), `Quickstart source does not exist: ${sourcePath}`);
  assert(
    quickstart.includes(`data-quickstart-source="${sourcePath}"`),
    `First workflow does not render package-owned source: ${sourcePath}`,
  );
  execFileSync('php', ['-l', source], {stdio: 'pipe'});
}

// Older sources name another picture, so check the one that the start page names.
const socialCardName = fs.readFileSync(path.join(siteDirectory, 'index.html'), 'utf8')
  .match(/<meta property="og:image" content="https:\/\/php\.durable-workflow\.com\/(assets\/[a-z-]+\.png)"/)?.[1];
assert(socialCardName, 'The start page must name a share picture in assets/.');
const socialCard = fs.readFileSync(path.join(siteDirectory, socialCardName));
assert(socialCard.subarray(0, 8).equals(Buffer.from([137, 80, 78, 71, 13, 10, 26, 10])), 'Social share image must be a valid PNG.');
assert.equal(socialCard.readUInt32BE(16), 1200, 'Social share image must be 1200 pixels wide.');
assert.equal(socialCard.readUInt32BE(20), 630, 'Social share image must be 630 pixels high.');
assert(fs.statSync(path.join(siteDirectory, 'assets/favicon.svg')).size > 100, 'Favicon must be a non-empty image.');

for (const source of filesUnder(path.join(projectDirectory, 'docs/portal'), '.md')) {
  const markdown = fs.readFileSync(source, 'utf8');
  assert(
    !/\b2\.0\.0-(?:alpha|beta|rc)\.\d+\b/.test(markdown),
    `${path.relative(projectDirectory, source)} hard-codes a release candidate instead of using release metadata.`,
  );
}

// A durable-workflow/sdk version written into prose or a command: `sdk:^3.9`,
// `sdk "^3.8"`, `sdk:>=2.0`, `sdk:v2.5.4`, `"durable-workflow/sdk": "^2.0"`.
// Render the requirement from release metadata, or omit it. `dev-main` and
// wildcards are not versions and stay allowed. The text after each package
// name is tested with an anchored pattern whose parts never overlap, so it
// runs in linear time.
const CONSTRAINT_AFTER_SDK_NAME = /^[ \t"':=]+(?:[~^v<>!]{1,2}=?[ \t]*)?\d/;
function hardCodesSdkConstraint(text) {
  return text.split('durable-workflow/sdk').slice(1).some((rest) => CONSTRAINT_AFTER_SDK_NAME.test(rest));
}
for (const sample of [
  "composer require 'durable-workflow/sdk:^2.0'",
  'composer require durable-workflow/sdk "^3.8"',
  'durable-workflow/sdk:>=2.0',
  'durable-workflow/sdk:v2.5.4',
  '"durable-workflow/sdk": "^2.0"',
  'durable-workflow/sdk 3.9.0',
  'durable-workflow/sdk=3.9.0',
  'durable-workflow/sdk = "^3.9"',
  'durable-workflow/sdk:<=3.9',
]) {
  assert(hardCodesSdkConstraint(sample), `The SDK constraint check must reject: ${sample}`);
}
for (const sample of [
  'composer require durable-workflow/sdk:dev-main',
  'composer require durable-workflow/sdk',
  'durable-workflow/sdk:*',
  'durable-workflow/sdk=dev-main',
  'durable-workflow/sdk-php 3.9.0',
  'composer require durable-workflow/sdk\n\n1. Start the worker',
]) {
  assert(!hardCodesSdkConstraint(sample), `The SDK constraint check must allow: ${sample}`);
}

for (const source of [
  path.join(projectDirectory, 'README.md'),
  ...filesUnder(path.join(projectDirectory, 'docs'), '.md'),
]) {
  const markdown = fs.readFileSync(source, 'utf8');
  assert(
    !hardCodesSdkConstraint(markdown),
    `${path.relative(projectDirectory, source)} hard-codes an SDK version constraint; render it from release metadata or omit it.`,
  );
}

console.log(`Validated ${htmlFiles.length} pages, ${navigationItems.length} guide destinations, contract-derived commands and examples, metadata, and links.`);
