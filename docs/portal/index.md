---
layout: layout.njk
layoutType: home
title: PHP workflows that keep going
description: Build, test, deploy, and operate durable PHP workflows with first-party paths for plain PHP, Laravel, Symfony, and self-hosted Server.
---
<section class="hero">
  <div class="hero-grid">
    <div>
      <div class="release-kicker">{{ release.sdkChannelLabel }}</div>
      <h1>Work that keeps going. <em>Even when PHP stops.</em></h1>
      <p class="hero-copy">Run durable PHP workflows and activities against the standalone Durable Workflow Server, in plain PHP or inside a Laravel application.</p>
      <div class="hero-actions">
        <a class="button primary" href="/getting-started/first-workflow/">First workflow <span aria-hidden="true">→</span></a>
        <a class="button secondary" href="/frameworks/laravel/">Laravel integration</a>
      </div>
    </div>
    <div>
      <div class="code-stage hero-terminal" aria-label="Quickstart commands">
        <div class="code-stage__bar"><span>first-workflow</span><button class="copy-button" type="button">Copy</button></div>
        <pre><code>{{ release.composerCommand }}
env -u DURABLE_WORKFLOW_CLIENT_TOKEN \
  php worker.php &amp;
env -u DURABLE_WORKFLOW_WORKER_TOKEN \
  php client.php</code></pre>
      </div>
      <p class="terminal-note">After <a href="/getting-started/first-workflow/">configuring the runtime and saving the example files</a>.</p>
    </div>
  </div>
</section>

<section class="home-section" id="choose-php-path">
  <div class="section-heading">
    <h2>Start where your PHP already lives</h2>
    <p>The durable model is shared. The bootstrap, container, and operating experience stay idiomatic to your stack.</p>
  </div>
  <div class="path-grid">
    <a class="path-card" href="/frameworks/laravel/">
      <span class="number">01 · LARAVEL</span>
      <h3>Use the PHP SDK in Laravel</h3>
      <p>Run durable workflows and workers from your Laravel application against the standalone Server without giving up its container, configuration, commands, or tests.</p>
      <span class="arrow">Laravel guide →</span>
    </a>
    <a class="path-card" href="/getting-started/first-workflow/">
      <span class="number">02 · PLAIN PHP</span>
      <h3>Client + remote worker</h3>
      <p>Use the framework-neutral SDK in a script, service, or existing application.</p>
      <span class="arrow">Plain PHP guide →</span>
    </a>
    <a class="path-card" href="/frameworks/symfony/">
      <span class="number">03 · SYMFONY</span>
      <h3>Container-managed worker</h3>
      <p>Configure the first-party SDK as services and run a Console command under your supervisor.</p>
      <span class="arrow">Symfony guide →</span>
    </a>
  </div>
</section>

<section class="home-section" id="choose-runtime">
  <div class="section-heading">
    <h2>Self-hosted Server</h2>
    <p>Connect your PHP workers to the standalone Durable Workflow Server with your own database and credentials.</p>
  </div>
  <div class="deployment-grid">
    <a class="deployment-card" href="/operate/deployment/#self-hosted-server">
      <span class="tag">Your infrastructure · no account</span>
      <h3>Self-hosted Server</h3>
      <p>Run the published Server image with your database, auth policy, and operational controls.</p>
      <span class="arrow">Run Server →</span>
    </a>
  </div>
</section>
