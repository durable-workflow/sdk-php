---
layout: layout.njk
layoutType: home
title: Durable workflows in PHP
description: Write a process with many steps as ordinary PHP code. After a crash or a deploy, it carries on where it stopped. For plain PHP, Laravel and Symfony.
---
<section class="hero">
  <div class="hero-grid">
    <div>
      <div class="release-kicker">{{ release.sdkChannelLabel }} · PHP {{ release.phpVersion }} or newer</div>
      <h1>Durable workflows in PHP.</h1>
      <p class="hero-copy">Write a process with many steps as ordinary PHP. After a crash, a deploy or a three-day wait, it carries on where it stopped.</p>
      <div class="hero-actions">
        <a class="button primary" href="/getting-started/first-workflow/">Run your first workflow <span aria-hidden="true">→</span></a>
        <a class="button secondary" href="/api/">API reference</a>
      </div>
    </div>
    <div class="hero-example">
      {% homepageExample "order.php" %}
      <div class="code-stage"><div class="code-stage__bar"><span>Install</span><button class="copy-button" type="button">Copy</button></div><pre><code>{{ release.composerCommand }}</code></pre></div>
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
