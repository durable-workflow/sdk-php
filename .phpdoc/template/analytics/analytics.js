(function () {
  'use strict';

  const TOKEN = '__CLOUDFLARE_WEB_ANALYTICS_TOKEN__';
  const BEACON_URL = 'https://static.cloudflareinsights.com/beacon.min.js';
  const BEACON_SELECTOR = `script[src^="${BEACON_URL}"]`;
  const LOADER_ID = 'durable-workflow-cloudflare-web-analytics';
  const PUBLIC_STATIC_HOSTS = new Set([
    'durable-workflow.com',
    'php.durable-workflow.com',
    'python.durable-workflow.com',
    'rust.durable-workflow.com',
  ]);
  if (
    !/^[a-f0-9]{32}$/.test(TOKEN)
    || !PUBLIC_STATIC_HOSTS.has(window.location.hostname)
    || document.getElementById(LOADER_ID)
    || document.querySelector(BEACON_SELECTOR)
  ) {
    return;
  }

  const loader = document.createElement('script');
  loader.id = LOADER_ID;
  loader.type = 'module';
  loader.src = BEACON_URL;
  loader.dataset.cfBeacon = JSON.stringify({token: TOKEN});
  document.head.appendChild(loader);
}());
