// Browser check of the web UI (RGO-42, run in RGO-43). Plain Node script on Playwright's
// library API; see README.md for how to run it.
//
// Environment:
//   BASE_URL   Reaper's app URL, e.g. http://host.docker.internal:18180
//   MODE       "go" (features hidden) or "java" (every feature visible, /reaper/features 404)
//   USERNAME, PASSWORD  credentials when access control is on (empty: auth off)
//   CLUSTER    the registered cluster to look at (default testcluster)
//   LIST_TEXT  text the repair run and schedule lists must show (default reaper_test, the keyspace)
//   SHOTS      directory for the screenshots (default ./screenshots)
const { chromium } = require('playwright');
const fs = require('fs');
const path = require('path');

const BASE = (process.env.BASE_URL || 'http://host.docker.internal:18180').replace(/\/$/, '');
const MODE = process.env.MODE || 'go';
const USERNAME = process.env.USERNAME || '';
const PASSWORD = process.env.PASSWORD || '';
const CLUSTER = process.env.CLUSTER || 'testcluster';
const LIST_TEXT = process.env.LIST_TEXT || 'reaper_test';
const SHOTS = process.env.SHOTS || path.join(__dirname, 'screenshots');

// Requests the Go UI must never make: the dropped features.
const FORBIDDEN = [/\/snapshot\//, /\/diag_event\//, /\/node\/(tpstats|dropped|clientRequestLatencies|compactions)\//];

const results = [];
function check(name, ok, detail) {
  results.push({ name, ok, detail: detail || '' });
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${detail ? ': ' + detail : ''}`);
}

async function main() {
  fs.mkdirSync(SHOTS, { recursive: true });
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  const responses = [];
  page.on('response', r => responses.push({ url: r.url(), status: r.status() }));
  const consoleErrors = [];
  page.on('pageerror', e => consoleErrors.push(String(e)));
  const shot = async name => {
    const file = path.join(SHOTS, `${MODE}-${name}.png`);
    await page.screenshot({ path: file, fullPage: true });
    console.log(`screenshot ${file}`);
  };

  // /webui and /webui/ both serve the UI.
  for (const p of ['/webui', '/webui/']) {
    const r = await page.request.get(BASE + p, { maxRedirects: 0 });
    const loc = r.headers()['location'] || '';
    const redirectsToLogin = r.status() >= 300 && r.status() < 400 && loc.endsWith('/webui/login.html');
    check(`GET ${p} serves the UI${USERNAME ? ' or redirects to login' : ''}`,
      r.status() === 200 || (USERNAME !== '' && redirectsToLogin), `status ${r.status()} ${loc}`);
  }

  if (USERNAME) {
    await page.goto(BASE + '/webui/');
    await page.waitForLoadState('networkidle');
    check('unauthenticated /webui/ redirects to login', page.url().endsWith('/webui/login.html'), page.url());
    await shot('login');
    await page.fill('#in_username', USERNAME);
    await page.fill('#in_password', PASSWORD);
    await Promise.all([page.waitForURL(u => !String(u).includes('login.html'), { timeout: 15000 }), page.click('button:has-text("Login")')]);
    check('login reaches the UI', !page.url().includes('login.html'), page.url());
  }

  // Cluster list.
  await page.goto(`${BASE}/webui/index.html?currentCluster=${CLUSTER}`);
  await page.waitForLoadState('networkidle');
  await page.waitForSelector(`text=${CLUSTER}`, { timeout: 15000 }).catch(() => {});
  check('cluster list shows the cluster', (await page.locator(`text=${CLUSTER}`).count()) > 0);
  await page.waitForTimeout(1500); // the node status loads after the list
  await shot('clusters');

  const sidebar = page.locator('.sidebar, .navbar-default.sidebar, nav');
  check('sidebar is rendered', (await sidebar.locator('a:has-text("Repairs")').count()) > 0);
  const snapshots = await sidebar.locator('a:has-text("Snapshots")').count();
  const diag = await sidebar.locator('a:has-text("Live Diagnostic")').count();
  if (MODE === 'go') {
    check('sidebar has no Snapshots and no Live Diagnostic', snapshots === 0 && diag === 0, `snapshots=${snapshots} diag=${diag}`);
  } else {
    check('sidebar has Snapshots and Live Diagnostic', snapshots > 0 && diag > 0, `snapshots=${snapshots} diag=${diag}`);
  }

  const jmx = await page.locator('#in_jmx_port, #in_jmx_username').count();
  const seedField = await page.locator('#in_seed_node').count();
  if (MODE === 'go') {
    check('add-cluster form has no JMX fields', seedField === 1 && jmx === 0, `seed=${seedField} jmx=${jmx}`);
  } else {
    check('add-cluster form has the JMX fields', seedField === 1 && jmx === 2, `seed=${seedField} jmx=${jmx}`);
  }

  // Node popup: the first node button of the cluster's racks.
  const nodeButton = page.locator('.panel-body > span > button').first();
  if ((await nodeButton.count()) === 0) {
    check('node popup opens', false, 'no node button');
  } else {
    await nodeButton.click();
    const modal = page.locator('.modal-dialog:has(h4:has-text("Host id"))');
    await modal.waitFor({ state: 'visible', timeout: 10000 });
    await page.waitForTimeout(1500);
    await shot('node-popup');
    const tabs = await modal.locator('#node-tab').count();
    const tokens = await modal.locator('h4:has-text("Tokens")').count();
    if (MODE === 'go') {
      check('node popup shows tokens and no tabs', tokens === 1 && tabs === 0, `tokens=${tokens} tabs=${tabs}`);
    } else {
      check('node popup shows tokens and the tabs', tokens === 1 && tabs === 1, `tokens=${tokens} tabs=${tabs}`);
    }
    await page.keyboard.press('Escape');
  }

  // Repair runs and schedules.
  for (const [name, file, text] of [['repairs', 'repair.html', LIST_TEXT], ['schedules', 'schedules.html', LIST_TEXT]]) {
    await page.goto(`${BASE}/webui/${file}?currentCluster=${CLUSTER}`);
    await page.waitForLoadState('networkidle');
    await page.waitForSelector(`text=${text}`, { timeout: 15000 }).catch(() => {});
    check(`${name} list shows the ${text} entry`, (await page.locator(`text=${text}`).count()) > 0);
    await page.waitForTimeout(1000);
    await shot(name);
  }

  // Network: no 404 (but Java's /reaper/features), and no request to a dropped feature.
  const notFound = responses.filter(r => r.status === 404 && !(MODE === 'java' && r.url.endsWith('/reaper/features')));
  check('no 404 response', notFound.length === 0, notFound.map(r => r.url).join(', '));
  if (MODE === 'go') {
    const forbidden = responses.filter(r => FORBIDDEN.some(re => re.test(r.url)));
    check('no request to a dropped feature', forbidden.length === 0, forbidden.map(r => r.url).join(', '));
    const features = responses.filter(r => r.url.endsWith('/reaper/features'));
    check('GET /reaper/features answered 200', features.length > 0 && features.every(r => r.status === 200), JSON.stringify(features));
  } else {
    const features = responses.filter(r => r.url.endsWith('/reaper/features'));
    check('GET /reaper/features answered 404', features.length > 0 && features.every(r => r.status === 404), JSON.stringify(features));
  }
  check('no page error', consoleErrors.length === 0, consoleErrors.join(' | '));

  await browser.close();
  const failed = results.filter(r => !r.ok);
  console.log(`${results.length - failed.length}/${results.length} checks passed (${MODE})`);
  process.exit(failed.length ? 1 : 0);
}

main().catch(e => {
  console.error(e);
  process.exit(2);
});
