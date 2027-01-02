// Browser check of the web UI (RGO-42, run in RGO-43). Plain Node script on Playwright's
// library API; see README.md for how to run it.
//
// Environment:
//   BASE_URL   Reaper's app URL, e.g. http://host.docker.internal:18180
//   USERNAME, PASSWORD  credentials when access control is on (empty: auth off)
//   CLUSTER    the registered cluster to look at (default testcluster)
//   LIST_TEXT  text the repair run and schedule lists must show (default reaper_test, the keyspace)
//   VERSION    the version the version dialog must show (default: any)
//   SHOTS      directory for the screenshots (default ./screenshots)
const { chromium } = require('playwright');
const fs = require('fs');
const path = require('path');

const BASE = (process.env.BASE_URL || 'http://host.docker.internal:18180').replace(/\/$/, '');
const USERNAME = process.env.USERNAME || '';
const PASSWORD = process.env.PASSWORD || '';
const CLUSTER = process.env.CLUSTER || 'testcluster';
const LIST_TEXT = process.env.LIST_TEXT || 'reaper_test';
const VERSION = process.env.VERSION || ''; // the image's version, as the version dialog shows it (empty: any)
const SHOTS = process.env.SHOTS || path.join(__dirname, 'screenshots');

// Requests the Go UI must never make: the dropped features.
const FORBIDDEN = [/\/snapshot\//, /\/diag_event\//, /\/node\/(tpstats|dropped|clientRequestLatencies|compactions)\//];

const results = [];
function check(name, ok, detail) {
  results.push({ name, ok, detail: detail || '' });
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${detail ? ': ' + detail : ''}`);
}

// login fills the login form on the current page and waits until the browser leaves it.
async function login(page) {
  await page.fill('#in_username', USERNAME);
  await page.fill('#in_password', PASSWORD);
  await Promise.all([
    page.waitForURL(u => !String(u).includes('login.html'), { timeout: 15000 }).catch(() => {}),
    page.click('button[type=submit]'),
  ]);
}

async function main() {
  fs.mkdirSync(SHOTS, { recursive: true });
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  const responses = [];
  page.on('response', r => responses.push({ url: r.url(), status: r.status() }));
  // With auth off nothing may carry an Authorization header and login.html is never requested.
  const authHeaders = [];
  const loginRequests = [];
  page.on('request', r => {
    if (r.headers()['authorization']) authHeaders.push(`${r.method()} ${r.url()}`);
    if (r.url().includes('login.html')) loginRequests.push(r.url());
  });
  const consoleErrors = [];
  page.on('pageerror', e => consoleErrors.push(String(e)));
  const shot = async name => {
    const file = path.join(SHOTS, `${name}.png`);
    await page.screenshot({ path: file, fullPage: true });
    console.log(`screenshot ${file}`);
  };

  // /webui/ serves the UI; /webui redirects to the relative webui/ (so its relative asset paths
  // resolve and a URL prefix is kept).
  for (const p of ['/webui', '/webui/']) {
    const r = await page.request.get(BASE + p, { maxRedirects: 0 });
    const loc = r.headers()['location'] || '';
    const redirect = r.status() >= 300 && r.status() < 400;
    const redirectsToLogin = redirect && loc.endsWith('/webui/login.html');
    const ok = p === '/webui' ? (redirect && loc === 'webui/') : r.status() === 200;
    check(`GET ${p} ${p === '/webui' ? 'redirects to webui/' : 'serves the UI'}${USERNAME ? ' or redirects to login' : ''}`,
      ok || (USERNAME !== '' && redirectsToLogin), `status ${r.status()} ${loc}`);
  }

  if (USERNAME) {
    // An invalid token is sent to login exactly once, keeping the route to return to.
    const ctx = await browser.newContext();
    await ctx.addCookies([{ name: 'jwtToken', value: 'garbage', url: BASE }]);
    const p2 = await ctx.newPage();
    let loginNavs = 0;
    p2.on('request', r => { if (r.isNavigationRequest() && r.url().includes('login.html')) loginNavs++; });
    await p2.goto(BASE + '/webui/index.html#/repairs');
    await p2.waitForLoadState('networkidle');
    await p2.waitForTimeout(1500);
    check('invalid token goes to login once',
      p2.url().endsWith('/webui/login.html?next=%23%2Frepairs') && loginNavs === 1, `${p2.url()} navigations=${loginNavs}`);
    await ctx.close();

    await page.goto(BASE + '/webui/');
    await page.waitForLoadState('networkidle');
    check('unauthenticated /webui/ redirects to login', page.url().endsWith('/webui/login.html'), page.url());
    await shot('login');
    await login(page);
    check('login reaches the UI', !page.url().includes('login.html'), page.url());

    await page.goto(BASE + '/webui/login.html?next=%23%2Fschedules');
    await login(page);
    check('login with next returns to the route', page.url().endsWith('/webui/index.html#/schedules'), page.url());

    await page.goto(BASE + '/webui/login.html?next=https%3A%2F%2Fevil.example');
    await login(page);
    check('login ignores an unsafe next', page.url().endsWith('#/overview') && page.url().startsWith(BASE), page.url());

    // A token that turns invalid mid-session: the next polled API call answers 401 and the
    // client sends the user to login exactly once, keeping the route. Then log in again.
    await page.goto(BASE + '/webui/index.html#/repairs');
    await page.waitForLoadState('networkidle');
    let midLoginNavs = 0;
    const countLogin = r => { if (r.isNavigationRequest() && r.url().includes('login.html')) midLoginNavs++; };
    page.on('request', countLogin);
    await page.context().addCookies([{ name: 'jwtToken', value: 'garbage', url: BASE }]);
    await page.waitForTimeout(4000);
    page.off('request', countLogin);
    check('expired token mid-session goes to login once',
      page.url().endsWith('/webui/login.html?next=%23%2Frepairs') && midLoginNavs === 1, `${page.url()} navigations=${midLoginNavs}`);
    if (page.url().includes('login.html')) await login(page);
  }

  // /webui without the trailing slash renders the UI (logged in when auth is on).
  await page.goto(`${BASE}/webui`);
  await page.locator('nav.nav').first().waitFor({ timeout: 15000 }).catch(() => {});
  check('/webui renders the UI', (await page.locator('nav.nav').count()) > 0, page.url());

  // Overview: the start page, with a timeline row for the schedule.
  await page.goto(`${BASE}/webui/index.html#/overview`);
  const tlRow = page.locator('.tl-row', { hasText: LIST_TEXT });
  await tlRow.first().waitFor({ timeout: 15000 }).catch(() => {});
  check(`overview shows the ${LIST_TEXT} schedule and a headline`, (await tlRow.count()) > 0
    && /(attention|on schedule)/.test(await page.locator('h1').innerText()), await page.locator('h1').innerText());
  await shot('overview');

  // Dismissing an alert: with no schedule, the Overview always has one. It stays dismissed over a
  // reload, and can be restored.
  await page.route('**/repair_schedule', r => r.request().method() === 'GET' ? r.fulfill({ json: [] }) : r.continue());
  await page.reload();
  const unscheduled = `Nothing is scheduled on ${CLUSTER}`;
  const openAlert = page.locator('ul.problems li', { has: page.locator(`button[aria-label="Dismiss: ${unscheduled}"]`) });
  const showDismissed = page.locator('.dismissed > button');
  let dismissDetail = 'dismissed, kept, restored';
  try {
    await openAlert.locator('button[aria-label^="Dismiss"]').click({ timeout: 15000 });
    await openAlert.waitFor({ state: 'detached', timeout: 5000 });
    await page.reload();
    await showDismissed.waitFor({ timeout: 15000 });
    if (await openAlert.count()) throw new Error('back after a reload');
    await showDismissed.click();
    await page.locator(`button[aria-label="Restore: ${unscheduled}"]`).click({ timeout: 5000 });
    await openAlert.waitFor({ timeout: 5000 });
    check('an overview alert can be dismissed and restored', true, dismissDetail);
  } catch (e) {
    check('an overview alert can be dismissed and restored', false, e.message.split('\n')[0]);
  }
  await page.unroute('**/repair_schedule');

  // Cluster list.
  await page.goto(`${BASE}/webui/index.html?currentCluster=${CLUSTER}`);
  await page.waitForLoadState('networkidle');
  const clusterCard = page.locator('.cluster-card h3', { hasText: CLUSTER });
  await clusterCard.first().waitFor({ timeout: 15000 }).catch(() => {});
  check('cluster list shows the cluster', (await clusterCard.count()) > 0);
  await page.waitForTimeout(1500); // the node status loads after the list
  await shot('clusters');

  const nav = page.locator('nav.nav');
  check('navigation is rendered', (await nav.locator('a:has-text("Repairs")').count()) > 0);
  const snapshots = await nav.locator('a:has-text("Snapshots")').count();
  const diag = await nav.locator('a:has-text("Live Diagnostic")').count();
  check('navigation has no Snapshots and no Live Diagnostic', snapshots === 0 && diag === 0, `snapshots=${snapshots} diag=${diag}`);

  await page.locator('button:has-text("Add cluster")').first().click({ timeout: 5000 }).catch(() => {});
  const jmx = await page.locator('#in_jmx_port, #in_jmx_username').count();
  const seedField = await page.locator('#in_seed_node').count();
  check('add-cluster form has no JMX fields', seedField === 1 && jmx === 0, `seed=${seedField} jmx=${jmx}`);
  await page.keyboard.press('Escape');

  // Forgetting a cluster needs its name typed.
  await page.locator('.cluster-card button.more').first().click({ timeout: 5000 }).catch(() => {});
  await page.locator('.menu:popover-open button:has-text("Forget cluster")').click({ timeout: 5000 }).catch(() => {});
  const forget = page.locator('dialog.confirm-dialog[open]');
  const forgetButton = forget.locator('button[type=submit]');
  const guarded = await forgetButton.isDisabled({ timeout: 5000 }).catch(() => false);
  await forget.locator('#in_confirm').fill(CLUSTER, { timeout: 5000 }).catch(() => {});
  const ready = await forgetButton.isEnabled({ timeout: 5000 }).catch(() => false);
  check('forget cluster asks for the name', guarded && ready, `guarded=${guarded} ready=${ready}`);
  await page.keyboard.press('Escape');

  // Node popup: the first node button of the cluster's racks.
  const nodeButton = page.locator('button.node').first();
  await nodeButton.waitFor({ timeout: 15000 }).catch(() => {});
  if ((await nodeButton.count()) === 0) {
    check('node popup shows tokens and no tabs', false, 'no node button');
  } else {
    await nodeButton.click();
    const modal = page.locator('dialog.node-dialog');
    await modal.waitFor({ state: 'visible', timeout: 10000 });
    await modal.locator('.tokens div').first().waitFor({ timeout: 10000 }).catch(() => {});
    const tokenEntries = await modal.locator('.tokens div').count();
    await shot('node-popup');
    const hostId = await modal.locator('text=Host id').count();
    const tabs = await modal.locator('[role=tab]').count();
    const tokens = await modal.locator('.tokens').count();
    check('node popup shows tokens and no tabs', hostId > 0 && tokens === 1 && tokenEntries > 0 && tabs === 0, `hostId=${hostId} tokens=${tokens} entries=${tokenEntries} tabs=${tabs}`);
    await page.keyboard.press('Escape');
  }

  // A cluster name is text, never markup. The bogus name's own status request is answered too.
  const evil = '<img src=x onerror=window.__xss=1>';
  await page.route('**/cluster', r => r.request().method() === 'GET' ? r.fulfill({ json: [evil] }) : r.continue());
  await page.route('**/cluster/*', r => r.request().method() === 'GET' ? r.fulfill({ json: {} }) : r.continue());
  await page.goto(`${BASE}/webui/index.html#/clusters`);
  await page.reload();
  await page.waitForLoadState('networkidle');
  const evilHeading = page.locator('.cluster-card h3', { hasText: evil });
  await evilHeading.first().waitFor({ timeout: 10000 }).catch(() => {});
  const xss = await page.evaluate(() => window.__xss);
  check('cluster name is rendered as text', xss === undefined && (await evilHeading.count()) === 1, `xss=${xss}`);
  await page.unroute('**/cluster');
  await page.unroute('**/cluster/*');
  await page.goto(`${BASE}/webui/index.html#/clusters`);
  await page.reload();
  await page.waitForLoadState('networkidle');

  // Version dialog, opened from the brand.
  await page.locator('.topbar .brand').click({ timeout: 5000 }).catch(() => {});
  const versionDialog = page.locator(`dialog[open]:has-text("Version ${VERSION}")`);
  await versionDialog.waitFor({ state: 'visible', timeout: 5000 }).catch(() => {});
  check('version dialog', (await versionDialog.count()) > 0);
  await shot('version');
  await page.keyboard.press('Escape');

  // Server-down banner: /ping failing shows it, /ping answering again hides it.
  const banner = page.locator('text=Reaper server is not available');
  await page.route('**/ping', r => r.abort());
  await page.waitForTimeout(3000);
  const shown = await banner.isVisible();
  await page.unroute('**/ping');
  await page.waitForTimeout(3000);
  const hidden = !(await banner.isVisible());
  check('server-down banner', shown && hidden, `shown=${shown} hidden after=${hidden}`);

  // Theme toggle: light survives a reload; switch back to dark for the remaining screenshots.
  const theme = () => page.evaluate(() => document.documentElement.dataset.theme);
  await page.locator('button.theme-toggle').click({ timeout: 5000 }).catch(() => {});
  await page.reload();
  await page.waitForLoadState('networkidle');
  const after = await theme();
  check('theme toggle persists', after === 'light', `theme=${after}`);
  await shot('light');
  if (after === 'light') await page.locator('button.theme-toggle').click();

  // Old page names redirect to the hash routes.
  await page.goto(`${BASE}/webui/repair.html?currentCluster=${CLUSTER}`);
  await page.waitForURL(u => String(u).includes('index.html'), { timeout: 10000 }).catch(() => {});
  const hash = new URL(page.url()).hash;
  check('legacy page redirects', hash === `#/repairs?currentCluster=${CLUSTER}`, page.url());

  // Repair runs: the run list, then the new-run form (its POST intercepted, answered 409 once
  // so the Force path runs too).
  await page.goto(`${BASE}/webui/index.html#/repairs?currentCluster=${CLUSTER}`);
  await page.waitForLoadState('networkidle');
  const runRow = page.locator('table.runs tbody tr', { hasText: LIST_TEXT });
  await runRow.first().waitFor({ timeout: 15000 }).catch(() => {});
  const runText = (await runRow.count()) > 0 ? (await runRow.first().innerText()).replace(/\s+/g, ' ') : '';
  check(`repair run list shows the ${LIST_TEXT} entry`, runText.includes(LIST_TEXT) && runText.includes(CLUSTER), runText);
  await shot('repairs');

  // Segments: from the run list to the run's segment tables.
  let segHash = '';
  let segRow = '';
  try {
    await runRow.first().locator('a.row-link').click({ timeout: 5000 });
    await page.waitForSelector('table.segments tbody tr', { timeout: 15000 });
    segHash = new URL(page.url()).hash;
    segRow = (await page.locator('table.segments tbody tr').first().innerText()).replace(/\s+/g, ' ').trim();
  } catch (e) {
    console.log(`segments: ${e.message.split('\n')[0]}`);
  }
  const segCount = await page.locator('table.segments tbody tr').count();
  const segHeads = (await page.locator('table.segments').first().locator('th').allInnerTexts()).join(',');
  const segInModal = await page.locator('dialog.segments-dialog[open] table.segments').count();
  const listBehind = await page.locator('table.runs').count();
  check('segments modal lists segments over the run list', /^#\/repairs\/.+\/segments/.test(segHash) && segCount > 0 && segRow.length > 0
    && segInModal > 0 && listBehind > 0
    && /Start token/.test(segHeads) && /(Not started|Running|Done)/.test(segRow), `${segHash} rows=${segCount} modal=${segInModal} runs=${listBehind} heads=${segHeads} first=${segRow}`);
  await shot('segments');

  // Sorting, filtering and a segment's details (token ranges with every digit).
  let segDetail = 'not run';
  try {
    const modal = page.locator('dialog.segments-dialog');
    await modal.locator('th button:has-text("Start token")').click();
    const sorted = await modal.locator('th[aria-sort="ascending"]').innerText();
    const firstId = await modal.locator('table.segments tbody tr td span[title]').first().getAttribute('title');
    await modal.locator('#in_segmentFilter').fill(firstId);
    const filtered = await modal.locator('table.segments tbody tr').count();
    await modal.locator('table.segments tbody tr').first().click();
    const details = page.locator('dialog.segment-details[open]');
    await details.waitFor({ timeout: 5000 });
    const rangeCells = await details.locator('table.token-ranges tbody tr').first().locator('td').allInnerTexts();
    const raw = await page.evaluate(async path => {
      const t = (document.cookie.match(/(?:^|; )jwtToken=([^;]*)/) || [])[1];
      const r = await fetch(path, { headers: t ? { Authorization: 'Bearer ' + decodeURIComponent(t) } : {} });
      return r.text();
    }, '/repair_run/' + segHash.split('/')[2] + '/segments');
    const exact = rangeCells.length === 3 && /^-?\d+$/.test(rangeCells[1]) && raw.includes(':' + rangeCells[1] + ',');
    await shot('segment-details');
    await page.keyboard.press('Escape');
    await details.waitFor({ state: 'hidden', timeout: 5000 });
    const stillOpen = await modal.locator('table.segments').count();
    segDetail = `sorted=${sorted.trim()} filtered=${filtered} range=${rangeCells.join('|')} exact=${exact} modalAfterEsc=${stillOpen}`;
    check('segments sort, filter and details with exact token ranges',
      /Start token/.test(sorted) && filtered === 1 && exact && stillOpen > 0, segDetail);
  } catch (e) {
    check('segments sort, filter and details with exact token ranges', false, `${segDetail}: ${e.message.split('\n')[0]}`);
  }
  await page.keyboard.press('Escape');
  // A locator wait, not waitForFunction: that one compiles its predicate in the page, which the CSP refuses.
  await page.locator('dialog.segments-dialog').waitFor({ state: 'detached', timeout: 5000 }).catch(() => {});
  const closedHash = new URL(page.url()).hash;
  check('closing the segments modal returns to the run list', /^#\/repairs(\?|$)/.test(closedHash)
    && (await page.locator('dialog.segments-dialog').count()) === 0 && (await page.locator('table.runs').count()) > 0, closedHash);
  await page.goto(`${BASE}/webui/index.html#/repairs?currentCluster=${CLUSTER}`);
  await page.waitForLoadState('networkidle');

  const posts = [];
  const isRunPost = u => u.pathname.endsWith('/repair_run');
  await page.route(isRunPost, r => {
    if (r.request().method() !== 'POST') return r.continue();
    posts.push(new URL(r.request().url()).searchParams);
    return posts.length === 1
      ? r.fulfill({ status: 409, contentType: 'application/json', body: 'An existing repair unit conflicts with your repair run.' })
      : r.fulfill({ status: 201, json: {} });
  });
  let keyspace = '';
  let conflictShown = false;
  try {
    await page.click('button:has-text("Start a new repair")', { timeout: 5000 });
    await page.selectOption('#in_clusterName', CLUSTER);
    await page.locator('#in_keyspace option').nth(1).waitFor({ state: 'attached', timeout: 15000 });
    keyspace = await page.locator('#in_keyspace option').nth(1).getAttribute('value');
    await page.selectOption('#in_keyspace', keyspace);
    await page.fill('#in_owner', 'ui-check');
    await page.click('text=Advanced settings');
    await page.selectOption('#in_repairType', 'incremental');
    await shot('repair-form');
    await page.click('form.repair-form button[type=submit]');
    const conflict = page.locator('dialog[open]:has-text("Overlaps another repair")');
    await conflict.waitFor({ state: 'visible', timeout: 5000 });
    conflictShown = (await conflict.locator('text=An existing repair unit conflicts').count()) > 0;
    await conflict.locator('button:has-text("Create anyway")').click();
    for (let i = 0; i < 50 && posts.length < 2; i++) await page.waitForTimeout(100);
  } catch (e) {
    console.log(`repair form: ${e.message.split('\n')[0]}`);
  }
  await page.unroute(isRunPost);
  const want = {
    clusterName: CLUSTER, keyspace, owner: 'ui-check', incrementalRepair: 'true', repairParallelism: 'PARALLEL',
    repairThreadCount: '1', force: 'false', adaptive: 'false', percentUnrepairedThreshold: '-1',
  };
  const absent = ['subrangeIncrementalRepair', 'tables', 'blacklistedTables', 'nodes', 'datacenters', 'cause', 'timeout', 'intensity', 'segmentCountPerNode'];
  const first = posts[0] || new URLSearchParams();
  const bad = Object.entries(want).filter(([k, v]) => first.get(k) !== v).map(([k, v]) => `${k}=${first.get(k)} want ${v}`)
    .concat(absent.filter(k => first.has(k)).map(k => `unexpected ${k}=${first.get(k)}`));
  check("new repair form posts today's parameters", keyspace !== '' && posts.length >= 1 && bad.length === 0,
    bad.length ? bad.join(', ') : first.toString());
  const second = posts[1] || new URLSearchParams();
  check('repair form conflict can be overridden and resubmits with force=true',
    conflictShown && second.get('force') === 'true' && second.get('keyspace') === keyspace && second.get('incrementalRepair') === 'true',
    `conflict=${conflictShown} posts=${posts.length} second=${second.toString()}`);

  // Schedules: the list, an edit (its PATCH intercepted), then the new-schedule form (its POST
  // intercepted).
  await page.goto(`${BASE}/webui/index.html#/schedules?currentCluster=${CLUSTER}`);
  await page.waitForLoadState('networkidle');
  const schedRow = page.locator('table.schedules tbody tr', { hasText: LIST_TEXT });
  await schedRow.first().waitFor({ timeout: 15000 }).catch(() => {});
  const schedText = (await schedRow.count()) > 0 ? (await schedRow.first().innerText()).replace(/\s+/g, ' ') : '';
  const schedHeads = (await page.locator('table.schedules th').allInnerTexts()).join(',');
  check(`repair schedule list shows the ${LIST_TEXT} entry`, schedText.includes(LIST_TEXT) && schedText.includes(CLUSTER)
    && /State,Keyspace,Covers,Repeats,Last repair,Next run/.test(schedHeads), `${schedHeads} | ${schedText}`);
  const strips = await page.locator('table.schedules .tl-under .tl-now').first().waitFor({ timeout: 15000 }).then(() => true, () => false);
  check('each schedule has its timeline', strips && (await page.locator('.tl-under .tl-now').count()) === (await page.locator('table.schedules tbody').count()));
  await shot('schedules');

  const patches = [];
  const isSchedPatch = u => /\/repair_schedule\/[^/]+$/.test(u.pathname);
  await page.route(isSchedPatch, r => {
    if (r.request().method() !== 'PATCH') return r.continue();
    patches.push({ type: r.request().headers()['content-type'], body: r.request().postData() });
    return r.fulfill({ status: 200, json: {} });
  });
  try {
    await schedRow.first().locator('button.more').click({ timeout: 5000 });
    await page.locator('.menu:popover-open button:has-text("Edit")').click({ timeout: 5000 });
    const editDialog = page.locator('dialog.schedule-edit[open]');
    await editDialog.waitFor({ state: 'visible', timeout: 5000 });
    await editDialog.locator('#in_intensity').fill('0');
    await shot('schedule-edit');
    await editDialog.locator('button:has-text("Save")').click();
    for (let i = 0; i < 50 && patches.length < 1; i++) await page.waitForTimeout(100);
  } catch (e) {
    console.log(`schedule edit: ${e.message.split('\n')[0]}`);
  }
  await page.unroute(isSchedPatch);
  const patchBody = patches[0] ? patches[0].body : '';
  check('edit sends a PATCH with zero intensity kept', patches.length === 1 && /application\/json/.test(patches[0].type || '')
    && /"intensity":0[,}]/.test(patchBody) && /"owner":"/.test(patchBody) && /"scheduled_days_between":\d/.test(patchBody), patchBody);

  const schedPosts = [];
  const isSchedPost = u => u.pathname.endsWith('/repair_schedule');
  await page.route(isSchedPost, r => {
    if (r.request().method() !== 'POST') return r.continue();
    schedPosts.push(new URL(r.request().url()).searchParams);
    return r.fulfill({ status: 201, json: {} });
  });
  let schedKeyspace = '';
  try {
    await page.goto(`${BASE}/webui/index.html#/schedules?currentCluster=${CLUSTER}`);
    await page.click('button:has-text("New schedule")', { timeout: 10000 });
    await page.selectOption('#in_clusterName', CLUSTER);
    await page.locator('#in_keyspace option').nth(1).waitFor({ state: 'attached', timeout: 15000 });
    schedKeyspace = await page.locator('#in_keyspace option').nth(1).getAttribute('value');
    await page.selectOption('#in_keyspace', schedKeyspace);
    await page.fill('#in_owner', 'ui-check');
    await page.fill('#in_intervalDays', '7');
    await shot('schedule-form');
    await page.click('form.repair-form button[type=submit]');
    for (let i = 0; i < 50 && schedPosts.length < 1; i++) await page.waitForTimeout(100);
  } catch (e) {
    console.log(`schedule form: ${e.message.split('\n')[0]}`);
  }
  await page.unroute(isSchedPost);
  const sp = schedPosts[0] || new URLSearchParams();
  const schedWant = {
    clusterName: CLUSTER, keyspace: schedKeyspace, owner: 'ui-check', scheduleDaysBetween: '7', incrementalRepair: 'false',
    force: 'false', adaptive: 'false', percentUnrepairedThreshold: '-1',
  };
  const schedBad = Object.entries(schedWant).filter(([k, v]) => sp.get(k) !== v).map(([k, v]) => `${k}=${sp.get(k)} want ${v}`);
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(sp.get('scheduleTriggerTime') || '')) schedBad.push(`scheduleTriggerTime=${sp.get('scheduleTriggerTime')}`);
  check('new schedule form posts the schedule parameters', schedKeyspace !== '' && schedPosts.length === 1 && schedBad.length === 0,
    schedBad.length ? schedBad.join(', ') : sp.toString());

  // Network: no 404, and no request to a dropped feature.
  const notFound = responses.filter(r => r.status === 404);
  check('no 404 response', notFound.length === 0, notFound.map(r => r.url).join(', '));
  const forbidden = responses.filter(r => FORBIDDEN.some(re => re.test(r.url)));
  check('no request to a dropped feature', forbidden.length === 0, forbidden.map(r => r.url).join(', '));
  if (!USERNAME) {
    check('auth off: no Authorization header sent', authHeaders.length === 0, authHeaders.slice(0, 3).join(', '));
    check('auth off: login.html never visited', loginRequests.length === 0, loginRequests.join(', '));
  }
  check('no page error', consoleErrors.length === 0, consoleErrors.join(' | '));

  await browser.close();
  const failed = results.filter(r => !r.ok);
  console.log(`${results.length - failed.length}/${results.length} checks passed`);
  process.exit(failed.length ? 1 : 0);
}

main().catch(e => {
  console.error(e);
  process.exit(2);
});
