// The Overview: is every keyspace being repaired on time, and if not, what to do about it.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtRelative } from '../lib/format.js';
import { hashFor } from '../lib/router.js';
import { runNow, stepRun } from '../lib/actions.js';
import { dismiss, dismissedMarks, forgetSolved, isDismissed, restore } from '../lib/dismissed.js';
import { historyStart, loadRuns, plural, runStep, scheduleHealth, serverNow, timeLeft } from '../lib/repairs.js';
import { CloseIcon } from '../components/icons.js';
import { Progress } from '../components/progress.js';
import { Pill } from '../components/pill.js';
import { Legend, Timeline } from '../components/timeline.js';
import { ClusterForm } from './cluster-form.js';
import { RepairForm } from './repair-form.js';
import { clusterNodes, nodeUp } from './node-dialog.js';

const RUNS = 100; // per cluster: two weeks of history for most
const POLL_MS = 10000;

// loadAll reads every shown cluster. One that does not answer is reported, not fatal: its runs and
// schedules come from Reaper's own storage.
async function loadAll(current) {
  const names = await api('GET', '/cluster');
  const schedules = await api('GET', '/repair_schedule');
  const shown = (names || []).filter(n => !current || n === current).sort();
  return Promise.all(shown.map(async name => {
    const [runs, nodes] = await Promise.all([
      loadRuns(name, RUNS),
      api('GET', '/cluster/' + encodeURIComponent(name), { query: { limit: 1 } }).then(clusterNodes, err => {
        if (err.status === 401) throw err;
        return null;
      }),
    ]);
    return { name, runs, nodes, schedules: (schedules || []).filter(s => s.cluster_name === name) };
  }));
}

const segmentsOf = r => `${r.segments_repaired.toLocaleString()} of ${plural(r.total_segments, 'segment')}`;

// problems lists what needs someone, worst first. A problem's marks name its occurrence, for
// dismissing it (lib/dismissed.js).
function problems(clusters, now, keep) {
  const out = [];
  for (const c of clusters) {
    const add = (rank, marks, title, text, action) => out.push({ key: marks[0], cluster: c.name, rank, marks, title, text, ...action });
    const clusterLink = { href: hashFor('/clusters', { currentCluster: c.name }), link: 'View nodes' };
    if (c.nodes === null) add(0, [`unreachable ${c.name}`], `${c.name} does not answer`, 'Reaper cannot read its nodes, so its repairs cannot progress.', clusterLink);
    const down = (c.nodes || []).filter(n => n.type !== 'STARGATE' && !nodeUp(n));
    if (down.length) {
      add(1, down.map(n => downMark(c.name, n.endpoint)), `${plural(down.length, 'node')} down in ${c.name}`,
        down.slice(0, 3).map(n => n.endpoint).join(', ') + (down.length > 3 ? ` and ${down.length - 3} more` : ''), clusterLink);
    }
    // The latest finished run of each unit, scheduled or not, while nothing newer is under way.
    const units = new Set();
    for (const r of c.runs) {
      if (units.has(r.repair_unit_id)) continue;
      units.add(r.repair_unit_id);
      if (r.state === 'ERROR') {
        add(2, [`failed ${r.id} ${r.end_time}`], `Repair of ${r.keyspace_name} on ${c.name} failed`, `${fmtRelative(r.end_time, now)}, with ${segmentsOf(r)} repaired. ${r.last_event || ''}`,
          { run: r, href: hashFor(`/repairs/${encodeURIComponent(r.id)}/segments`, keep), link: 'View repair' });
      }
    }
    for (const { s, health } of c.rows) {
      if (health.kind !== 'overdue') continue;
      add(3, [`overdue ${s.id} ${health.lastDone ? health.lastDone.id : ''}`], `${s.keyspace_name} on ${c.name} is overdue`, `A repair is due every ${plural(s.scheduled_days_between, 'day')}; ${health.lastDone
        ? `the last complete one ended ${fmtRelative(health.lastDone.end_time, now)}` : 'none has completed yet'}.`,
      { schedule: s, href: hashFor('/schedules', { ...keep, open: s.id }), link: 'View schedule' });
    }
    if (!c.schedules.length) {
      add(4, [`unscheduled ${c.name}`], `Nothing is scheduled on ${c.name}`, 'Its keyspaces are only repaired when someone starts a repair.',
        { href: hashFor('/schedules', { currentCluster: c.name }), link: 'Add a schedule' });
    }
  }
  return out.sort((a, b) => a.rank - b.rank);
}

const downMark = (cluster, endpoint) => `down ${cluster} ${endpoint}`;

// readOverview loads and judges the shown clusters, and forgets the dismissals of solved problems.
async function readOverview(current, keep) {
  const data = await loadAll(current);
  const now = serverNow(data.flatMap(c => c.runs));
  const clusters = data.map(c => {
    const since = historyStart(c.runs, RUNS);
    const rows = c.schedules.slice().sort((a, b) => a.keyspace_name.localeCompare(b.keyspace_name))
      .map(s => ({ s, since, health: scheduleHealth(s, c.runs, now, since) }));
    return { ...c, rows };
  });
  const issues = problems(clusters, now, keep);
  const standing = new Set(issues.flatMap(p => p.marks));
  forgetSolved((mark, name) => {
    const c = clusters.find(x => x.name === name);
    if (!c) return Boolean(current); // filtered out of view, or no longer registered
    // Nothing is known of the nodes of a cluster that does not answer.
    return standing.has(mark) || (c.nodes === null && mark.startsWith(downMark(name, '')));
  });
  return { clusters, issues, now };
}

function Problem({ p, refresh, onDismiss, onRestore }) {
  const [busy, setBusy] = useState(false);
  const act = async fn => {
    setBusy(true);
    await fn();
    setBusy(false);
    refresh();
  };
  return html`
    <li class=${p.rank > 3 || onRestore ? 'notice' : ''}>
      <div><h3>${p.title}</h3><p>${p.text}</p></div>
      <div class="problem-actions">
        <a class="button" href=${p.href}>${p.link}</a>
        ${onRestore ? html`<button type="button" class="button" aria-label=${`Restore: ${p.title}`} onClick=${() => onRestore(p)}>Restore</button>` : html`
        ${p.run && html`<button type="button" class="button button-primary" disabled=${busy} onClick=${() => act(() => stepRun(p.run))}>Retry</button>`}
        ${p.schedule && html`<button type="button" class="button button-primary" disabled=${busy} onClick=${() => act(() => runNow(p.schedule))}>Run now</button>`}
        <button type="button" class="icon-button" title="Dismiss" aria-label=${`Dismiss: ${p.title}`} onClick=${() => onDismiss(p)}><${CloseIcon} /></button>`}
      </div>
    </li>`;
}

function Underway({ runs, keep, refresh }) {
  return html`
    <section>
      <h2>Under way</h2>
      <ul class="underway">${runs.map(r => html`
        <li key=${r.id}>
          <div><a href=${hashFor(`/repairs/${encodeURIComponent(r.id)}/segments`, keep)}>${r.keyspace_name}</a> <span class="muted">${r.cluster_name}</span></div>
          <${Pill} state=${r.state} />
          <${Progress} value=${r.segments_repaired} max=${r.total_segments} state=${r.state} label=${segmentsOf(r) + ' repaired'} />
          <span class="muted">${segmentsOf(r)}${timeLeft(r) && `, ${timeLeft(r).toLowerCase()}`}</span>
          <button type="button" class="button" onClick=${async () => { await stepRun(r); refresh(); }}>${runStep(r.state).label}</button>
        </li>`)}</ul>
    </section>`;
}

export function Overview({ params }) {
  const current = params.get('currentCluster') || '';
  const keep = current ? { currentCluster: current } : {};
  const [formOpen, setFormOpen] = useState(false);
  const [showDismissed, setShowDismissed] = useState(false);
  const [, redraw] = useState(0);
  const mark = fn => p => { fn(p); redraw(n => n + 1); };
  const { data, error, refresh } = usePoll(() => readOverview(current, keep), POLL_MS, [current]);

  const alert = error && html`<div class="alert">Could not load the overview${data ? ' (showing the last data)' : ''}: ${error.message}</div>`;
  if (!data) return html`${alert || html`<p class="muted">Loading...</p>`}`;
  if (!data.clusters.length && !current) {
    return html`
      <div class="welcome">
        <h1>Add your first cluster</h1>
        <p>Give Reaper the address of any node. It finds the other nodes itself, then you can schedule repairs.</p>
        <${ClusterForm} onAdded=${refresh} />
      </div>`;
  }

  const { clusters, issues, now } = data;
  const marks = dismissedMarks();
  const open = issues.filter(p => !isDismissed(p, marks));
  const dismissed = issues.filter(p => isDismissed(p, marks));
  const urgent = open.filter(p => p.rank <= 3).length;
  const underway = clusters.flatMap(c => c.runs).filter(r => r.state === 'RUNNING' || r.state === 'PAUSED');
  const scheduled = clusters.reduce((n, c) => n + c.rows.length, 0);

  return html`
    <div class="page-header">
      <h1>${urgent ? `${plural(urgent, 'thing needs', 'things need')} attention`
        : dismissed.some(p => p.rank <= 3) ? 'Nothing new needs attention'
        : scheduled ? 'Repairs are on schedule' : 'No repairs are scheduled'}</h1>
      <button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>Start a new repair</button>
    </div>
    ${alert}
    ${open.length > 0 && html`<ul class="problems">${open.map(p => html`<${Problem} key=${p.key} p=${p} refresh=${refresh} onDismiss=${mark(dismiss)} />`)}</ul>`}
    ${dismissed.length > 0 && html`
      <div class="dismissed">
        <button type="button" class="link-button muted" aria-expanded=${showDismissed} onClick=${() => setShowDismissed(!showDismissed)}>
          ${showDismissed ? 'Hide' : 'Show'} ${plural(dismissed.length, 'dismissed alert')}</button>
        ${showDismissed && html`
          <p class="hint">Dismissed in this browser only. An alert comes back if its problem is solved and then happens again.</p>
          <ul class="problems">${dismissed.map(p => html`<${Problem} key=${p.key} p=${p} refresh=${refresh} onRestore=${mark(restore)} />`)}</ul>`}
      </div>`}
    ${underway.length > 0 && html`<${Underway} runs=${underway} keep=${keep} refresh=${refresh} />`}
    ${clusters.filter(c => c.rows.length).map(c => html`
      <section key=${c.name}>
        <h2>${c.name}</h2>
        <${Timeline} rows=${c.rows} now=${now} keep=${keep} />
      </section>`)}
    ${scheduled > 0 && html`<${Legend} />`}
    ${formOpen && html`<${RepairForm} formType="repair" cluster=${current} onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}`;
}
