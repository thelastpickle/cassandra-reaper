// The Overview: is every keyspace being repaired on time, and if not, what to do about it.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtRelative } from '../lib/format.js';
import { hashFor } from '../lib/router.js';
import { runNow, stepRun } from '../lib/actions.js';
import { historyStart, loadRuns, millis, plural, runStep, scheduleHealth, timeLeft } from '../lib/repairs.js';
import { Progress } from '../components/progress.js';
import { Pill } from '../components/pill.js';
import { Timeline } from '../components/timeline.js';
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

// problems lists what needs someone, worst first.
function problems(clusters, now, keep) {
  const out = [];
  for (const c of clusters) {
    const add = (rank, title, text, action) => out.push({ key: `${c.name} ${title} ${(action.run || action.schedule || c).id}`, rank, title, text, ...action });
    const clusterLink = { href: hashFor('/clusters', { currentCluster: c.name }), link: 'View nodes' };
    if (c.nodes === null) add(0, `${c.name} does not answer`, 'Reaper cannot read its nodes, so its repairs cannot progress.', clusterLink);
    const down = (c.nodes || []).filter(n => n.type !== 'STARGATE' && !nodeUp(n));
    if (down.length) {
      add(1, `${plural(down.length, 'node')} down in ${c.name}`,
        down.slice(0, 3).map(n => n.endpoint).join(', ') + (down.length > 3 ? ` and ${down.length - 3} more` : ''), clusterLink);
    }
    // The latest finished run of each unit, scheduled or not, while nothing newer is under way.
    const units = new Set();
    for (const r of c.runs) {
      if (units.has(r.repair_unit_id)) continue;
      units.add(r.repair_unit_id);
      if (r.state === 'ERROR') {
        add(2, `Repair of ${r.keyspace_name} on ${c.name} failed`, `${fmtRelative(r.end_time, now)}, with ${segmentsOf(r)} repaired. ${r.last_event || ''}`,
          { run: r, href: hashFor(`/repairs/${encodeURIComponent(r.id)}/segments`, keep), link: 'View repair' });
      }
    }
    for (const { s, health } of c.rows) {
      if (health.kind !== 'overdue') continue;
      add(3, `${s.keyspace_name} on ${c.name} is overdue`, `A repair is due every ${plural(s.scheduled_days_between, 'day')}; ${health.lastDone
        ? `the last complete one ended ${fmtRelative(health.lastDone.end_time, now)}` : 'none has completed yet'}.`,
      { schedule: s, href: hashFor('/schedules', { ...keep, open: s.id }), link: 'View schedule' });
    }
    if (!c.schedules.length) {
      add(4, `Nothing is scheduled on ${c.name}`, 'Its keyspaces are only repaired when someone starts a repair.',
        { href: hashFor('/schedules', { currentCluster: c.name }), link: 'Add a schedule' });
    }
  }
  return out.sort((a, b) => a.rank - b.rank);
}

function Problem({ p, refresh }) {
  const [busy, setBusy] = useState(false);
  const act = async fn => {
    setBusy(true);
    await fn();
    setBusy(false);
    refresh();
  };
  return html`
    <li class=${p.rank > 3 ? 'notice' : ''}>
      <div><h3>${p.title}</h3><p>${p.text}</p></div>
      <div class="problem-actions">
        <a class="button" href=${p.href}>${p.link}</a>
        ${p.run && html`<button type="button" class="button button-primary" disabled=${busy} onClick=${() => act(() => stepRun(p.run))}>Retry</button>`}
        ${p.schedule && html`<button type="button" class="button button-primary" disabled=${busy} onClick=${() => act(() => runNow(p.schedule))}>Run now</button>`}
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
  const { data, error, refresh } = usePoll(() => loadAll(current), POLL_MS, [current]);

  const alert = error && html`<div class="alert">Could not load the overview${data ? ' (showing the last data)' : ''}: ${error.message}</div>`;
  if (!data) return html`${alert || html`<p class="muted">Loading...</p>`}`;
  if (!data.length && !current) {
    return html`
      <div class="welcome">
        <h1>Add your first cluster</h1>
        <p>Give Reaper the address of any node. It finds the other nodes itself, then you can schedule repairs.</p>
        <${ClusterForm} onAdded=${refresh} />
      </div>`;
  }

  // The server's clock, when a run carries it: the browser's may be off.
  const stamped = data.flatMap(c => c.runs).find(r => r.current_time);
  const now = stamped ? millis(stamped.current_time) : Date.now();
  const clusters = data.map(c => {
    const since = historyStart(c.runs, RUNS);
    const rows = c.schedules.slice().sort((a, b) => a.keyspace_name.localeCompare(b.keyspace_name))
      .map(s => ({ s, since, health: scheduleHealth(s, c.runs, now, since) }));
    return { ...c, rows };
  });
  const issues = problems(clusters, now, keep);
  const urgent = issues.filter(p => p.rank <= 3).length;
  const underway = clusters.flatMap(c => c.runs).filter(r => r.state === 'RUNNING' || r.state === 'PAUSED');
  const scheduled = clusters.reduce((n, c) => n + c.rows.length, 0);

  return html`
    <div class="page-header">
      <h1>${urgent ? `${plural(urgent, 'thing needs', 'things need')} attention`
        : scheduled ? 'Repairs are on schedule' : 'No repairs are scheduled'}</h1>
      <button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>Start a new repair</button>
    </div>
    ${alert}
    ${issues.length > 0 && html`<ul class="problems">${issues.map(p => html`<${Problem} key=${p.key} p=${p} refresh=${refresh} />`)}</ul>`}
    ${underway.length > 0 && html`<${Underway} runs=${underway} keep=${keep} refresh=${refresh} />`}
    ${clusters.filter(c => c.rows.length).map(c => html`
      <section key=${c.name}>
        <h2>${c.name}</h2>
        <${Timeline} rows=${c.rows} now=${now} keep=${keep} />
      </section>`)}
    ${scheduled > 0 && html`
      <ul class="legend">
        <li><i class="tl-done"></i>Completed</li><li><i class="tl-running"></i>Running</li><li><i class="tl-paused"></i>Paused</li>
        <li><i class="tl-error"></i>Failed</li><li><i class="tl-aborted"></i>Aborted</li><li><i class="tl-late"></i>Overdue</li><li><i class="tl-next"></i>Coming up</li>
      </ul>`}
    ${formOpen && html`<${RepairForm} formType="repair" cluster=${current} onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}`;
}
