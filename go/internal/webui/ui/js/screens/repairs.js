// The Repairs screen: every run in one table, active ones first, filtered by state.
import { html, useState } from '../vendor/preact-htm.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate } from '../lib/format.js';
import { hashFor, navigate } from '../lib/router.js';
import { abortRun, deleteRun, stepRun } from '../lib/actions.js';
import { ACTIVE, loadRuns, repairType, runStep, runTime, scopeText, timeLeft } from '../lib/repairs.js';
import { Confirm } from '../components/confirm.js';
import { Menu } from '../components/menu.js';
import { Pill } from '../components/pill.js';
import { Progress } from '../components/progress.js';
import { RepairForm } from './repair-form.js';
import { RunDialog } from './run-dialog.js';

const LIMITS = [25, 50, 100];
const FILTERS = [
  { key: '', label: 'All', has: () => true },
  { key: 'active', label: 'Active', has: r => ACTIVE.includes(r.state) },
  { key: 'failed', label: 'Failed', has: r => r.state === 'ERROR' },
  { key: 'done', label: 'Done', has: r => r.state === 'DONE' },
  { key: 'aborted', label: 'Aborted', has: r => r.state === 'ABORTED' },
];

// RunConfirm asks before ending (a paused run) or deleting a run. An aborted run cannot be resumed.
export function RunConfirm({ run, onClose, onDone }) {
  const abort = run.state === 'PAUSED';
  const on = `${run.keyspace_name} on ${run.cluster_name}`;
  return html`
    <${Confirm} title=${abort ? 'Abort this repair?' : 'Delete this repair?'} action=${abort ? 'Abort repair' : 'Delete repair'}
      onClose=${onClose} onConfirm=${async () => { if (await (abort ? abortRun(run) : deleteRun(run))) onDone(!abort); }}>
      <p>${abort
        ? `The repair of ${on} stops for good at ${run.segments_repaired} of ${run.total_segments} segments. You cannot resume it later.`
        : `This removes the repair of ${on} and its segments from Reaper's history. Your data is not touched.`}</p>
    <//>`;
}

export function runMenu(run, ask) {
  if (run.state === 'RUNNING') return [];
  return [{ label: run.state === 'PAUSED' ? 'Abort' : 'Delete', danger: true, onSelect: () => ask(run) }];
}

function RunRow({ run, keep, onStep, onAsk }) {
  const href = hashFor(`/repairs/${encodeURIComponent(run.id)}/segments`, keep);
  const step = runStep(run.state);
  const more = [{ label: 'View segments', onSelect: () => navigate(href) }, ...runMenu(run, onAsk)];
  return html`
    <tr>
      <td><${Pill} state=${run.state} /></td>
      <td><a class="row-link" href=${href}>${run.keyspace_name}</a><span class="sub">${run.cluster_name}</span></td>
      <td class="wide-only">${scopeText(run)}<span class="sub">${repairType(run)}</span></td>
      <td><${Progress} value=${run.segments_repaired} max=${run.total_segments} state=${run.state}
          label=${`${run.segments_repaired} of ${run.total_segments} segments repaired`} />
        <span class="sub">${run.segments_repaired.toLocaleString()} of ${run.total_segments.toLocaleString()}</span></td>
      <td class="wide-only">${fmtDate(run.start_time)}</td>
      <td class="wide-only">${runTime(run)}<span class="sub">${timeLeft(run)}</span></td>
      <td class="actions">
        ${step && html`<button type="button" class="button" onClick=${() => onStep(run)}>${step.label}</button>`}
        <${Menu} label=${`More actions for ${run.keyspace_name}`} items=${more} />
      </td>
    </tr>`;
}

// segmentsOf: a run id from #/repairs/<id>/segments, which opens over the list.
export function Repairs({ params, segmentsOf }) {
  const current = params.get('currentCluster') || '';
  const show = params.get('show') || '';
  const keep = { currentCluster: current, show };
  const [limit, setLimit] = useState(LIMITS[0]);
  const [formOpen, setFormOpen] = useState(false);
  const [asked, setAsked] = useState(null);
  // Every cluster is its own request: poll less often when showing them all.
  const { data, error, refresh } = usePoll(() => loadRuns(current, limit), current ? 2000 : 5000, [current, limit]);

  const filter = FILTERS.find(f => f.key === show) || FILTERS[0];
  const shown = data && data.filter(filter.has);
  const onStep = async run => { await stepRun(run); refresh(); };

  return html`
    <div class="page-header">
      <h1>Repairs</h1>
      <button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>Start a new repair</button>
    </div>
    <div class="filters">
      <nav class="tabs" aria-label="Filter by state">${FILTERS.map(f => html`
        <a key=${f.key} href=${hashFor('/repairs', { currentCluster: current, show: f.key })} aria-current=${f === filter ? 'true' : undefined}>
          ${f.label}${data && html` <span>${data.filter(f.has).length}</span>`}</a>`)}</nav>
      <label for="in_numberOfElementsToDisplay">Latest
        <select id="in_numberOfElementsToDisplay" value=${limit} onChange=${e => setLimit(Number(e.target.value))}>
          ${LIMITS.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
        </select> ${current ? 'repairs' : 'per cluster'}
      </label>
    </div>
    ${error && html`<div class="alert">Could not load the repairs${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${!shown ? !error && html`<p class="muted">Loading...</p>`
      : !shown.length ? html`<p class="empty">${data.length ? `No ${filter.label.toLowerCase()} repairs among the latest ones.`
        : 'No repairs yet. Start one now, or add a schedule to repair regularly.'}</p>`
      : html`
      <div class="table-wrap"><table class="runs">
        <thead><tr>
          <th>State</th><th>Keyspace</th><th class="wide-only">Covers</th><th>Segments repaired</th>
          <th class="wide-only">Started</th><th class="wide-only">Duration</th><th><span class="sr-only">Actions</span></th>
        </tr></thead>
        <tbody>${shown.map(r => html`<${RunRow} key=${r.id} run=${r} keep=${keep} onStep=${onStep} onAsk=${setAsked} />`)}</tbody>
      </table></div>`}
    ${formOpen && html`<${RepairForm} formType="repair" cluster=${current} onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}
    ${asked && html`<${RunConfirm} run=${asked} onClose=${() => setAsked(null)} onDone=${refresh} />`}
    ${segmentsOf && html`<${RunDialog} key=${segmentsOf} runId=${segmentsOf} onChange=${refresh} onClose=${() => navigate(hashFor('/repairs', keep))} />`}`;
}
