// The Repairs screen (src/ui repair-screen.jsx, repair-list.jsx): the new-run form, then the
// runs split into Running and Done, polled every 2 s.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtRelative } from '../lib/format.js';
import { hashFor, navigate } from '../lib/router.js';
import { Dialog } from '../components/dialog.js';
import { Pill } from '../components/pill.js';
import { Progress } from '../components/progress.js';
import { toast } from '../components/toast.js';
import { RepairForm } from './repair-form.js';

const ACTIVE = ['RUNNING', 'PAUSED', 'NOT_STARTED'];
const LIMITS = [10, 25, 50, 100];
const METRICS = ['repairProgress', 'segmentsDone', 'segmentsTotal', 'millisSinceLastRepair']
  .map(m => 'io.cassandrareaper.service.RepairRunner.' + m);

const byDesc = key => (a, b) => (a[key] < b[key] ? 1 : a[key] > b[key] ? -1 : 0);
const runPath = id => '/repair_run/' + encodeURIComponent(id);

// The state change the start/pause/resume button asks for (mixin.jsx StatusUpdateMixin).
function toggle(state) {
  if (state === 'RUNNING') return { label: 'Pause', to: 'PAUSED' };
  if (state === 'PAUSED') return { label: 'Resume', to: 'RUNNING' };
  if (state === 'NOT_STARTED') return { label: 'Start', to: 'RUNNING' };
  return null;
}

function eta(run) {
  if (run.state !== 'RUNNING' && run.state !== 'PAUSED') return '';
  if (!run.total_segments || (100 * run.segments_repaired) / run.total_segments < 5) return 'TBD';
  return fmtRelative(run.estimated_time_of_arrival, run.current_time);
}

function Tables({ list }) {
  const tables = (list || []).slice().sort();
  const label = (tables.length || 'All') + ' table' + (tables.length === 1 ? '' : 's');
  return html`<span class="tag" title=${tables.join('\n')}>${label}</span>`;
}

function TagList({ list }) {
  return html`<span class="tags">${(list || []).map(v => html`<span class="tag" key=${v}>${v}</span>`)}</span>`;
}

function repairType(run) {
  if (run.subrange_incremental_repair) return 'Subrange incremental';
  return run.incremental_repair ? 'Incremental' : 'Subrange full';
}

function RunDetails({ run, onClose, onIntensity }) {
  const [intensity, setIntensity] = useState(String(run.intensity));
  const s = run.state;
  const ended = run.end_time && !ACTIVE.includes(s) ? fmtDate(s === 'ABORTED' ? run.pause_time : run.end_time) : '';
  const paused = run.pause_time && s !== 'RUNNING' && s !== 'NOT_STARTED' ? fmtDate(run.pause_time) : '';
  const clean = v => String(v || '').replace(/[^A-Za-z0-9]/g, '');
  const rows = [
    ['ID', run.id],
    ['Owner', run.owner],
    ['Cause', run.cause],
    ['Last event', run.last_event],
    ['Start time', fmtDate(run.start_time)],
    ['End time', ended],
    ['Pause time', paused],
    ['Duration', run.duration],
    ['Segment count', run.total_segments],
    ['Segment repaired', run.segments_repaired],
    ['Intensity', s === 'PAUSED'
      ? html`<input type="number" id=${'details_' + run.id + '_in_intensity'} min="0" max="1" step="any" value=${intensity}
          placeholder="repair intensity" onInput=${e => setIntensity(e.target.value)}
          onChange=${e => onIntensity(run, e.target.value)} />`
      : run.intensity],
    ['Repair parallelism', run.repair_parallelism],
    ['Repair Type', repairType(run)],
    ['Repair threads', run.repair_thread_count],
    ['Segment timeout (mins)', run.segment_timeout],
    ['Tables', html`<${TagList} list=${run.column_families} />`],
    ['Nodes', html`<${TagList} list=${run.nodes} />`],
    ['Datacenters', html`<${TagList} list=${run.datacenters} />`],
    ['Blacklist', html`<${TagList} list=${run.blacklisted_tables} />`],
    ['Creation time', fmtDate(run.creation_time)],
    ['Available metrics (can require a full run before appearing)', html`<div class="metrics">${METRICS.map(m => html`
      <div key=${m}>${`${m}.${clean(run.cluster_name)}.${clean(run.keyspace_name)}.${clean(run.repair_unit_id)}`}</div>`)}</div>`],
    ['Adaptive Schedule', run.adaptive_schedule ? 'true' : 'false'],
  ];
  return html`
    <${Dialog} open=${true} title=${'Repair run ' + run.keyspace_name} onClose=${onClose} className="run-details">
      <table class="details"><tbody>
        ${rows.map(([k, v]) => html`<tr key=${k}><th scope="row">${k}</th><td>${v}</td></tr>`)}
      </tbody></table>
    <//>`;
}

function RunRow({ run, onState, onAsk, onDetails, keep }) {
  const t = run.state === 'ABORTED' ? null : toggle(run.state);
  const destructive = run.state === 'RUNNING' || run.state === 'PAUSED' ? 'Abort' : 'Delete';
  return html`
    <tr>
      <td><${Pill} state=${run.state} /></td>
      <td>${run.cluster_name}</td>
      <td>${run.keyspace_name}</td>
      <td><${Tables} list=${run.column_families} /></td>
      <td><div class="repaired"><${Progress} value=${run.segments_repaired} max=${run.total_segments}
        label=${`${run.segments_repaired} / ${run.total_segments}`} /><span class="muted">${run.segments_repaired} / ${run.total_segments}</span></div></td>
      <td>${fmtDate(run.start_time)}</td>
      <td>${run.duration}</td>
      <td>${eta(run)}</td>
      <td class="actions">
        <button type="button" class="button button-small" onClick=${() => onDetails(run.id)}>Details</button>
        <button type="button" class="button button-small"
          onClick=${() => navigate(hashFor('/repairs/' + encodeURIComponent(run.id) + '/segments', keep))}>View segments</button>
        ${t && html`<button type="button" class="button button-small button-primary" onClick=${() => onState(run, t.to)}>${t.label}</button>`}
        <button type="button" class="button button-small button-danger" onClick=${() => onAsk(run, destructive)}>${destructive}</button>
      </td>
    </tr>`;
}

function Section({ title, open, onToggle, runs, empty, ...rowProps }) {
  return html`
    <section class="card runs-section">
      <button type="button" class="section-toggle" aria-expanded=${open} onClick=${onToggle}>
        ${title} ${runs ? html`<span class="muted">(${runs.length})</span>` : ''} ${open ? '▴' : '▾'}
      </button>
      ${open && (runs === null ? html`<p class="muted">Loading...</p>`
        : runs.length === 0 ? html`<p class="muted">${empty}</p>`
        : html`
        <table class="runs">
          <thead><tr>
            <th>State</th><th>Cluster</th><th>Keyspace</th><th>Tables</th><th>Repaired</th>
            <th>Start</th><th>Duration</th><th>ETA</th><th></th>
          </tr></thead>
          <tbody>${runs.map(r => html`<${RunRow} key=${r.id} run=${r} ...${rowProps} />`)}</tbody>
        </table>`)}
    </section>`;
}

export function Repairs({ params }) {
  const current = params.get('currentCluster') || '';
  const keep = current ? { currentCluster: current } : {};
  const [limit, setLimit] = useState(10);
  const [formOpen, setFormOpen] = useState(false);
  const [runningOpen, setRunningOpen] = useState(true);
  const [doneOpen, setDoneOpen] = useState(false);
  const [detailsId, setDetailsId] = useState(null);
  const [ask, setAsk] = useState(null); // {run, action: 'Abort' | 'Delete'}

  const { data, error, refresh } = usePoll(
    () => api('GET', '/repair_run', { query: { cluster_name: current || 'all', limit } }), 2000, [current, limit]);

  const call = async (method, path, opts, done) => {
    try {
      await api(method, path, opts);
      if (done) toast(done, 'success');
    } catch (err) {
      toast(err.message || 'The request failed', 'error');
    }
    refresh();
  };
  const onState = (run, to) => call('PUT', `${runPath(run.id)}/state/${encodeURIComponent(to)}`);
  const onIntensity = (run, value) => {
    if (value === '') return;
    call('PUT', `${runPath(run.id)}/intensity/${encodeURIComponent(value)}`, undefined, 'Intensity updated');
  };
  const confirm = () => {
    const { run, action } = ask;
    setAsk(null);
    if (action === 'Abort') call('PUT', `${runPath(run.id)}/state/ABORTED`, undefined, 'Repair run aborted');
    else call('DELETE', runPath(run.id), { query: { owner: run.owner } }, 'Repair run deleted');
  };

  const all = Array.isArray(data) ? data.filter(r => !current || r.cluster_name === current) : null;
  const running = all && all.filter(r => ACTIVE.includes(r.state)).sort(byDesc('start_time'));
  const done = all && all.filter(r => !ACTIVE.includes(r.state)).sort(byDesc('end_time')).slice(0, limit);
  const details = detailsId && all && all.find(r => r.id === detailsId);
  const rowProps = { onState, onAsk: (run, action) => setAsk({ run, action }), onDetails: setDetailsId, keep };

  return html`
    <div class="page-header">
      <span class="muted">${current ? 'Cluster ' + current : 'All clusters'}${all ? ` · ${all.length} runs` : ''}</span>
      ${!formOpen && html`<button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>Start a new repair</button>`}
    </div>
    ${formOpen && html`<${RepairForm} formType="repair" cluster=${current}
      onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}
    <div class="filters">
      <label class="inline-field" for="in_numberOfElementsToDisplay">Display
        <select id="in_numberOfElementsToDisplay" value=${limit} onChange=${e => setLimit(Number(e.target.value))}>
          ${LIMITS.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
        </select>
      </label>
    </div>
    ${error && html`<div class="alert alert-error">Could not load the repair runs${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    <${Section} title="Running" open=${runningOpen} onToggle=${() => setRunningOpen(!runningOpen)} runs=${running}
      empty="No running repair runs found" ...${rowProps} />
    <${Section} title="Done" open=${doneOpen} onToggle=${() => setDoneOpen(!doneOpen)} runs=${done}
      empty="No past repair runs found" ...${rowProps} />
    ${details && html`<${RunDetails} key=${details.id} run=${details} onClose=${() => setDetailsId(null)} onIntensity=${onIntensity} />`}
    <${Dialog} open=${ask !== null} title=${ask ? ask.action + ' repair run' : ''} onClose=${() => setAsk(null)}>
      ${ask && html`
        <p>${ask.action === 'Abort'
          ? `Abort the repair run of ${ask.run.keyspace_name} on ${ask.run.cluster_name}? An aborted run cannot be resumed.`
          : `Delete the repair run of ${ask.run.keyspace_name} on ${ask.run.cluster_name}? Its segments are removed too.`}</p>
        <div class="form-actions">
          <button type="button" class="button button-danger" onClick=${confirm}>${ask.action}</button>
          <button type="button" class="button button-ghost" onClick=${() => setAsk(null)}>Cancel</button>
        </div>`}
    <//>`;
}
