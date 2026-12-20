// The Schedules screen (src/ui schedule-screen.jsx, schedule-list.jsx): the new-schedule form,
// then the schedules, polled every 2 s.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtRelative } from '../lib/format.js';
import { Dialog } from '../components/dialog.js';
import { Pill } from '../components/pill.js';
import { toast } from '../components/toast.js';
import { RepairForm } from './repair-form.js';
import { EditSchedule } from './schedule-edit.js';

const schedulePath = id => '/repair_schedule/' + encodeURIComponent(id);
const byNextRun = (a, b) => (a.next_activation < b.next_activation ? -1 : a.next_activation > b.next_activation ? 1 : 0);

// The state change of the toggle button (mixin.jsx StatusUpdateMixin): none for other states.
function toggle(state) {
  if (state === 'ACTIVE') return { label: 'Pause', to: 'PAUSED' };
  if (state === 'PAUSED') return { label: 'Activate', to: 'ACTIVE' };
  return null;
}

function repairType(s) {
  if (s.subrange_incremental_repair === true) return 'Subrange incremental';
  return s.incremental_repair ? 'Incremental' : 'Subrange full';
}

function TagList({ list }) {
  return html`<span class="tags">${(list || []).map(v => html`<span class="tag" key=${v}>${v}</span>`)}</span>`;
}

function ScheduleDetails({ schedule: s, onClose }) {
  const segments = s.segment_count > 0
    ? ['Global segment count', s.segment_count]
    : ['Segment count per node', s.segment_count_per_node];
  const rows = [
    ['ID', s.id],
    ['Next run', fmtDate(s.next_activation)],
    ['Owner', s.owner],
    ['Nodes', html`<${TagList} list=${s.nodes} />`],
    ['Datacenters', html`<${TagList} list=${s.datacenters} />`],
    ['Repair Type', repairType(s)],
    segments,
    ['Intensity', s.intensity],
    ['Repair threads', s.repair_thread_count],
    ['Segment timeout (mins)', s.segment_timeout],
    ['Repair parallelism', s.repair_parallelism],
    ['Pause time', s.pause_time],
    ['Creation time', fmtDate(s.creation_time)],
    ['Adaptive', s.adaptive === true ? 'true' : 'false'],
  ];
  return html`
    <${Dialog} open=${true} title=${'Schedule ' + s.keyspace_name} onClose=${onClose} className="run-details">
      <table class="details"><tbody>
        ${rows.map(([k, v]) => html`<tr key=${k}><th scope="row">${k}</th><td>${v}</td></tr>`)}
      </tbody></table>
    <//>`;
}

// Actions as schedule-list.jsx: the toggle for ACTIVE and PAUSED, Delete and Run now fire at
// once, without a confirmation (as today).
function ScheduleRow({ schedule: s, onState, onDelete, onRunNow, onEdit, onDetails }) {
  const t = toggle(s.state);
  const threshold = s.percent_unrepaired_threshold > 0 ? ` or ${s.percent_unrepaired_threshold}% unrepaired` : '';
  return html`
    <tr>
      <td><${Pill} state=${s.state} /></td>
      <td>${s.cluster_name}</td>
      <td>${s.keyspace_name}</td>
      <td><${TagList} list=${s.column_families} /></td>
      <td><${TagList} list=${s.blacklisted_tables} /></td>
      <td>${repairType(s)}</td>
      <td>${s.scheduled_days_between} days${threshold}</td>
      <td>${fmtRelative(s.next_activation)}</td>
      <td class="actions">
        <button type="button" class="button button-small" onClick=${() => onDetails(s.id)}>Details</button>
        ${t && html`<button type="button" class="button button-small button-primary" onClick=${() => onState(s, t.to)}>${t.label}</button>`}
        <button type="button" class="button button-small button-danger" onClick=${() => onDelete(s)}>Delete</button>
        <button type="button" class="button button-small" onClick=${() => onRunNow(s)}>Run now</button>
        <button type="button" class="button button-small" onClick=${() => onEdit(s.id)}>Edit</button>
      </td>
    </tr>`;
}

export function Schedules({ params }) {
  const [filter, setFilter] = useState(params.get('currentCluster') || 'all');
  const [formOpen, setFormOpen] = useState(false);
  const [detailsId, setDetailsId] = useState(null);
  const [editId, setEditId] = useState(null);

  // The old UI asks for every schedule and filters by cluster in the browser.
  const { data, error, refresh } = usePoll(() => api('GET', '/repair_schedule'), 2000, []);
  const names = usePoll(() => api('GET', '/cluster'), 2000, []);

  const call = async (method, path, opts, done) => {
    try {
      await api(method, path, opts);
      if (done) toast(done, 'success');
    } catch (err) {
      toast(err.message || 'The request failed', 'error');
    }
    refresh();
  };
  const onState = (s, to) => call('PUT', schedulePath(s.id), { query: { state: to } });
  const onDelete = s => call('DELETE', schedulePath(s.id), { query: { owner: s.owner } }, 'Schedule deleted');
  const onRunNow = async s => {
    toast('Starting repair run for schedule ' + s.id, 'info');
    try {
      await api('POST', '/repair_schedule/start/' + encodeURIComponent(s.id));
      toast(`Repair run for schedule ${s.id} will start shortly.`, 'success');
    } catch (err) {
      toast('Failed starting repair run for schedule: ' + (err.message || 'the request failed'), 'error');
    }
    refresh();
  };

  const all = Array.isArray(data) ? data.slice().sort(byNextRun) : null;
  const shown = all && all.filter(s => filter === 'all' || s.cluster_name === filter);
  const details = detailsId && all && all.find(s => s.id === detailsId);
  const editing = editId && all && all.find(s => s.id === editId);
  const clusterNames = Array.isArray(names.data) ? names.data.slice().sort() : [];
  if (filter !== 'all' && !clusterNames.includes(filter)) clusterNames.unshift(filter);

  return html`
    <div class="page-header">
      <span class="muted">${filter === 'all' ? 'All clusters' : 'Cluster ' + filter}${shown ? ` · ${shown.length} schedules` : ''}</span>
      ${!formOpen && html`<button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>New schedule</button>`}
    </div>
    ${formOpen && html`<${RepairForm} formType="schedule" cluster=${filter === 'all' ? '' : filter}
      onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}
    <div class="filters">
      <label class="inline-field" for="in_currentCluster">Filter cluster:
        <select id="in_currentCluster" value=${filter} onChange=${e => setFilter(e.target.value)}>
          <option value="all">all</option>
          ${clusterNames.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
        </select>
      </label>
    </div>
    ${error && html`<div class="alert alert-error">Could not load the schedules${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${names.error && html`<div class="alert alert-error">Could not load the clusters: ${names.error.message}</div>`}
    <section class="card runs-section">
      ${shown === null ? html`<p class="muted">Loading...</p>`
        : shown.length === 0 ? html`<p class="muted">No schedules found</p>`
        : html`
        <table class="schedules">
          <thead><tr>
            <th>State</th><th>Cluster</th><th>Keyspace</th><th>Tables</th><th>Blacklist</th>
            <th>Repair Type</th><th>Interval</th><th>Next run</th><th></th>
          </tr></thead>
          <tbody>${shown.map(s => html`<${ScheduleRow} key=${s.id} schedule=${s} onState=${onState} onDelete=${onDelete}
            onRunNow=${onRunNow} onEdit=${setEditId} onDetails=${setDetailsId} />`)}</tbody>
        </table>`}
    </section>
    ${details && html`<${ScheduleDetails} key=${details.id} schedule=${details} onClose=${() => setDetailsId(null)} />`}
    ${editing && html`<${EditSchedule} key=${editing.id} row=${editing} onClose=${() => setEditId(null)}
      onSaved=${() => { setEditId(null); toast('Schedule updated', 'success'); refresh(); }} />`}`;
}
