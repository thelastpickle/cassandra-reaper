// The Schedules screen: what is repaired, how often, how the last repair went and when the next is.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtRelative } from '../lib/format.js';
import { hashFor, navigate } from '../lib/router.js';
import { activateSchedule, deleteSchedule, pauseSchedule, runNow } from '../lib/actions.js';
import { historyStart, loadRuns, parallelism, plural, repairType, scheduleHealth, scopeText, serverNow } from '../lib/repairs.js';
import { Confirm } from '../components/confirm.js';
import { Dialog } from '../components/dialog.js';
import { Menu } from '../components/menu.js';
import { Pill } from '../components/pill.js';
import { Axis, healthStatus, Legend, Track } from '../components/timeline.js';
import { toast } from '../components/toast.js';
import { RepairForm } from './repair-form.js';
import { EditSchedule } from './schedule-edit.js';

const RUNS = 100;
const byNextRun = (a, b) => (a.next_activation < b.next_activation ? -1 : a.next_activation > b.next_activation ? 1 : 0);

const Tags = ({ list, none }) => (list && list.length ? html`<span class="tags">${list.map(v => html`<span class="tag" key=${v}>${v}</span>`)}</span>` : none);

function interval(s) {
  const days = s.scheduled_days_between;
  const threshold = s.percent_unrepaired_threshold > 0 ? `${s.percent_unrepaired_threshold}% unrepaired` : '';
  return [days === 1 ? 'Every day' : days > 0 ? `Every ${days} days` : '', threshold && (days > 0 ? 'or at ' : 'At ') + threshold];
}

function ScheduleDetails({ schedule: s, onClose, onEdit }) {
  const rows = [
    ['State', html`<${Pill} state=${s.state} />`],
    ['Runs', interval(s).filter(Boolean).join(' ')],
    ['Next run', s.state === 'ACTIVE' ? fmtDate(s.next_activation) : 'None while the schedule is paused'],
    ['Tables', html`<${Tags} list=${s.column_families} none="All tables" />`],
    ['Excluded tables', html`<${Tags} list=${s.blacklisted_tables} none="None" />`],
    ['Nodes', html`<${Tags} list=${s.nodes} none="All nodes" />`],
    ['Datacenters', html`<${Tags} list=${s.datacenters} none="All datacenters" />`],
    ['Repair type', repairType(s)],
    ['Parallelism', parallelism(s)],
    ['Intensity', s.intensity],
    ['Segments per node', s.segment_count_per_node],
    ['Repair threads', s.repair_thread_count],
    ['Segment timeout', plural(s.segment_timeout, 'minute')],
    ['Adaptive', s.adaptive ? 'On' : 'Off'],
    ['Owner', s.owner],
    ['Created', fmtDate(s.creation_time)],
    ['Paused', s.state === 'PAUSED' ? fmtDate(s.pause_time) : ''],
    ['Schedule ID', s.id],
  ].filter(([, v]) => v !== '' && v !== null && v !== undefined);
  return html`
    <${Dialog} open=${true} title=${`Schedule of ${s.keyspace_name} on ${s.cluster_name}`} onClose=${onClose} className="schedule-details">
      <table class="details"><tbody>
        ${rows.map(([k, v]) => html`<tr key=${k}><th scope="row">${k}</th><td>${v}</td></tr>`)}
      </tbody></table>
      <div class="form-actions"><button type="button" class="button button-primary" onClick=${onEdit}>Edit</button></div>
    <//>`;
}

// A schedule and, under it, its timeline once the runs are read.
function ScheduleRow({ schedule: s, status, track, href, act, onDelete, onEdit }) {
  const [every, threshold] = interval(s);
  const active = s.state === 'ACTIVE';
  return html`
    <tbody>
    <tr>
      <td><${Pill} state=${s.state} /></td>
      <td><a class="row-link" href=${href}>${s.keyspace_name}</a><span class="sub">${s.cluster_name}</span></td>
      <td class="wide-only">${scopeText(s)}<span class="sub">${repairType(s)}</span></td>
      <td class="wide-only">${every || threshold}<span class="sub">${every && threshold}</span></td>
      <td>${status && html`<span class=${'pill pill-' + status[0]}>${status[1]}</span>`}</td>
      <td class="wide-only">${active ? html`${fmtRelative(s.next_activation)}<span class="sub">${fmtDate(s.next_activation)}</span>` : 'None'}</td>
      <td class="actions">
        <button type="button" class="button" onClick=${() => act(runNow, s)}>Run now</button>
        <${Menu} label=${`More actions for ${s.keyspace_name}`} items=${[
          { label: 'Edit', onSelect: () => onEdit(s.id) },
          active ? { label: 'Pause', onSelect: () => act(pauseSchedule, s) } : { label: 'Activate', onSelect: () => act(activateSchedule, s) },
          { label: 'Delete', danger: true, onSelect: () => onDelete(s) },
        ]} />
      </td>
    </tr>
    <tr class="tl-under"><td colspan="7">${track ? html`<${Track} ...${track} />` : html`<div class="tl-track"></div>`}</td></tr>
    </tbody>`;
}

// The hash parameter open holds the id of the schedule whose details show.
export function Schedules({ params }) {
  const current = params.get('currentCluster') || '';
  const openId = params.get('open');
  const keep = { currentCluster: current };
  const [formOpen, setFormOpen] = useState(false);
  const [editId, setEditId] = useState(null);
  const [deleting, setDeleting] = useState(null);

  const { data, error, refresh } = usePoll(() => api('GET', '/repair_schedule'), 2000, []);
  const { data: runs, refresh: refreshRuns } = usePoll(() => loadRuns(current, RUNS), 10000, [current]);
  const act = async (fn, s) => { await fn(s); refresh(); refreshRuns(); };

  const all = Array.isArray(data) ? data.slice().sort(byNextRun) : null;
  const shown = all && all.filter(s => !current || s.cluster_name === current);
  const details = openId && all && all.find(s => s.id === openId);
  const editing = editId && all && all.find(s => s.id === editId);
  const now = serverNow(runs);
  const byCluster = name => runs.filter(r => r.cluster_name === name);
  const track = s => {
    if (!runs) return null;
    const mine = byCluster(s.cluster_name);
    const since = historyStart(mine, RUNS);
    return { s, since, now, keep, health: scheduleHealth(s, mine, now, since) };
  };
  const status = s => {
    if (!runs) return null;
    const mine = byCluster(s.cluster_name);
    const health = scheduleHealth({ ...s, state: 'ACTIVE' }, mine, now, historyStart(mine, RUNS));
    // A paused schedule is not late, and its pause has its own column.
    if (health.kind === 'new' || (s.state !== 'ACTIVE' && health.kind === 'overdue')) {
      return health.last ? healthStatus({ ...health, kind: 'ok' }, now, s) : ['neutral', 'Never run'];
    }
    return healthStatus(health, now, s);
  };

  return html`
    <div class="page-header">
      <h1>Schedules</h1>
      <button type="button" class="button button-primary" onClick=${() => setFormOpen(true)}>New schedule</button>
    </div>
    ${error && html`<div class="alert">Could not load the schedules${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${!shown ? !error && html`<p class="muted">Loading...</p>`
      : !shown.length ? html`<p class="empty">No schedules yet. Add one for each keyspace, so that it is repaired regularly.</p>`
      : html`
      <div class="table-wrap"><table class="schedules">
        <thead><tr>
          <th>State</th><th>Keyspace</th><th class="wide-only">Covers</th><th class="wide-only">Repeats</th>
          <th>Last repair</th><th class="wide-only">Next run</th><th><span class="sr-only">Actions</span></th>
        </tr><tr class="tl-scale" aria-hidden="true"><td colspan="7"><${Axis} /></td></tr></thead>
        ${shown.map(s => html`<${ScheduleRow} key=${s.id} schedule=${s} status=${status(s)} track=${track(s)} act=${act}
          href=${hashFor('/schedules', { ...keep, open: s.id })} onDelete=${setDeleting} onEdit=${setEditId} />`)}
      </table></div>
      <${Legend} />`}
    ${formOpen && html`<${RepairForm} formType="schedule" cluster=${current}
      onDone=${() => { setFormOpen(false); refresh(); }} onCancel=${() => setFormOpen(false)} />`}
    ${details && html`<${ScheduleDetails} key=${details.id} schedule=${details} onClose=${() => navigate(hashFor('/schedules', keep))}
      onEdit=${() => { navigate(hashFor('/schedules', keep)); setEditId(details.id); }} />`}
    ${editing && html`<${EditSchedule} key=${editing.id} row=${editing} onClose=${() => setEditId(null)}
      onSaved=${() => { setEditId(null); toast('Schedule saved', 'success'); refresh(); }} />`}
    ${deleting && html`
      <${Confirm} title="Delete this schedule?" action="Delete schedule" onClose=${() => setDeleting(null)} onConfirm=${() => act(deleteSchedule, deleting)}>
        <p>${deleting.keyspace_name} on ${deleting.cluster_name} will no longer be repaired automatically. Past repairs stay in the history.</p>
      <//>`}`;
}
