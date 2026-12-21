// The Segments screen (src/ui segment-list.jsx): a run's segments in three groups, Running,
// Done and Not started, polled every 30 s.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtDuration } from '../lib/format.js';
import { Pill } from '../components/pill.js';
import { toast } from '../components/toast.js';

const cmp = (get, dir) => (a, b) => {
  const x = get(a);
  const y = get(b);
  return (x > y ? 1 : x < y ? -1 : 0) * dir;
};

// Each group: its states, row order, columns (as the old tables, in the spec's order) and the
// action its rows offer (Abort on running, Replay on done; the old UI sends the same abort
// request for both, without a confirmation).
const GROUPS = [
  { key: 'running', title: 'Running', empty: 'No running segments found', open: true, action: 'Abort',
    states: ['RUNNING', 'STARTED'], sort: cmp(s => s.startTime, -1),
    cols: ['ID', 'Start token', 'End token', 'Replicas', 'Host', 'State', 'Fail count', 'Started'] },
  { key: 'done', title: 'Done', empty: 'No segment done yet', open: true, action: 'Replay',
    states: ['DONE'], sort: cmp(s => s.endTime, -1),
    cols: ['ID', 'Start token', 'End token', 'Replicas', 'Host', 'State', 'Fail count', 'Started', 'Ended', 'Duration'] },
  { key: 'notstarted', title: 'Not started', empty: 'No more segment to process', open: true, action: null,
    states: ['NOT_STARTED'], sort: cmp(s => s.tokenRange.start, 1),
    cols: ['ID', 'Start token', 'End token', 'Replicas', 'State', 'Fail count'] },
];

function cell(col, s) {
  switch (col) {
    case 'ID': return s.id;
    case 'Start token': return s.tokenRange.baseRange.start;
    case 'End token': return s.tokenRange.baseRange.end;
    case 'Replicas': return html`<span class="tags">${Object.keys(s.replicas || {}).map(r =>
      html`<span class="tag" key=${r}>${r + ' (' + s.replicas[r] + ')'}</span>`)}</span>`;
    case 'Host': return s.coordinatorHost;
    case 'State': return html`<${Pill} state=${s.state} />`;
    case 'Fail count': return s.failCount;
    case 'Started': return fmtDate(s.startTime);
    case 'Ended': return fmtDate(s.endTime);
    case 'Duration': return fmtDuration(new Date(s.endTime) - new Date(s.startTime));
    default: return '';
  }
}

function Group({ group, segments, open, onToggle, onAction }) {
  const rows = segments && segments.filter(s => group.states.includes(s.state)).sort(group.sort);
  return html`
    <section class="card runs-section">
      <button type="button" class="section-toggle" aria-expanded=${open} onClick=${onToggle}>
        ${group.title} ${rows ? html`<span class="muted">(${rows.length || '-'})</span>` : ''} ${open ? '▴' : '▾'}
      </button>
      ${open && (rows === null ? html`<p class="muted">Loading...</p>`
        : rows.length === 0 ? html`<p class="muted">${group.empty}</p>`
        : html`
        <table class="segments">
          <thead><tr>${group.cols.map(c => html`<th key=${c}>${c}</th>`)}${group.action && html`<th></th>`}</tr></thead>
          <tbody>${rows.map(s => html`
            <tr key=${s.id}>
              ${group.cols.map(c => html`<td key=${c}>${cell(c, s)}</td>`)}
              ${group.action && html`<td class="actions"><button type="button" class="button button-small button-danger"
                onClick=${() => onAction(s)}>${group.action}</button></td>`}
            </tr>`)}</tbody>
        </table>`)}
    </section>`;
}

export function Segments({ args }) {
  const runId = args[0];
  const [open, setOpen] = useState({ running: true, done: true, notstarted: true });
  const base = '/repair_run/' + encodeURIComponent(runId);
  const { data, error, refresh } = usePoll(() => api('GET', base + '/segments'), 30000, [runId]);

  const onAction = async s => {
    toast('Aborting segment ' + s.id, 'info');
    try {
      await api('POST', `/repair_run/${encodeURIComponent(s.runId)}/segments/abort/${encodeURIComponent(s.id)}`);
      toast('Successfully aborted segment ' + s.id, 'success');
    } catch (err) {
      // A 401 is already on its way to login (api.js): no toast of its body.
      if (err.status !== 401) toast(`Failed aborting segment ${s.id} : ${err.message || 'The request failed'}`, 'error');
    }
    refresh();
  };

  const segments = Array.isArray(data) ? data : null;
  return html`
    <div class="page-header"><span class="muted">Segments of repair run ${runId}</span></div>
    ${error && html`<div class="alert alert-error">Could not load the segments${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${GROUPS.map(g => html`<${Group} key=${g.key} group=${g} segments=${segments} open=${open[g.key]}
      onToggle=${() => setOpen({ ...open, [g.key]: !open[g.key] })} onAction=${onAction} />`)}`;
}
