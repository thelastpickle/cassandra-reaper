// A run's segments (src/ui segment-list.jsx) in a modal over the Repairs list, polled every 30 s:
// one table, sortable by any column and filterable by text, token or state; a row opens the
// segment's details, with every token range it covers.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtDuration } from '../lib/format.js';
import { Pill } from '../components/pill.js';
import { toast } from '../components/toast.js';
import { Dialog } from '../components/dialog.js';

// Tokens arrive as strings (api bigInts) so 64-bit values keep every digit; compare as BigInt.
const big = t => (t === null || t === undefined || t === '' ? null : BigInt(t));
const cmpVal = (x, y) => (x === y ? 0 : x === null ? 1 : y === null ? -1 : x > y ? 1 : -1);

// The old screen's group order: running, then done, then not started.
const RANK = { RUNNING: 0, STARTED: 0, DONE: 1, NOT_STARTED: 2 };
const STATES = [
  { key: '', label: 'All states' },
  { key: 'running', label: 'Running', states: ['RUNNING', 'STARTED'] },
  { key: 'done', label: 'Done', states: ['DONE'] },
  { key: 'notstarted', label: 'Not started', states: ['NOT_STARTED'] },
];
// Abort on running, Replay on done: the same request, without a confirmation, as the old UI.
const ACTION = { RUNNING: 'Abort', STARTED: 'Abort', DONE: 'Replay' };

const time = t => (t ? new Date(t).getTime() : null);
const duration = s => (s.startTime && s.endTime ? time(s.endTime) - time(s.startTime) : null);
const ranges = s => s.tokenRange.tokenRanges || [];
const replicaList = s => Object.entries(s.replicas || {});

const Replicas = ({ s }) => html`<span class="tags">${replicaList(s).map(([host, dc]) =>
  html`<span class="tag" key=${host}>${host + ' (' + dc + ')'}</span>`)}</span>`;

// Columns: header, sort key, cell.
const COLS = [
  { name: 'ID', sort: s => s.id, cell: s => s.id },
  { name: 'Start token', sort: s => big(s.tokenRange.baseRange.start), cell: s => s.tokenRange.baseRange.start },
  { name: 'End token', sort: s => big(s.tokenRange.baseRange.end), cell: s => s.tokenRange.baseRange.end },
  { name: 'Ranges', sort: s => ranges(s).length, cell: s => ranges(s).length },
  { name: 'Replicas', sort: s => replicaList(s).map(r => r[0]).join(','), cell: s => html`<${Replicas} s=${s} />` },
  { name: 'Host', sort: s => s.coordinatorHost || null, cell: s => s.coordinatorHost },
  { name: 'State', sort: s => RANK[s.state] ?? 3, cell: s => html`<${Pill} state=${s.state} />` },
  { name: 'Fail count', sort: s => s.failCount, cell: s => s.failCount },
  { name: 'Started', sort: s => time(s.startTime), cell: s => fmtDate(s.startTime) },
  { name: 'Ended', sort: s => time(s.endTime), cell: s => fmtDate(s.endTime) },
  { name: 'Duration', sort: duration, cell: s => (duration(s) === null ? '' : fmtDuration(duration(s))) },
];

// A token range is (start, end], wrapping around the ring when end <= start.
function holds(r, t) {
  const start = BigInt(r.start);
  const end = BigInt(r.end);
  return start < end ? start < t && t <= end : t > start || t <= end;
}

// A filter that is an integer also finds the segment whose ranges hold that token.
function matches(s, text) {
  if (!text) return true;
  const t = /^-?\d+$/.test(text) ? BigInt(text) : null;
  if (t !== null && ranges(s).some(r => holds(r, t))) return true;
  const hay = [s.id, s.state, s.coordinatorHost, s.hostID, s.tokenRange.baseRange.start, s.tokenRange.baseRange.end,
    ...replicaList(s).flat(), ...ranges(s).flatMap(r => [r.start, r.end])];
  return hay.some(v => v !== null && v !== undefined && String(v).toLowerCase().includes(text.toLowerCase()));
}

function SegmentDetails({ s, onClose }) {
  const d = duration(s);
  const rows = [
    ['Segment ID', s.id],
    ['State', html`<${Pill} state=${s.state} />`],
    ['Fail count', s.failCount],
    ['Coordinator host', s.coordinatorHost],
    ['Coordinator host ID', s.hostID],
    ['Replicas', html`<${Replicas} s=${s} />`],
    ['Started', fmtDate(s.startTime)],
    ['Ended', fmtDate(s.endTime)],
    ['Duration', d === null ? '' : fmtDuration(d)],
    ['Base range', `(${s.tokenRange.baseRange.start}, ${s.tokenRange.baseRange.end}]`],
    ['Repair run ID', s.runId],
    ['Repair unit ID', s.repairUnitId],
  ];
  return html`
    <${Dialog} open=${true} title=${'Segment ' + s.id} onClose=${onClose} className="segment-details">
      <table class="details"><tbody>${rows.map(([k, v]) => html`<tr key=${k}><th>${k}</th><td>${v}</td></tr>`)}</tbody></table>
      <h3 class="details-title">Token ranges (${ranges(s).length})</h3>
      <table class="token-ranges">
        <thead><tr><th>#</th><th>Start (exclusive)</th><th>End (inclusive)</th></tr></thead>
        <tbody>${ranges(s).map((r, i) => html`<tr key=${i}><td>${i + 1}</td><td>${r.start}</td><td>${r.end}</td></tr>`)}</tbody>
      </table>
    <//>`;
}

export function SegmentsDialog({ runId, onClose }) {
  const [text, setText] = useState('');
  const [stateKey, setStateKey] = useState('');
  const [sort, setSort] = useState({ col: 'State', dir: 1 });
  const [selectedId, setSelectedId] = useState(null);
  const base = '/repair_run/' + encodeURIComponent(runId);
  const { data, error, refresh } = usePoll(() => api('GET', base + '/segments', { bigInts: true }), 30000, [runId]);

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
  const count = st => (segments ? segments.filter(s => !st.states || st.states.includes(s.state)).length : 0);
  const stateDef = STATES.find(st => st.key === stateKey);
  const col = COLS.find(c => c.name === sort.col);
  const byStart = s => big(s.tokenRange.baseRange.start);
  const rows = segments && segments
    .filter(s => (!stateDef.states || stateDef.states.includes(s.state)) && matches(s, text.trim()))
    .sort((a, b) => cmpVal(col.sort(a), col.sort(b)) * sort.dir || cmpVal(byStart(a), byStart(b)));
  const selected = selectedId && segments && segments.find(s => s.id === selectedId);
  const onSort = name => setSort(sort.col === name ? { col: name, dir: -sort.dir } : { col: name, dir: 1 });

  return html`
    <${Dialog} open=${true} title=${'Segments of repair run ' + runId} onClose=${onClose} className="segments-dialog">
      ${error && html`<div class="alert alert-error">Could not load the segments${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
      <div class="filters">
        <input id="in_segmentFilter" type="search" placeholder="Filter by ID, host, replica or token..."
          value=${text} onInput=${e => setText(e.target.value)} />
        <select id="in_segmentState" value=${stateKey} onChange=${e => setStateKey(e.target.value)}>
          ${STATES.map(st => html`<option key=${st.key} value=${st.key}>${st.label} (${count(st)})</option>`)}
        </select>
        ${rows && html`<span class="muted">${rows.length} of ${segments.length} segments</span>`}
      </div>
      ${rows === null ? html`<p class="muted">${error ? '' : 'Loading...'}</p>`
        : rows.length === 0 ? html`<p class="muted">No segments match</p>`
        : html`
        <table class="segments">
          <thead><tr>${COLS.map(c => html`
            <th key=${c.name} aria-sort=${sort.col === c.name ? (sort.dir > 0 ? 'ascending' : 'descending') : 'none'}>
              <button type="button" class="sort" onClick=${() => onSort(c.name)}>
                ${c.name}${sort.col === c.name ? (sort.dir > 0 ? ' ▴' : ' ▾') : ''}</button>
            </th>`)}<th></th></tr></thead>
          <tbody>${rows.map(s => html`
            <tr key=${s.id} class="clickable" tabindex="0" onClick=${() => setSelectedId(s.id)}
              onKeyDown=${e => e.key === 'Enter' && e.target === e.currentTarget && setSelectedId(s.id)}>
              ${COLS.map(c => html`<td key=${c.name}>${c.cell(s)}</td>`)}
              <td class="actions">${ACTION[s.state] && html`<button type="button" class="button button-small button-danger"
                onClick=${e => { e.stopPropagation(); onAction(s); }}>${ACTION[s.state]}</button>`}</td>
            </tr>`)}</tbody>
        </table>`}
      ${selected && html`<${SegmentDetails} key=${selected.id} s=${selected} onClose=${() => setSelectedId(null)} />`}
    <//>`;
}
