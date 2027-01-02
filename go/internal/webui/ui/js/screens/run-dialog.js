// One repair run, over the Repairs list: its progress around the token ring, its segments (one
// table, sortable by any column and filterable by text, token or state; a row opens the segment's
// details, with every token range it covers) and its settings.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtDate, fmtDuration } from '../lib/format.js';
import { abortSegment, setIntensity, stepRun } from '../lib/actions.js';
import { parallelism, plural, repairType, runPath, runStep, runTime, timeLeft } from '../lib/repairs.js';
import { Pill } from '../components/pill.js';
import { Menu } from '../components/menu.js';
import { Dialog } from '../components/dialog.js';
import { RunConfirm, runMenu } from './repairs.js';

// Tokens arrive as strings (api bigInts) so 64-bit values keep every digit; compare as BigInt.
const big = t => (t === null || t === undefined || t === '' ? null : BigInt(t));
const cmpVal = (x, y) => (x === y ? 0 : x === null ? 1 : y === null ? -1 : x > y ? 1 : -1);

// The old screen's group order: running, then done, then not started.
const RANK = { RUNNING: 0, STARTED: 0, DONE: 1, NOT_STARTED: 2 };
const STATES = [
  { key: '', label: 'All segments' },
  { key: 'running', label: 'Running', states: ['RUNNING', 'STARTED'] },
  { key: 'done', label: 'Done', states: ['DONE'] },
  { key: 'notstarted', label: 'Not started', states: ['NOT_STARTED'] },
];
// Abort on running, Repair again on done: the same request.
const ACTION = { RUNNING: 'Abort', STARTED: 'Abort', DONE: 'Repair again' };
const FIRST = 200; // rows drawn until asked for more: a run can have thousands of segments

const time = t => (t ? new Date(t).getTime() : null);
const duration = s => (s.startTime && s.endTime ? time(s.endTime) - time(s.startTime) : null);
const ranges = s => s.tokenRange.tokenRanges || [];
const replicaList = s => Object.entries(s.replicas || {});

const Replicas = ({ s }) => html`<span class="tags">${replicaList(s).map(([host, dc]) =>
  html`<span class="tag" key=${host}>${host + ' (' + dc + ')'}</span>`)}</span>`;

// Columns: header, sort key, cell. The rest is in the segment's details.
const COLS = [
  { name: 'ID', sort: s => s.id, cell: s => html`<span title=${s.id}>${s.id}</span>` },
  { name: 'State', sort: s => RANK[s.state] ?? 3, cell: s => html`<${Pill} state=${s.state} />` },
  { name: 'Start token', sort: s => big(s.tokenRange.baseRange.start), cell: s => s.tokenRange.baseRange.start },
  { name: 'End token', sort: s => big(s.tokenRange.baseRange.end), cell: s => s.tokenRange.baseRange.end },
  { name: 'Coordinator', sort: s => s.coordinatorHost || null, cell: s => s.coordinatorHost },
  { name: 'Failures', sort: s => s.failCount, cell: s => s.failCount || '' },
  { name: 'Started', sort: s => time(s.startTime), cell: s => fmtDate(s.startTime) },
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
    ['Failures', s.failCount],
    ['Coordinator', s.coordinatorHost],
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
      <table class="details"><tbody>${rows.map(([k, v]) => html`<tr key=${k}><th scope="row">${k}</th><td>${v}</td></tr>`)}</tbody></table>
      <h3 class="details-title">Token ranges (${ranges(s).length})</h3>
      <table class="token-ranges">
        <thead><tr><th>#</th><th>Start (exclusive)</th><th>End (inclusive)</th></tr></thead>
        <tbody>${ranges(s).map((r, i) => html`<tr key=${i}><td>${i + 1}</td><td>${r.start}</td><td>${r.end}</td></tr>`)}</tbody>
      </table>
    <//>`;
}

// RingMap is the token ring cut open, lowest token first, each cell one segment or several
// neighbours, filled as far as they are repaired.
const CELLS = 240;
function RingMap({ segments }) {
  const sorted = segments.slice().sort((a, b) => cmpVal(big(a.tokenRange.baseRange.start), big(b.tokenRange.baseRange.start)));
  const n = Math.min(CELLS, sorted.length);
  const cells = Array.from({ length: n }, (_, i) => sorted.slice(Math.floor((i * sorted.length) / n), Math.floor(((i + 1) * sorted.length) / n)));
  const done = list => list.filter(s => s.state === 'DONE').length;
  const retried = segments.filter(s => s.failCount > 0).length;
  return html`
    <figure class="ring-map">
      <div role="img" aria-label="Segments in token order, coloured by state">${cells.map((list, i) => html`<span key=${i} class=${list.some(s => RANK[s.state] === 0) ? 'running' : ''}
        title=${`From token ${list[0].tokenRange.baseRange.start}: ${done(list)} of ${list.length} repaired`}><i style=${{ height: (100 * done(list)) / list.length + '%' }}></i></span>`)}</div>
      <figcaption>The token ring, from its lowest token to its highest${retried ? `. ${plural(retried, 'segment')} needed more than one try` : ''}</figcaption>
    </figure>`;
}

function Segments({ runId }) {
  const [text, setText] = useState('');
  const [stateKey, setStateKey] = useState('');
  const [sort, setSort] = useState({ col: 'State', dir: 1 });
  const [selectedId, setSelectedId] = useState(null);
  const [all, setAll] = useState(false);
  const { data, error, refresh } = usePoll(() => api('GET', runPath(runId) + '/segments', { bigInts: true }), 30000, [runId]);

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
    ${error && html`<div class="alert">Could not load the segments${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${segments && segments.length > 0 && html`<${RingMap} segments=${segments} />`}
    <div class="filters">
      <input id="in_segmentFilter" type="search" aria-label="Filter segments" placeholder="Find an ID, host or token"
        value=${text} onInput=${e => setText(e.target.value)} />
      <select id="in_segmentState" aria-label="State" value=${stateKey} onChange=${e => setStateKey(e.target.value)}>
        ${STATES.map(st => html`<option key=${st.key} value=${st.key}>${st.label} (${count(st)})</option>`)}
      </select>
    </div>
    ${rows === null ? !error && html`<p class="muted">Loading...</p>`
      : rows.length === 0 ? html`<p class="empty">No segments match.</p>`
      : html`
      <div class="table-wrap"><table class="segments">
        <thead><tr>${COLS.map(c => html`
          <th key=${c.name} aria-sort=${sort.col === c.name ? (sort.dir > 0 ? 'ascending' : 'descending') : 'none'}>
            <button type="button" class="sort" onClick=${() => onSort(c.name)}>
              ${c.name}${sort.col === c.name ? (sort.dir > 0 ? ' ▴' : ' ▾') : ''}</button>
          </th>`)}<th><span class="sr-only">Actions</span></th></tr></thead>
        <tbody>${(all ? rows : rows.slice(0, FIRST)).map(s => html`
          <tr key=${s.id} class="clickable" tabindex="0" onClick=${() => setSelectedId(s.id)}
            onKeyDown=${e => e.key === 'Enter' && e.target === e.currentTarget && setSelectedId(s.id)}>
            ${COLS.map(c => html`<td key=${c.name}>${c.cell(s)}</td>`)}
            <td class="actions">${ACTION[s.state] && html`<button type="button" class="button"
              onClick=${async e => { e.stopPropagation(); await abortSegment(s); refresh(); }}>${ACTION[s.state]}</button>`}</td>
          </tr>`)}</tbody>
      </table></div>
      ${!all && rows.length > FIRST && html`<button type="button" class="button show-all" onClick=${() => setAll(true)}>Show all ${rows.length.toLocaleString()} segments</button>`}`}
    ${selected && html`<${SegmentDetails} key=${selected.id} s=${selected} onClose=${() => setSelectedId(null)} />`}`;
}

const METRICS = ['repairProgress', 'segmentsDone', 'segmentsTotal', 'millisSinceLastRepair']
  .map(m => 'io.cassandrareaper.service.RepairRunner.' + m);

const Tags = ({ list, none }) => (list && list.length ? html`<span class="tags">${list.map(v => html`<span class="tag" key=${v}>${v}</span>`)}</span>` : none);

// The API takes a new intensity while the run is paused or not started.
function Intensity({ run, onChange }) {
  const [value, setValue] = useState(String(run.intensity));
  if (run.state !== 'PAUSED' && run.state !== 'NOT_STARTED') {
    return html`${run.intensity}${run.state === 'RUNNING' && html` <span class="muted">Pause the repair to change it</span>`}`;
  }
  const save = async e => {
    e.preventDefault();
    if (await setIntensity(run, value)) onChange();
  };
  return html`
    <form class="inline-field" onSubmit=${save}>
      <input type="number" id=${'details_' + run.id + '_in_intensity'} aria-label="Intensity" required min="0.01" max="1" step="any"
        value=${value} onInput=${e => setValue(e.target.value)} />
      <button type="submit" class="button" disabled=${!value || Number(value) === run.intensity}>Save</button>
    </form>`;
}

function Settings({ run, onChange }) {
  const clean = v => String(v || '').replace(/[^A-Za-z0-9]/g, '');
  const rows = [
    ['Tables', html`<${Tags} list=${run.column_families} none="All tables" />`],
    ['Excluded tables', html`<${Tags} list=${run.blacklisted_tables} none="None" />`],
    ['Nodes', html`<${Tags} list=${run.nodes} none="All nodes" />`],
    ['Datacenters', html`<${Tags} list=${run.datacenters} none="All datacenters" />`],
    ['Repair type', repairType(run)],
    ['Parallelism', parallelism(run)],
    ['Intensity', html`<${Intensity} run=${run} onChange=${onChange} />`],
    ['Repair threads', run.repair_thread_count],
    ['Segment timeout', plural(run.segment_timeout, 'minute')],
    ['Adaptive schedule', run.adaptive_schedule ? 'Yes' : 'No'],
    ['Owner', run.owner],
    ['Cause', run.cause],
    ['Created', fmtDate(run.creation_time)],
    ['Started', fmtDate(run.start_time)],
    ['Paused', run.state === 'PAUSED' || run.state === 'ABORTED' ? fmtDate(run.pause_time) : ''],
    ['Ended', fmtDate(run.end_time)],
    ['Run ID', run.id],
    ['Metrics', html`<div class="metrics">${METRICS.map(m => html`
      <div key=${m}>${`${m}.${clean(run.cluster_name)}.${clean(run.keyspace_name)}.${clean(run.repair_unit_id)}`}</div>`)}</div>
      <p class="hint">Some appear only after a full run.</p>`],
  ].filter(([, v]) => v !== '' && v !== null && v !== undefined);
  return html`<table class="details"><tbody>${rows.map(([k, v]) => html`<tr key=${k}><th scope="row">${k}</th><td>${v}</td></tr>`)}</tbody></table>`;
}

export function RunDialog({ runId, onClose, onChange }) {
  const [tab, setTab] = useState('segments');
  const [asked, setAsked] = useState(null);
  const { data: run, error, refresh } = usePoll(() => api('GET', runPath(runId)), 2000, [runId]);
  const changed = () => { refresh(); onChange(); };
  const step = run && runStep(run.state);
  const menu = run ? runMenu(run, setAsked) : [];
  const facts = run && [
    `${run.segments_repaired.toLocaleString()} of ${plural(run.total_segments, 'segment')} repaired`,
    runTime(run) && ({ RUNNING: `running for ${runTime(run)}`, PAUSED: `started ${runTime(run)} ago` }[run.state] || `took ${runTime(run)}`),
    timeLeft(run).toLowerCase(),
  ].filter(Boolean).join(', ');

  return html`
    <${Dialog} open=${true} title=${run ? `Repair of ${run.keyspace_name} on ${run.cluster_name}` : 'Repair'} onClose=${onClose} className="segments-dialog">
      ${error && html`<div class="alert">Could not load the repair${run ? ' (showing the last data)' : ''}: ${error.message}</div>`}
      ${run && html`
        <div class="run-summary">
          <${Pill} state=${run.state} />
          <div><p>${facts}</p>${run.last_event && html`<p class="muted">${run.last_event}</p>`}</div>
          ${step && html`<button type="button" class="button button-primary" onClick=${async () => { await stepRun(run); changed(); }}>${step.label}</button>`}
          ${menu.length > 0 && html`<${Menu} label="More actions for this repair" items=${menu} />`}
        </div>`}
      <div class="tabs">
        ${[['segments', 'Segments'], ['settings', 'Settings']].map(([k, label]) => html`
          <button type="button" key=${k} aria-pressed=${tab === k} onClick=${() => setTab(k)}>${label}</button>`)}
      </div>
      ${tab === 'segments' ? html`<${Segments} runId=${runId} />` : run && html`<${Settings} run=${run} onChange=${changed} />`}
      ${asked && html`<${RunConfirm} run=${asked} onClose=${() => setAsked(null)} onDone=${gone => { onChange(); if (gone) onClose(); else refresh(); }} />`}
    <//>`;
}
