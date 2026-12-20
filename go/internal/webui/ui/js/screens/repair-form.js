// The new repair run / new schedule form (src/ui repair-form.jsx), shared by the Repairs
// (formType 'repair') and Schedules (formType 'schedule') screens.
import { html, useState, useEffect } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { utcMinute, localMinute } from '../lib/format.js';
import { Dialog } from '../components/dialog.js';
import { TagInput } from '../components/tag-input.js';
import { toast } from '../components/toast.js';

// buildRepairParams maps the form state to the query parameters of POST /repair_run or
// POST /repair_schedule, exactly as repair-form.jsx _onAdd does. Multi-value fields are arrays
// in the state and comma-joined here; startTime is a Date or a local YYYY-MM-DDTHH:mm string.
export function buildRepairParams(state, formType) {
  const join = v => (Array.isArray(v) ? v.join(',') : v || '');
  const repair = {
    clusterName: state.clusterName,
    keyspace: state.keyspace,
    owner: state.owner,
  };
  if (formType === 'schedule') {
    repair.scheduleTriggerTime = utcMinute(state.startTime);
    repair.scheduleDaysBetween = state.intervalDays;
  }
  if (join(state.tables)) repair.tables = join(state.tables);
  if (state.segments) repair.segmentCountPerNode = state.segments;
  if (state.parallelism) repair.repairParallelism = state.parallelism;
  if (state.intensity) repair.intensity = state.intensity;
  if (state.cause) repair.cause = state.cause;
  repair.incrementalRepair = 'false';
  if (state.repairType === 'incremental_subrange') {
    repair.incrementalRepair = 'true';
    repair.subrangeIncrementalRepair = 'true';
    repair.repairParallelism = 'PARALLEL';
  }
  if (state.repairType === 'incremental') {
    repair.incrementalRepair = 'true';
    repair.repairParallelism = 'PARALLEL';
  }
  if (join(state.nodes)) repair.nodes = join(state.nodes);
  if (join(state.datacenters)) repair.datacenters = join(state.datacenters);
  if (join(state.blacklistedTables)) repair.blacklistedTables = join(state.blacklistedTables);
  if (state.repairThreadCount && Number(state.repairThreadCount) > 0) repair.repairThreadCount = String(state.repairThreadCount);
  repair.force = state.force ? String(state.force) : 'false';
  if (state.timeout) repair.timeout = state.timeout;
  repair.adaptive = state.adaptive ? String(state.adaptive) : 'false';
  repair.percentUnrepairedThreshold = state.percentUnrepairedThreshold ? String(state.percentUnrepairedThreshold) : '-1';
  return repair;
}

// formValid is repair-form.jsx _checkValidity: cluster, keyspace and owner; for a schedule a
// start time and an interval; nodes and datacenters not both.
export function formValid(state, formType) {
  return Boolean(state.clusterName && state.keyspace && state.owner.trim()
    && (formType !== 'schedule' || (state.startTime && state.intervalDays))
    && !(state.nodes.length && state.datacenters.length));
}

function initialState(formType, cluster) {
  return {
    clusterName: cluster || '',
    keyspace: '',
    tables: [],
    blacklistedTables: [],
    nodes: [],
    datacenters: [],
    owner: '',
    segments: '',
    parallelism: '',
    intensity: '',
    cause: '',
    startTime: formType === 'schedule' ? localMinute(new Date()) : '',
    intervalDays: '',
    repairType: 'full',
    repairThreadCount: '1',
    timeout: '',
    adaptive: 'false',
    percentUnrepairedThreshold: '',
  };
}

// lookups loads what the form offers for a cluster: keyspaces and their tables
// (GET /cluster/{name}/tables), datacenters and nodes (GET /cluster/{name}).
function useLookups(clusterName) {
  const [tables, setTables] = useState({});
  const [status, setStatus] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let alive = true;
    setTables({});
    setStatus(null);
    setError('');
    if (!clusterName) return undefined;
    const path = '/cluster/' + encodeURIComponent(clusterName);
    api('GET', path + '/tables')
      .then(t => alive && setTables(t && typeof t === 'object' ? t : {}))
      .catch(e => alive && setError(`Could not load the keyspaces of ${clusterName}: ${e.message}`));
    api('GET', path)
      .then(s => alive && setStatus(s))
      .catch(e => alive && setError(`Could not load the nodes of ${clusterName}: ${e.message}`));
    return () => { alive = false; };
  }, [clusterName]);

  const states = (status && status.nodes_status && status.nodes_status.endpointStates) || [];
  const datacenters = Object.keys((states[0] && states[0].endpoints) || {}).sort();
  const nodes = [];
  for (const es of states) {
    for (const racks of Object.values((es && es.endpoints) || {})) {
      for (const rack of Object.values(racks || {})) {
        for (const n of rack || []) if (n && n.type !== 'STARGATE') nodes.push(n.endpoint);
      }
    }
  }
  nodes.sort();
  return { tables, keyspaces: Object.keys(tables).sort(), datacenters, nodes, error };
}

function Row({ label, htmlFor, children }) {
  return html`<div class="form-row"><label for=${htmlFor}>${label}</label>${children}</div>`;
}

export function RepairForm({ formType, cluster, onDone, onCancel }) {
  const schedule = formType === 'schedule';
  const [state, setState] = useState(() => initialState(formType, cluster));
  const [clusterNames, setClusterNames] = useState([]);
  const [namesError, setNamesError] = useState('');
  const [advanced, setAdvanced] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [conflict, setConflict] = useState('');
  const look = useLookups(state.clusterName);

  const set = patch => setState(s => ({ ...s, ...patch }));
  const field = name => e => set({ [name]: e.target.value });

  useEffect(() => {
    let alive = true;
    api('GET', '/cluster')
      .then(names => {
        if (!alive) return;
        const list = Array.isArray(names) ? names.slice().sort() : [];
        setClusterNames(list);
        setState(s => (s.clusterName || !list.length ? s : { ...s, clusterName: list[0] }));
      })
      .catch(e => alive && setNamesError('Could not load the clusters: ' + e.message));
    return () => { alive = false; };
  }, []);

  const submit = async force => {
    if (busy) return;
    setBusy(true);
    setError('');
    const params = buildRepairParams({ ...state, force: force ? 'true' : 'false' }, formType);
    try {
      await api('POST', schedule ? '/repair_schedule' : '/repair_run', { query: params });
      toast(schedule ? 'Schedule added' : 'Repair run created', 'success');
      onDone && onDone();
    } catch (err) {
      if (err.status === 409) setConflict(err.message || 'Conflict');
      else setError(err.message || 'The request failed');
    } finally {
      setBusy(false);
    }
  };
  const onSubmit = e => {
    e.preventDefault();
    if (formValid(state, formType)) submit(false);
  };
  const onForce = () => {
    setConflict('');
    submit(true);
  };

  const tableOptions = (state.keyspace && look.tables[state.keyspace]) || [];
  const names = state.clusterName && !clusterNames.includes(state.clusterName) ? [state.clusterName, ...clusterNames] : clusterNames;

  return html`
    <form class=${'card repair-form ' + formType + '-form'} onSubmit=${onSubmit}>
      <h2>${schedule ? 'Add a new schedule' : 'Start a new repair'}</h2>
      ${error && html`<div class="alert alert-error" role="alert">${error}</div>`}
      ${namesError && html`<div class="alert alert-error">${namesError}</div>`}
      ${look.error && html`<div class="alert alert-error">${look.error}</div>`}
      <div class="form-grid">
        <${Row} label="Cluster*" htmlFor="in_clusterName">
          <select id="in_clusterName" value=${state.clusterName}
            onChange=${e => set({ clusterName: e.target.value, keyspace: '', tables: [], blacklistedTables: [], nodes: [], datacenters: [] })}>
            ${!state.clusterName && html`<option value="">Select cluster</option>`}
            ${names.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
          </select>
        <//>
        <${Row} label="Keyspace*" htmlFor="in_keyspace">
          <select id="in_keyspace" value=${state.keyspace}
            onChange=${e => set({ keyspace: e.target.value, tables: [], blacklistedTables: [] })}>
            <option value="">Add a keyspace</option>
            ${look.keyspaces.map(k => html`<option key=${k} value=${k}>${k}</option>`)}
          </select>
        <//>
        <${Row} label="Owner*" htmlFor="in_owner">
          <input type="text" id="in_owner" required value=${state.owner} onInput=${field('owner')}
            placeholder=${`owner name for the ${formType} run (any string)`} />
        <//>
        ${!schedule && html`
          <${Row} label="Cause" htmlFor="in_cause">
            <input type="text" id="in_cause" value=${state.cause} onInput=${field('cause')} placeholder="reason repair was started" />
          <//>`}
        ${schedule && html`
          <${Row} label="Start time*" htmlFor="in_startTime">
            <input type="datetime-local" id="in_startTime" required value=${state.startTime} onInput=${field('startTime')} />
          <//>
          <${Row} label="Interval in days*" htmlFor="in_intervalDays">
            <input type="number" id="in_intervalDays" required min="1" value=${state.intervalDays} onInput=${field('intervalDays')}
              placeholder="amount of days to wait between scheduling new repairs, (e.g. 7 for weekly)" />
          <//>
          <${Row} label="Percent unrepaired threshold" htmlFor="in_percentUnrepairedThreshold">
            <input type="number" id="in_percentUnrepairedThreshold" value=${state.percentUnrepairedThreshold}
              onInput=${field('percentUnrepairedThreshold')} placeholder="% of unrepaired data over which repair should be started (optional)" />
          <//>
          <${Row} label="Adaptive" htmlFor="in_adaptive">
            <select id="in_adaptive" value=${state.adaptive} onChange=${field('adaptive')}>
              <option value="false">false</option>
              <option value="true">true</option>
            </select>
          <//>`}
      </div>

      <button type="button" class="link-button" aria-expanded=${advanced} onClick=${() => setAdvanced(!advanced)}>
        Advanced settings ${advanced ? '▴' : '▾'}
      </button>
      ${advanced && html`
        <div class="form-grid advanced">
          <${Row} label="Tables" htmlFor="in_tables">
            <${TagInput} id="in_tables" options=${tableOptions} values=${state.tables} disabled=${state.blacklistedTables.length > 0}
              placeholder="Add a table (optional)" onChange=${v => set({ tables: v })} />
          <//>
          <${Row} label="Blacklist" htmlFor="in_blacklistedTables">
            <${TagInput} id="in_blacklistedTables" options=${tableOptions} values=${state.blacklistedTables} disabled=${state.tables.length > 0}
              placeholder="Add a table (optional)" onChange=${v => set({ blacklistedTables: v })} />
          <//>
          <${Row} label="Nodes" htmlFor="in_nodes">
            <${TagInput} id="in_nodes" options=${look.nodes} values=${state.nodes} disabled=${state.datacenters.length > 0}
              placeholder="Add a node (optional)" onChange=${v => set({ nodes: v })} />
          <//>
          <${Row} label="Datacenters" htmlFor="in_datacenters">
            <${TagInput} id="in_datacenters" options=${look.datacenters} values=${state.datacenters} disabled=${state.nodes.length > 0}
              placeholder="Add a datacenter (optional)" onChange=${v => set({ datacenters: v })} />
          <//>
          <${Row} label="Segments per node" htmlFor="in_segments">
            <input type="number" id="in_segments" min="1" value=${state.segments} onInput=${field('segments')}
              placeholder="amount of segments per node to create for the repair run" />
          <//>
          <${Row} label="Parallelism" htmlFor="in_parallelism">
            <select id="in_parallelism" value=${state.parallelism} onChange=${field('parallelism')}>
              <option value="">Select parallelism</option>
              <option value="SEQUENTIAL">Sequential</option>
              <option value="PARALLEL">Parallel</option>
              <option value="DATACENTER_AWARE">DC-Aware</option>
            </select>
          <//>
          <${Row} label="Repair intensity" htmlFor="in_intensity">
            <input type="number" id="in_intensity" min="0" max="1" step="any" value=${state.intensity}
              onInput=${field('intensity')} placeholder="repair intensity" />
          <//>
          <${Row} label="Repair Type" htmlFor="in_repairType">
            <select id="in_repairType" value=${state.repairType} onChange=${field('repairType')}>
              <option value="full">Full Subrange</option>
              <option value="incremental">Incremental</option>
              <option value="incremental_subrange">Incremental Subrange</option>
            </select>
          <//>
          <${Row} label="Repair threads" htmlFor="in_repairThreadCount">
            <input type="number" id="in_repairThreadCount" min="1" max="4" value=${state.repairThreadCount}
              onInput=${field('repairThreadCount')} placeholder="repair threads" />
          <//>
          <${Row} label="Segment timeout" htmlFor="in_timeout">
            <input type="number" id="in_timeout" min="1" value=${state.timeout} onInput=${field('timeout')}
              placeholder="Segment timeout in minutes before it gets killed and rescheduled." />
          <//>
        </div>`}

      <div class="form-actions">
        <button type="submit" class="button button-primary" disabled=${busy || !formValid(state, formType)}>
          ${schedule ? 'Add Schedule' : 'Repair'}
        </button>
        ${onCancel && html`<button type="button" class="button button-ghost" onClick=${onCancel}>Cancel</button>`}
      </div>

      <${Dialog} open=${conflict !== ''} title="Scheduling conflict detected" onClose=${() => setConflict('')} className="conflict-dialog">
        <p>${conflict}</p>
        <p>It is not recommended to create overlapping repair schedules/runs.</p>
        <p>For Cassandra 4.0 and later, you can force creating this schedule/run by clicking the "Force" button below.</p>
        <div class="form-actions">
          <button type="button" class="button button-ghost" onClick=${() => setConflict('')}>Cancel</button>
          <button type="button" class="button button-primary" onClick=${onForce}>Force</button>
        </div>
      <//>
    </form>`;
}
