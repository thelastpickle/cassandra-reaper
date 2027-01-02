// The new repair / new schedule dialog (formType 'repair' or 'schedule'). What everyone must choose
// comes first; the rest is under Advanced settings, where empty means Reaper's configured default.
import { html, useState, useEffect } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { utcMinute, localMinute } from '../lib/format.js';
import { runPath } from '../lib/repairs.js';
import { Dialog } from '../components/dialog.js';
import { Field } from '../components/field.js';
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
  repair.percentUnrepairedThreshold = state.percentUnrepairedThreshold && state.repairType !== 'full' ? String(state.percentUnrepairedThreshold) : '-1';
  return repair;
}

// formValid is repair-form.jsx _checkValidity: cluster, keyspace and owner; for a schedule a
// start time and an interval; nodes and datacenters not both.
export function formValid(state, formType) {
  return Boolean(state.clusterName && state.keyspace && state.owner.trim()
    && (formType !== 'schedule' || (state.startTime && state.intervalDays))
    && !(state.nodes.length && state.datacenters.length));
}

const TYPE_HINTS = {
  full: 'Compares all data, in small token ranges. Works on every Cassandra version.',
  incremental: 'Only compares data written since the last incremental repair, node by node. Use it with Cassandra 4.0 or later.',
  incremental_subrange: 'Incremental, in small token ranges that are easier on the nodes. Needs Cassandra 4.0 or later.',
};

// The last owner typed in this browser: it is nearly always the same one.
const OWNER_KEY = 'reaper-owner';
function lastOwner() {
  try {
    return localStorage.getItem(OWNER_KEY) || '';
  } catch {
    return '';
  }
}
function keepOwner(owner) {
  try {
    localStorage.setItem(OWNER_KEY, owner);
  } catch {
    // storage blocked: the owner is typed again next time
  }
}

function initialState(formType, cluster) {
  return {
    clusterName: cluster || '',
    keyspace: '',
    tables: [],
    blacklistedTables: [],
    nodes: [],
    datacenters: [],
    owner: lastOwner(),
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

export function RepairForm({ formType, cluster, onDone, onCancel }) {
  const schedule = formType === 'schedule';
  const [state, setState] = useState(() => initialState(formType, cluster));
  const [clusterNames, setClusterNames] = useState([]);
  const [namesError, setNamesError] = useState('');
  const [advanced, setAdvanced] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [conflict, setConflict] = useState(null);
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

  // start: run the new repair at once. Reaper creates it stopped, so that is a second request.
  const submit = async (force, start) => {
    if (busy) return;
    setBusy(true);
    setError('');
    const params = buildRepairParams({ ...state, force: force ? 'true' : 'false' }, formType);
    let status;
    try {
      const made = await api('POST', schedule ? '/repair_schedule' : '/repair_run', { query: params, onStatus: s => { status = s; } });
      if (schedule && status === 204) {
        setError('This exact schedule already exists, so nothing was added.');
        return;
      }
      keepOwner(state.owner);
      if (!schedule && start && made && made.id) {
        try {
          await api('PUT', runPath(made.id) + '/state/RUNNING');
          toast('Repair started', 'success');
        } catch (err) {
          toast('The repair was created but did not start: ' + (err.message || 'the request failed'), 'error');
        }
      } else {
        toast(schedule ? 'Schedule added' : 'Repair created', 'success');
      }
      onDone && onDone();
    } catch (err) {
      if (err.status === 409) setConflict({ message: err.message || 'Conflict', start });
      else setError(err.message || 'The request failed');
    } finally {
      setBusy(false);
    }
  };
  const valid = formValid(state, formType);
  const onSubmit = e => {
    e.preventDefault();
    if (valid) submit(false, true);
  };
  const onForce = () => {
    const { start } = conflict;
    setConflict(null);
    submit(true, start);
  };

  const tableOptions = (state.keyspace && look.tables[state.keyspace]) || [];
  const names = state.clusterName && !clusterNames.includes(state.clusterName) ? [state.clusterName, ...clusterNames] : clusterNames;

  return html`
    <${Dialog} open=${true} title=${schedule ? 'New schedule' : 'Start a new repair'} onClose=${onCancel} dismissable=${!busy} className="form-dialog">
    <form class=${'repair-form ' + formType + '-form'} onSubmit=${onSubmit}>
      ${namesError && html`<div class="alert">${namesError}</div>`}
      ${look.error && html`<div class="alert">${look.error}</div>`}
      <div class="form-grid">
        <${Field} label="Cluster" id="in_clusterName">
          <select id="in_clusterName" value=${state.clusterName}
            onChange=${e => set({ clusterName: e.target.value, keyspace: '', tables: [], blacklistedTables: [], nodes: [], datacenters: [] })}>
            ${!state.clusterName && html`<option value="">Choose a cluster</option>`}
            ${names.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
          </select>
        <//>
        <${Field} label="Keyspace" id="in_keyspace">
          <select id="in_keyspace" value=${state.keyspace}
            onChange=${e => set({ keyspace: e.target.value, tables: [], blacklistedTables: [] })}>
            <option value="">${look.keyspaces.length || look.error || !state.clusterName ? 'Choose a keyspace' : 'Loading...'}</option>
            ${look.keyspaces.map(k => html`<option key=${k} value=${k}>${k}</option>`)}
          </select>
        <//>
        ${schedule && html`
          <${Field} label="Repair every (days)" id="in_intervalDays"
            hint="Finish a repair within every table's gc_grace_seconds, 10 days by default, or deleted data can come back. 7 leaves a margin.">
            <input type="number" id="in_intervalDays" required min="1" value=${state.intervalDays} onInput=${field('intervalDays')} />
          <//>
          <${Field} label="First repair" id="in_startTime" hint="In your local time.">
            <input type="datetime-local" id="in_startTime" required value=${state.startTime} onInput=${field('startTime')} />
          <//>`}
        <${Field} label="Repair type" id="in_repairType" hint=${TYPE_HINTS[state.repairType]}>
          <select id="in_repairType" value=${state.repairType} onChange=${field('repairType')}>
            <option value="full">Full</option>
            <option value="incremental">Incremental</option>
            <option value="incremental_subrange">Incremental, by subrange</option>
          </select>
        <//>
        <${Field} label="Owner" id="in_owner" hint="Who to ask about it: a person or a team.">
          <input type="text" id="in_owner" required value=${state.owner} onInput=${field('owner')} />
        <//>
      </div>

      <button type="button" class="link-button" aria-expanded=${advanced} onClick=${() => setAdvanced(!advanced)}>
        Advanced settings ${advanced ? '▴' : '▾'}
      </button>
      ${advanced && html`
        <fieldset><legend>Repair only part of the keyspace</legend><div class="form-grid">
          <${Field} label="Only these tables" id="in_tables" hint=${state.blacklistedTables.length ? 'Clear the excluded tables to use this.' : ''}>
            <${TagInput} id="in_tables" options=${tableOptions} values=${state.tables} disabled=${state.blacklistedTables.length > 0}
              placeholder="All tables" onChange=${v => set({ tables: v })} />
          <//>
          <${Field} label="All tables except" id="in_blacklistedTables" hint=${state.tables.length ? 'Clear the chosen tables to use this.' : ''}>
            <${TagInput} id="in_blacklistedTables" options=${tableOptions} values=${state.blacklistedTables} disabled=${state.tables.length > 0}
              placeholder="No exceptions" onChange=${v => set({ blacklistedTables: v })} />
          <//>
          <${Field} label="Only these datacenters" id="in_datacenters" hint=${state.nodes.length ? 'Clear the chosen nodes to use this.' : ''}>
            <${TagInput} id="in_datacenters" options=${look.datacenters} values=${state.datacenters} disabled=${state.nodes.length > 0}
              placeholder="All datacenters" onChange=${v => set({ datacenters: v })} />
          <//>
          <${Field} label="Only these nodes" id="in_nodes" hint=${state.datacenters.length ? 'Clear the chosen datacenters to use this.' : ''}>
            <${TagInput} id="in_nodes" options=${look.nodes} values=${state.nodes} disabled=${state.datacenters.length > 0}
              placeholder="All nodes" onChange=${v => set({ nodes: v })} />
          <//>
        </div></fieldset>
        <fieldset><legend>Tune the load on the cluster</legend><p class="hint">Leave a field empty to use Reaper's configured default.</p><div class="form-grid">
          <${Field} label="Intensity" id="in_intensity" hint="Above 0, up to 1. 1 repairs without a break; lower values rest between segments.">
            <input type="number" id="in_intensity" min="0" max="1" step="any" value=${state.intensity} onInput=${field('intensity')} placeholder="Default" />
          <//>
          <${Field} label="Parallelism" id="in_parallelism"
            hint=${state.repairType === 'full' ? 'How many replicas of a range work at the same time.' : 'Incremental repairs always run in parallel.'}>
            <select id="in_parallelism" disabled=${state.repairType !== 'full'} value=${state.repairType === 'full' ? state.parallelism : 'PARALLEL'} onChange=${field('parallelism')}>
              <option value="">Default</option>
              <option value="SEQUENTIAL">Sequential</option>
              <option value="DATACENTER_AWARE">Datacenter aware</option>
              <option value="PARALLEL">Parallel</option>
            </select>
          <//>
          <${Field} label="Segments per node" id="in_segments" hint="More segments make each one shorter.">
            <input type="number" id="in_segments" min="1" value=${state.segments} onInput=${field('segments')} placeholder="Default" />
          <//>
          <${Field} label="Segment timeout (minutes)" id="in_timeout" hint="A segment that takes longer is stopped and tried again.">
            <input type="number" id="in_timeout" min="1" value=${state.timeout} onInput=${field('timeout')} placeholder="Default" />
          <//>
          <${Field} label="Repair threads" id="in_repairThreadCount" hint="1 to 4. Each thread repairs one table at a time.">
            <input type="number" id="in_repairThreadCount" min="1" max="4" value=${state.repairThreadCount} onInput=${field('repairThreadCount')} />
          <//>
          ${!schedule && html`
            <${Field} label="Reason" id="in_cause" hint="Kept in the repair's history.">
              <input type="text" id="in_cause" value=${state.cause} onInput=${field('cause')} placeholder="Optional" />
            <//>`}
          ${schedule && html`
            <${Field} label="Adaptive" id="in_adaptive" hint="Reaper adjusts the segment count and timeout after each run.">
              <select id="in_adaptive" value=${state.adaptive} onChange=${field('adaptive')}>
                <option value="false">Off</option>
                <option value="true">On</option>
              </select>
            <//>
            ${state.repairType !== 'full' && html`
              <${Field} label="Also repair when unrepaired data reaches (%)" id="in_percentUnrepairedThreshold">
                <input type="number" id="in_percentUnrepairedThreshold" min="0" max="99" value=${state.percentUnrepairedThreshold}
                  onInput=${field('percentUnrepairedThreshold')} placeholder="Off" />
              <//>`}`}
        </div></fieldset>`}

      ${error && html`<div class="alert" role="alert">${error}</div>`}
      <div class="form-actions">
        <button type="button" class="button" disabled=${busy} onClick=${onCancel}>Cancel</button>
        ${!schedule && html`<button type="button" class="button" disabled=${busy || !valid} onClick=${() => submit(false, false)}>Create without starting</button>`}
        <button type="submit" class="button button-primary" disabled=${busy || !valid}>${schedule ? 'Add schedule' : 'Start repair'}</button>
      </div>

      <${Dialog} open=${conflict !== null} title="Overlaps another repair" onClose=${() => setConflict(null)} className="conflict-dialog">
        <p>${conflict && conflict.message}</p>
        <p>Repairing the same tables twice at once puts extra load on the cluster. Cassandra 4.0 and later can do it, so you can go ahead there.</p>
        <div class="form-actions">
          <button type="button" class="button" onClick=${() => setConflict(null)}>Cancel</button>
          <button type="button" class="button button-primary" onClick=${onForce}>${schedule ? 'Add anyway' : 'Create anyway'}</button>
        </div>
      <//>
    </form>
    <//>`;
}
