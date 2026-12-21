// The edit dialog of a schedule (src/ui schedule-list.jsx EditRowModal and
// repair-schedule-form.jsx): the editable values and PATCH /repair_schedule/{id}.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { fmtDate } from '../lib/format.js';
import { Dialog } from '../components/dialog.js';

const isSet = v => v !== undefined && v !== null && v !== '';

// buildSchedulePatch maps the form state to the PATCH body with the keys of schedule-list.jsx
// _buildRepairSchedulePatchBody. The owner and the parallelism are sent when not empty; the
// numeric fields whenever they are set, so that a zero is kept.
export function buildSchedulePatch(form) {
  const body = {};
  if (form.owner) body.owner = form.owner;
  if (form.parallelism) body.repair_parallelism = form.parallelism;
  if (isSet(form.intensity)) body.intensity = Number(form.intensity);
  if (isSet(form.intervalDays)) body.scheduled_days_between = Number(form.intervalDays);
  if (isSet(form.segments)) body.segment_count_per_node = Number(form.segments);
  if (isSet(form.percentUnrepairedThreshold)) body.percent_unrepaired_threshold = Number(form.percentUnrepairedThreshold);
  if (isSet(form.adaptive)) body.adaptive = form.adaptive === true || form.adaptive === 'true';
  return body;
}

// scheduleValid is repair-schedule-form.jsx _validate: an owner, an interval of 0 to 31 days,
// 0 to 1000 segments per node, an intensity of 0 to 1 and a parallelism; a threshold, when
// given, of 0 to 99.
export function scheduleValid(f) {
  const inRange = (v, lo, hi) => isSet(v) && Number(v) >= lo && Number(v) <= hi;
  return Boolean(f.owner.trim() && f.parallelism
    && inRange(f.intervalDays, 0, 31) && inRange(f.segments, 0, 1000) && inRange(f.intensity, 0, 1)
    && (!isSet(f.percentUnrepairedThreshold) || inRange(f.percentUnrepairedThreshold, 0, 99)));
}

function initialForm(row) {
  const threshold = row.percent_unrepaired_threshold;
  return {
    owner: row.owner || '',
    intervalDays: String(row.scheduled_days_between ?? ''),
    percentUnrepairedThreshold: threshold >= 0 ? String(threshold) : '',
    adaptive: row.adaptive ? 'true' : 'false',
    segments: String(row.segment_count_per_node ?? ''),
    parallelism: row.repair_parallelism || 'PARALLEL',
    intensity: String(row.intensity ?? ''),
  };
}

function Row({ label, htmlFor, children }) {
  return html`<div class="form-row"><label for=${htmlFor}>${label}</label>${children}</div>`;
}

function ReadOnly({ id, label, value }) {
  return html`<${Row} label=${label} htmlFor=${id}><input type="text" id=${id} readOnly value=${value} /><//>`;
}

export function EditSchedule({ row, onClose, onSaved }) {
  const [form, setForm] = useState(() => initialForm(row));
  const [advanced, setAdvanced] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const set = name => e => setForm(f => ({ ...f, [name]: e.target.value }));
  const list = v => (v || []).join(', ');

  const save = async () => {
    if (saving) return;
    setSaving(true);
    setError('');
    try {
      await api('PATCH', '/repair_schedule/' + encodeURIComponent(row.id), { json: buildSchedulePatch(form) });
      onSaved();
    } catch (err) {
      setError('Unable to save the changes: ' + (err.message || 'the request failed'));
      setSaving(false);
    }
  };

  return html`
    <${Dialog} open=${true} title=${`Edit Schedule: ${row.cluster_name}/${row.keyspace_name}`}
      onClose=${onClose} dismissable=${!saving} className="schedule-edit">
      <form class="repair-form" onSubmit=${e => { e.preventDefault(); if (scheduleValid(form)) save(); }}>
        ${error && html`<div class="alert alert-error" role="alert">${error}</div>`}
        <${ReadOnly} id="in_id" label="ID" value=${row.id} />
        <${ReadOnly} id="in_clusterName" label="Cluster*" value=${row.cluster_name} />
        <${ReadOnly} id="in_keyspace" label="Keyspace*" value=${row.keyspace_name} />
        <${Row} label="Owner*" htmlFor="in_owner">
          <input type="text" id="in_owner" required value=${form.owner} onInput=${set('owner')}
            placeholder="owner name for the schedule run (any string)" />
        <//>
        <${ReadOnly} id="in_startTime" label="Start time*" value=${fmtDate(row.next_activation)} />
        <${Row} label="Interval in days*" htmlFor="in_intervalDays">
          <input type="number" id="in_intervalDays" required min="0" max="31" value=${form.intervalDays} onInput=${set('intervalDays')}
            placeholder="The number of days to wait between scheduling new repairs, (e.g. 7 for weekly)" />
        <//>
        <${Row} label="Percent unrepaired threshold" htmlFor="in_percentUnrepairedThreshold">
          <input type="number" id="in_percentUnrepairedThreshold" min="0" max="99" value=${form.percentUnrepairedThreshold}
            onInput=${set('percentUnrepairedThreshold')} placeholder="% of unrepaired data over which repair should be started (optional)" />
        <//>
        <${Row} label="Adaptive" htmlFor="in_adaptive">
          <select id="in_adaptive" value=${form.adaptive} onChange=${set('adaptive')}>
            <option value="true">True</option>
            <option value="false">False</option>
          </select>
        <//>
        <button type="button" class="link-button" aria-expanded=${advanced} onClick=${() => setAdvanced(!advanced)}>
          Advanced settings ${advanced ? '▴' : '▾'}
        </button>
        ${advanced && html`
          <div class="advanced">
            <${ReadOnly} id="in_tables" label="Tables" value=${list(row.column_families)} />
            <${ReadOnly} id="in_blacklistedTables" label="Blacklist" value=${list(row.blacklisted_tables)} />
            <${ReadOnly} id="in_nodes" label="Nodes" value=${list(row.nodes)} />
            <${ReadOnly} id="in_datacenters" label="Datacenters" value=${list(row.datacenters)} />
            <${Row} label="Segments per node" htmlFor="in_segments">
              <input type="number" id="in_segments" min="0" max="1000" value=${form.segments} onInput=${set('segments')}
                placeholder="Number of segments per node to create for the repair run" />
            <//>
            <${Row} label="Parallelism" htmlFor="in_parallelism">
              <select id="in_parallelism" value=${form.parallelism} onChange=${set('parallelism')}>
                <option value="SEQUENTIAL">Sequential</option>
                <option value="PARALLEL">Parallel</option>
                <option value="DATACENTER_AWARE">DC-Aware</option>
              </select>
            <//>
            <${Row} label="Repair Intensity" htmlFor="in_intensity">
              <input type="number" id="in_intensity" min="0" max="1" step="any" value=${form.intensity} onInput=${set('intensity')} />
            <//>
            <${ReadOnly} id="in_incrementalRepair" label="Incremental" value=${row.incremental_repair ? 'True' : 'False'} />
            <${ReadOnly} id="in_repairThreadCount" label="Repair Threads" value=${row.repair_thread_count ?? ''} />
          </div>`}
        <div class="form-actions">
          <button type="submit" class="button button-primary" disabled=${saving || !scheduleValid(form)}>${saving ? 'Saving...' : 'Save'}</button>
          <button type="button" class="button button-ghost" disabled=${saving} onClick=${onClose}>Cancel</button>
        </div>
      </form>
    <//>`;
}
