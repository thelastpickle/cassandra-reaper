// The edit dialog of a schedule: the values PATCH /repair_schedule/{id} takes. What it cannot change
// is in the schedule's details.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { Dialog } from '../components/dialog.js';
import { Field } from '../components/field.js';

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

export function EditSchedule({ row, onClose, onSaved }) {
  const [form, setForm] = useState(() => initialForm(row));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const set = name => e => setForm(f => ({ ...f, [name]: e.target.value }));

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

  const incremental = row.incremental_repair;
  return html`
    <${Dialog} open=${true} title=${`Edit the schedule of ${row.keyspace_name} on ${row.cluster_name}`}
      onClose=${onClose} dismissable=${!saving} className="schedule-edit form-dialog">
      <form class="repair-form" onSubmit=${e => { e.preventDefault(); if (scheduleValid(form)) save(); }}>
        <div class="form-grid">
          <${Field} label="Repair every (days)" id="in_intervalDays" hint=${incremental ? 'Up to 31. 0 leaves it to the unrepaired data threshold.' : 'Up to 31.'}>
            <input type="number" id="in_intervalDays" required min="0" max="31" value=${form.intervalDays} onInput=${set('intervalDays')} />
          <//>
          <${Field} label="Owner" id="in_owner">
            <input type="text" id="in_owner" required value=${form.owner} onInput=${set('owner')} />
          <//>
          <${Field} label="Intensity" id="in_intensity" hint="1 repairs without a break; lower values rest between segments.">
            <input type="number" id="in_intensity" required min="0" max="1" step="any" value=${form.intensity} onInput=${set('intensity')} />
          <//>
          <${Field} label="Parallelism" id="in_parallelism" hint=${incremental ? 'Incremental repairs always run in parallel.' : ''}>
            <select id="in_parallelism" disabled=${incremental} value=${form.parallelism} onChange=${set('parallelism')}>
              <option value="SEQUENTIAL">Sequential</option>
              <option value="DATACENTER_AWARE">Datacenter aware</option>
              <option value="PARALLEL">Parallel</option>
            </select>
          <//>
          <${Field} label="Segments per node" id="in_segments" hint="More segments make each one shorter.">
            <input type="number" id="in_segments" required min="0" max="1000" value=${form.segments} onInput=${set('segments')} />
          <//>
          <${Field} label="Adaptive" id="in_adaptive" hint="Reaper adjusts the segment count and timeout after each run.">
            <select id="in_adaptive" value=${form.adaptive} onChange=${set('adaptive')}>
              <option value="false">Off</option>
              <option value="true">On</option>
            </select>
          <//>
          ${(incremental || form.percentUnrepairedThreshold !== '') && html`
            <${Field} label="Also repair when unrepaired data reaches (%)" id="in_percentUnrepairedThreshold">
              <input type="number" id="in_percentUnrepairedThreshold" min="0" max="99" value=${form.percentUnrepairedThreshold}
                onInput=${set('percentUnrepairedThreshold')} placeholder="Off" />
            <//>`}
        </div>
        ${error && html`<div class="alert" role="alert">${error}</div>`}
        <div class="form-actions">
          <button type="button" class="button" disabled=${saving} onClick=${onClose}>Cancel</button>
          <button type="submit" class="button button-primary" disabled=${saving || !scheduleValid(form)}>${saving ? 'Saving...' : 'Save changes'}</button>
        </div>
      </form>
    <//>`;
}
