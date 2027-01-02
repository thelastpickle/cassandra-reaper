// The repair timeline: a row per schedule, two weeks back and one ahead. Each run is a bar as long
// as it took, rings are the coming runs, and a red band is time spent past the interval.
import { html } from '../vendor/preact-htm.js';
import { fmtDate, fmtRelative } from '../lib/format.js';
import { hashFor } from '../lib/router.js';
import { ACTIVE, millis, runTime, scopeText } from '../lib/repairs.js';
import { stateLabel } from './pill.js';

const DAY = 86400000;
const BACK = 14;
const AHEAD = 8; // a day over, so that a weekly repair's next run shows
const SPAN = (BACK + AHEAD) * DAY;

const STATUS = {
  running: h => ['running', `Running, ${Math.floor((100 * h.current.segments_repaired) / (h.current.total_segments || 1))}%`],
  held: () => ['paused', 'Run paused'],
  paused: () => ['paused', 'Schedule paused'],
  failed: (h, now) => ['error', `Failed ${fmtRelative(h.last.end_time, now)}`],
  overdue: (h, now) => ['error', `Was due ${fmtRelative(h.due, now)}`],
  new: (h, now, s) => ['neutral', `First run ${fmtRelative(s.next_activation, now)}`],
  ok: (h, now) => (h.lastDone ? ['done', `Repaired ${fmtRelative(h.lastDone.end_time, now)}`]
    : ['neutral', `${stateLabel(h.last.state)} ${fmtRelative(h.last.end_time, now)}`]),
};

export function healthStatus(health, now, schedule) {
  return STATUS[health.kind](health, now, schedule);
}

function Row({ s, health, now, since, keep }) {
  const from = now - BACK * DAY;
  const pct = t => (100 * (t - from)) / SPAN;
  const inView = t => t > from && t < from + SPAN;
  const [kind, text] = healthStatus(health, now, s);

  const bars = health.runs.filter(r => r.start_time).map(r => {
    const start = millis(r.start_time);
    const end = (ACTIVE.includes(r.state) ? now : millis(r.end_time)) || start;
    return { r, start: Math.max(start, from), end };
  }).filter(b => b.end > from);
  const coming = [];
  if (s.state === 'ACTIVE') {
    const step = s.scheduled_days_between * DAY;
    for (let t = millis(s.next_activation); t && inView(t); t += step) {
      if (t > now) coming.push(t);
      if (!step) break;
    }
  }
  return html`
    <li class="tl-row">
      <div class="tl-name">
        <a href=${hashFor('/schedules', { ...keep, open: s.id })}>${s.keyspace_name}</a>
        <span class="muted">${scopeText(s)}, ${s.scheduled_days_between === 1 ? 'daily' : s.scheduled_days_between ? `every ${s.scheduled_days_between} days` : 'on threshold'}</span>
      </div>
      <div class="tl-track">
        ${since > from && html`<span class="tl-unknown" style=${{ width: pct(Math.min(since, now)) + '%' }} title="Older runs are not loaded"></span>`}
        ${health.kind === 'overdue' && html`<span class="tl-late" style=${{ left: Math.max(0, pct(health.due)) + '%', right: 100 - pct(now) + '%' }}></span>`}
        <span class="tl-now" style=${{ left: pct(now) + '%' }}></span>
        ${bars.map(({ r, start, end }) => {
          const label = `${stateLabel(r.state)}: started ${fmtDate(r.start_time)}, took ${runTime(r)}`;
          return html`<a key=${r.id} class=${'tl-run tl-' + r.state.toLowerCase()} title=${label} aria-label=${`${s.keyspace_name}, ${label}`}
            style=${{ left: pct(start) + '%', width: pct(end) - pct(start) + '%' }}
            href=${hashFor(`/repairs/${encodeURIComponent(r.id)}/segments`, keep)}></a>`;
        })}
        ${coming.map(t => html`<span key=${t} class="tl-next" style=${{ left: pct(t) + '%' }} title=${'Next run ' + fmtDate(t)}></span>`)}
      </div>
      <div class="tl-status"><span class=${'pill pill-' + kind}>${text}</span></div>
    </li>`;
}

// rows: {s, health, since}.
export function Timeline({ rows, now, keep }) {
  const at = d => (100 * (d + BACK)) / (BACK + AHEAD) + '%';
  return html`
    <div class="timeline">
      <div class="tl-axis" aria-hidden="true"><div class="tl-track">
        ${[[-14, '2 weeks ago'], [-7, '1 week ago'], [0, 'Now'], [7, 'In 1 week']].map(([d, text]) => html`
          <span key=${d} class=${d === -14 ? 'start' : ''} style=${{ left: at(d) }}>${text}</span>`)}
      </div></div>
      <ul>${rows.map(r => html`<${Row} key=${r.s.id} ...${r} now=${now} keep=${keep} />`)}</ul>
    </div>`;
}
