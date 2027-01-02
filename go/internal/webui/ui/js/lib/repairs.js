// What the screens share about repair runs and schedules: their wording, the state changes the
// API accepts, and how a schedule is doing judging by its runs.
import { api } from './api.js';
import { fmtDuration } from './format.js';

const HOUR = 3600000;
const DAY = 24 * HOUR;

export const ACTIVE = ['RUNNING', 'PAUSED', 'NOT_STARTED'];

export const runPath = id => '/repair_run/' + encodeURIComponent(id);
export const schedulePath = id => '/repair_schedule/' + encodeURIComponent(id);
export const plural = (n, one, many = one + 's') => `${n.toLocaleString()} ${n === 1 ? one : many}`;
export const millis = t => (t ? new Date(t).getTime() : null);

export function repairType(x) {
  if (x.subrange_incremental_repair) return 'Incremental, by subrange';
  return x.incremental_repair ? 'Incremental' : 'Full';
}

export function parallelism(x) {
  return { SEQUENTIAL: 'Sequential', PARALLEL: 'Parallel', DATACENTER_AWARE: 'Datacenter aware' }[x.repair_parallelism] || x.repair_parallelism;
}

// scopeText says what a run or a schedule covers: "All tables", "3 tables", "All tables but 1".
export function scopeText(x) {
  const tables = (x.column_families || []).length;
  const excluded = (x.blacklisted_tables || []).length;
  if (tables) return plural(tables, 'table');
  return excluded ? `All tables but ${excluded}` : 'All tables';
}

// runStep is the state change a run's main button asks for.
export function runStep(state) {
  return {
    RUNNING: { label: 'Pause', to: 'PAUSED', done: 'Repair paused' },
    PAUSED: { label: 'Resume', to: 'RUNNING', done: 'Repair resumed' },
    NOT_STARTED: { label: 'Start', to: 'RUNNING', done: 'Repair started' },
    ERROR: { label: 'Retry', to: 'RUNNING', done: 'Repair restarted' },
  }[state] || null;
}

// runTime is how long a run took, or has been going.
export function runTime(run) {
  const start = millis(run.start_time);
  if (!start) return '';
  const end = ACTIVE.includes(run.state) ? millis(run.current_time) : millis(run.end_time);
  return end ? fmtDuration(end - start) : '';
}

// timeLeft is the estimate for a running repair, once 5% is done: before that it is a guess.
export function timeLeft(run) {
  if (run.state !== 'RUNNING' || !run.total_segments) return '';
  if (run.segments_repaired / run.total_segments < 0.05) return 'Estimating';
  const ms = millis(run.estimated_time_of_arrival) - millis(run.current_time);
  return ms > 0 ? `${fmtDuration(ms)} left` : '';
}

const PRIORITY = { RUNNING: 0, PAUSED: 1, NOT_STARTED: 2 };
const newest = (a, b) => (millis(b.creation_time) || 0) - (millis(a.creation_time) || 0);

// loadRuns is the latest runs of each cluster (at most limit per cluster), active ones first. It
// asks cluster by cluster: GET /repair_run over all clusters sorts by id before it applies the
// limit, which can drop the newest finished runs.
export async function loadRuns(cluster, limit) {
  const names = cluster ? [cluster] : await api('GET', '/cluster');
  const lists = await Promise.all((names || []).map(n => api('GET', '/repair_run', { query: { cluster_name: n, limit } })));
  return lists.flat().sort((a, b) => (PRIORITY[a.state] ?? 3) - (PRIORITY[b.state] ?? 3) || newest(a, b));
}

// historyStart is the time before which a cluster's runs may be missing from a list cut at
// limit; 0 when the list is whole.
export function historyStart(runs, limit) {
  return runs.length < limit ? 0 : Math.min(...runs.filter(r => !ACTIVE.includes(r.state)).map(r => millis(r.creation_time)));
}

// serverNow is the server's clock when a run carries it: the browser's may be off.
export function serverNow(runs) {
  const stamped = (runs || []).find(r => r.current_time);
  return stamped ? millis(stamped.current_time) : Date.now();
}

// scheduleHealth judges a schedule by the runs of its repair unit:
//   running | held    a run is under way, or paused halfway
//   paused            the schedule is paused
//   failed            the latest finished run ended in an error
//   overdue           a day past its interval without a completed repair, or its start was missed
//   new               nothing has run yet
//   ok
// since is historyStart: a repair missing from a cut list is unknown, not overdue.
export function scheduleHealth(s, clusterRuns, now, since = 0) {
  const runs = clusterRuns.filter(r => r.repair_unit_id === s.repair_unit_id).sort(newest);
  const current = runs.find(r => r.state === 'RUNNING') || runs.find(r => r.state === 'PAUSED');
  const last = runs.find(r => !ACTIVE.includes(r.state));
  const lastDone = runs.find(r => r.state === 'DONE');
  const base = { runs, current, last, lastDone };
  if (current) return { ...base, kind: current.state === 'RUNNING' ? 'running' : 'held' };
  if (s.state === 'PAUSED') return { ...base, kind: 'paused' };
  if (last && last.state === 'ERROR') return { ...base, kind: 'failed' };
  // An interval of 0 leaves the start to the unrepaired threshold: there is no due date.
  const interval = s.scheduled_days_between * DAY;
  if (s.state === 'ACTIVE' && interval > 0) {
    const due = lastDone ? millis(lastDone.start_time) + interval : null;
    const missed = millis(s.next_activation) < now - HOUR;
    const late = due ? due + DAY < now : runs.length > 0 && !since && millis(s.creation_time) + interval + DAY < now;
    if (missed || late) return { ...base, kind: 'overdue', due: due || millis(s.next_activation) };
  }
  return { ...base, kind: last ? 'ok' : 'new' };
}
