// The state-changing API calls. Each reports its outcome in a toast and answers whether it worked.
import { api } from './api.js';
import { toast } from '../components/toast.js';
import { runPath, runStep, schedulePath } from './repairs.js';

async function attempt(done, fn) {
  try {
    await fn();
    toast(done, 'success');
    return true;
  } catch (err) {
    // A 401 is already on its way to login (api.js): no toast of its body.
    if (err.status !== 401) toast(err.message || 'The request failed', 'error');
    return false;
  }
}

const setRunState = (id, state) => api('PUT', `${runPath(id)}/state/${state}`);
const setScheduleState = (id, state) => api('PUT', schedulePath(id), { query: { state } });

export const stepRun = run => attempt(runStep(run.state).done, () => setRunState(run.id, runStep(run.state).to));
export const abortRun = run => attempt('Repair aborted', () => setRunState(run.id, 'ABORTED'));
export const deleteRun = run => attempt('Repair deleted', () => api('DELETE', runPath(run.id), { query: { owner: run.owner } }));
export const setIntensity = (run, value) => attempt('Intensity saved', () => api('PUT', `${runPath(run.id)}/intensity/${encodeURIComponent(value)}`));

export const abortSegment = s => attempt(s.state === 'DONE' ? 'Segment will be repaired again' : 'Segment aborted',
  () => api('POST', `${runPath(s.runId)}/segments/abort/${encodeURIComponent(s.id)}`));

export const runNow = s => attempt(`Repair of ${s.keyspace_name} will start shortly`,
  () => api('POST', '/repair_schedule/start/' + encodeURIComponent(s.id)));
export const pauseSchedule = s => attempt('Schedule paused', () => setScheduleState(s.id, 'PAUSED'));
export const activateSchedule = s => attempt('Schedule activated', () => setScheduleState(s.id, 'ACTIVE'));

// Reaper refuses to delete an active schedule, so it is paused first.
export const deleteSchedule = s => attempt('Schedule deleted', async () => {
  if (s.state === 'ACTIVE') await setScheduleState(s.id, 'PAUSED');
  await api('DELETE', schedulePath(s.id), { query: { owner: s.owner } });
});
