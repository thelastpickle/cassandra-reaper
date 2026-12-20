// Old page names (repair.html?currentCluster=x, segments.html?repairRunId=id, ...) redirect to
// the matching hash route of index.html, keeping the cluster.
import { url } from './lib/prefix.js';
import { hashFor } from './lib/router.js';

const PATHS = { 'repair.html': '/repairs', 'schedules.html': '/schedules', 'snapshot.html': '/clusters' };

const page = location.pathname.split('/').pop();
const q = new URLSearchParams(location.search);
let path = PATHS[page] || '/clusters';
if (page === 'segments.html') {
  const id = q.get('repairRunId');
  path = id ? `/repairs/${encodeURIComponent(id)}/segments` : '/repairs';
}
const cluster = q.get('currentCluster');
const params = cluster && cluster !== 'all' && cluster !== 'null' ? { currentCluster: cluster } : {};
location.replace(url('/webui/index.html') + hashFor(path, params));
