// The Clusters screen: one card per cluster, nodes grouped by datacenter and rack.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtBytes } from '../lib/format.js';
import { hashFor, navigate } from '../lib/router.js';
import { Dialog } from '../components/dialog.js';
import { Progress } from '../components/progress.js';
import { toast } from '../components/toast.js';
import { ClusterForm } from './cluster-form.js';
import { NodeDialog, nodeUp } from './node-dialog.js';

function sum(list, f) {
  return list.reduce((t, x) => t + (f(x) || 0), 0);
}

function Rack({ name, nodes, avg, onPick, nodeFilter }) {
  return html`
    <div class="rack">
      <div class="rack-name">${name} <span class="muted">${fmtBytes(sum(nodes, n => n.load))}</span></div>
      <div class="nodes">
        ${nodes.filter(n => n.endpoint.includes(nodeFilter)).map(n => {
          const kind = n.type === 'STARGATE' ? 'info' : nodeUp(n) ? 'up' : 'down';
          const opacity = avg > 0 ? Math.min(1, Math.max(0.35, 0.7 * (n.load / avg))) : 1;
          return html`<button type="button" key=${n.endpoint} class=${'node node-' + kind}
            style=${{ opacity }} title=${n.endpoint + ' (' + fmtBytes(n.load) + ')'}
            aria-label=${n.endpoint} onClick=${() => onPick(n.endpoint)}></button>`;
        })}
      </div>
    </div>`;
}

function Datacenter({ name, racks, onPick, nodeFilter }) {
  const all = Object.values(racks).flat();
  const avg = all.length ? sum(all, n => n.load) / all.length : 0;
  return html`
    <div class="datacenter">
      <div class="dc-name">${name} <span class="muted">${fmtBytes(sum(all, n => n.load))}</span></div>
      ${Object.keys(racks).sort().map(r => html`<${Rack} key=${r} name=${r} nodes=${racks[r]} avg=${avg} onPick=${onPick} nodeFilter=${nodeFilter} />`)}
    </div>`;
}

function ClusterCard({ name, onForget, nodeFilter }) {
  const { data, error } = usePoll(() => api('GET', '/cluster/' + encodeURIComponent(name)), 2000, [name]);
  const [picked, setPicked] = useState(null);
  const [confirm, setConfirm] = useState(false);

  const state = data && data.nodes_status && data.nodes_status.endpointStates && data.nodes_status.endpointStates[0];
  const dcs = (state && state.endpoints) || {};
  const nodes = Object.values(dcs).flatMap(racks => Object.values(racks).flat());
  const node = picked && nodes.find(n => n.endpoint === picked);
  const running = ((data && data.repair_runs) || []).filter(r => r.state === 'RUNNING');

  return html`
    <section class="card cluster-card">
      <header class="card-header">
        <h3 class="cluster-name">${name}</h3>
        <button type="button" class="button button-ghost" onClick=${() => navigate(hashFor('/repairs', { currentCluster: name }))}>Repairs</button>
        <button type="button" class="button button-danger" onClick=${() => setConfirm(true)}>Forget cluster</button>
      </header>
      ${error && html`<div class="alert alert-error">Could not load the cluster status${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
      <div class="cluster-stats">
        <span>Nodes <b>${nodes.length}</b></span>
        <span>Total load <b>${fmtBytes(state ? state.totalLoad : 0)}</b></span>
        <span>Running repairs <b>${running.length}</b></span>
      </div>
      <div class="datacenters">
        ${Object.keys(dcs).sort().map(dc => html`<${Datacenter} key=${dc} name=${dc} racks=${dcs[dc]} onPick=${setPicked} nodeFilter=${nodeFilter} />`)}
      </div>
      ${running.map(r => html`<div class="running-repair" key=${r.id}><span>${r.keyspace_name}</span><${Progress} value=${r.segments_repaired} max=${r.total_segments} /></div>`)}
      ${node && html`<${NodeDialog} cluster=${name} node=${node} onClose=${() => setPicked(null)} />`}
      <${Dialog} open=${confirm} title="Forget cluster" onClose=${() => setConfirm(false)}>
        <p>Forget cluster ${name}? Its repair runs and schedules are removed from Reaper; Cassandra is untouched.</p>
        <div class="form-actions">
          <button type="button" class="button button-danger" onClick=${() => { setConfirm(false); onForget(name); }}>Forget</button>
          <button type="button" class="button button-ghost" onClick=${() => setConfirm(false)}>Cancel</button>
        </div>
      <//>
    </section>`;
}

export function Clusters({ params }) {
  const { data: names, error, refresh } = usePoll(() => api('GET', '/cluster'), 2000, []);
  const current = params.get('currentCluster');
  const [clusterFilter, setClusterFilter] = useState('');
  const [nodeFilter, setNodeFilter] = useState('');

  const forget = async name => {
    try {
      await api('DELETE', '/cluster/' + encodeURIComponent(name));
      toast('Cluster forgotten', 'success');
      if (current === name) navigate(hashFor('/clusters', {}));
      refresh();
    } catch (err) {
      // A 401 is already on its way to login (api.js): no toast of its body.
      if (err.status !== 401) toast(err.message || 'Could not forget the cluster', 'error');
    }
  };

  const list = Array.isArray(names) ? names.slice().sort() : null;
  const shown = list && (current ? list.filter(n => n === current) : list).filter(n => n.includes(clusterFilter));
  return html`
    <div class="page-header"><span class="muted">${current ? 'Cluster ' + current : 'All clusters'}</span><${ClusterForm} onAdded=${refresh} /></div>
    <div class="filters">
      <input type="text" id="in_clusterFilter" placeholder="Start typing to filter clusters..." value=${clusterFilter} onInput=${e => setClusterFilter(e.target.value)} />
      <input type="text" id="in_nodeFilter" placeholder="Start typing to filter nodes..." value=${nodeFilter} onInput=${e => setNodeFilter(e.target.value)} />
    </div>
    ${error && html`<div class="alert alert-error">Could not load the clusters${names ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${shown && shown.length === 0 && html`<p class="muted">No clusters found</p>`}
    ${shown && shown.map(n => html`<${ClusterCard} key=${n} name=${n} onForget=${forget} nodeFilter=${nodeFilter} />`)}`;
}
