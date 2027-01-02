// The Clusters screen: each cluster with its nodes by datacenter and rack.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { fmtBytes } from '../lib/format.js';
import { hashFor, navigate } from '../lib/router.js';
import { plural } from '../lib/repairs.js';
import { Confirm } from '../components/confirm.js';
import { Dialog } from '../components/dialog.js';
import { Menu } from '../components/menu.js';
import { toast } from '../components/toast.js';
import { ClusterForm } from './cluster-form.js';
import { NodeDialog, clusterNodes, nodeTree, nodeUp } from './node-dialog.js';

const LABELLED = 48; // nodes: a larger cluster gets unlabelled squares

const load = nodes => nodes.reduce((t, n) => t + (n.load || 0), 0);

function Node({ n, max, compact, onPick }) {
  const down = n.type !== 'STARGATE' && !nodeUp(n);
  const text = `${n.endpoint}, ${down ? 'down' : 'up'}, ${fmtBytes(n.load)}`;
  return html`
    <button type="button" class=${'node' + (down ? ' node-down' : '') + (compact ? ' node-compact' : '')} title=${text} aria-label=${text}
      onClick=${() => onPick(n.endpoint)}>
      ${!compact && html`<span>${n.endpoint}</span><small>${down ? 'Down' : fmtBytes(n.load)}</small>
        <i style=${{ width: (max > 0 ? (100 * n.load) / max : 0) + '%' }}></i>`}
    </button>`;
}

function ClusterCard({ name, onForget, nodeFilter }) {
  const { data, error } = usePoll(() => api('GET', '/cluster/' + encodeURIComponent(name), { query: { limit: 50 } }), 5000, [name]);
  const [picked, setPicked] = useState(null);
  const [asking, setAsking] = useState(false);

  const tree = nodeTree(data);
  const nodes = clusterNodes(data);
  const down = nodes.filter(n => n.type !== 'STARGATE' && !nodeUp(n));
  const node = picked && nodes.find(n => n.endpoint === picked);
  const running = ((data && data.repair_runs) || []).filter(r => r.state === 'RUNNING').length;
  const schedules = ((data && data.repair_schedules) || []).length;
  const max = Math.max(0, ...nodes.map(n => n.load || 0));
  const to = path => hashFor(path, { currentCluster: name });

  return html`
    <section class="cluster-card">
      <header>
        <h3 class="cluster-name">${name}</h3>
        ${data && html`<p>
          ${down.length ? html`<span class="pill pill-error">${down.length} of ${plural(nodes.length, 'node')} down</span>`
            : html`<span class="pill pill-done">${nodes.length === 1 ? 'Its node is up' : `All ${nodes.length} nodes up`}</span>`}
          <span>${fmtBytes(load(nodes))} of data</span>
          <a href=${to('/repairs')}>${running ? plural(running, 'repair') + ' running' : 'No repair running'}</a>
          <a href=${to('/schedules')}>${schedules ? plural(schedules, 'schedule') : 'No schedules'}</a>
        </p>`}
        <${Menu} label=${`More actions for ${name}`} items=${[{ label: 'Forget cluster', danger: true, onSelect: () => setAsking(true) }]} />
      </header>
      ${error && html`<div class="alert">Could not load the cluster status${data ? ' (showing the last data)' : ''}: ${error.message}</div>`}
      <div class="datacenters">${Object.keys(tree).sort().map(dc => html`
        <div class="datacenter" key=${dc}>
          <h4>${dc} <span class="muted">${fmtBytes(load(Object.values(tree[dc]).flat()))}</span></h4>
          ${Object.keys(tree[dc]).sort().map(rack => html`
            <div class="rack" key=${rack}>
              <span class="muted">${rack}</span>
              <div class="nodes">${tree[dc][rack].filter(n => n.endpoint.includes(nodeFilter)).map(n => html`
                <${Node} key=${n.endpoint} n=${n} max=${max} compact=${nodes.length > LABELLED} onPick=${setPicked} />`)}</div>
            </div>`)}
        </div>`)}
      </div>
      ${node && html`<${NodeDialog} cluster=${name} node=${node} onClose=${() => setPicked(null)} />`}
      ${asking && (running ? html`
        <${Dialog} open=${true} title=${`${name} is being repaired`} onClose=${() => setAsking(false)} className="confirm-dialog">
          <p>Reaper cannot forget a cluster while a repair runs on it. Pause the running repairs first.</p>
          <div class="form-actions"><button type="button" class="button button-primary" onClick=${() => navigate(to('/repairs'))}>View repairs</button></div>
        <//>` : html`
        <${Confirm} title=${`Forget ${name}?`} action="Forget cluster" typed=${name} onClose=${() => setAsking(false)} onConfirm=${() => onForget(name)}>
          <p>Reaper deletes ${schedules ? `its ${plural(schedules, 'schedule')} and` : ''} its repair history, and stops repairing it. The cluster and its data are not touched.</p>
        <//>`)}
    </section>`;
}

export function Clusters({ params }) {
  const { data: names, error, refresh } = usePoll(() => api('GET', '/cluster'), 2000, []);
  const current = params.get('currentCluster');
  const [clusterFilter, setClusterFilter] = useState('');
  const [nodeFilter, setNodeFilter] = useState('');

  const forget = async name => {
    try {
      // Without force Reaper refuses a cluster that has any run or schedule.
      await api('DELETE', '/cluster/' + encodeURIComponent(name), { query: { force: true } });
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
    <div class="page-header"><h1>Clusters</h1><${ClusterForm} onAdded=${refresh} /></div>
    <div class="filters">
      ${!current && html`<input type="search" id="in_clusterFilter" aria-label="Find a cluster" placeholder="Find a cluster" value=${clusterFilter} onInput=${e => setClusterFilter(e.target.value)} />`}
      <input type="search" id="in_nodeFilter" aria-label="Find a node" placeholder="Find a node by address" value=${nodeFilter} onInput=${e => setNodeFilter(e.target.value)} />
    </div>
    ${error && html`<div class="alert">Could not load the clusters${names ? ' (showing the last data)' : ''}: ${error.message}</div>`}
    ${shown && shown.length === 0 && html`<p class="empty">${list.length ? 'No cluster matches.' : 'No clusters yet. Add one with the address of any of its nodes.'}</p>`}
    ${shown && shown.map(n => html`<${ClusterCard} key=${n} name=${n} onForget=${forget} nodeFilter=${nodeFilter} />`)}`;
}
