// The popup for one node: host id, address, DC/rack, status and its tokens.
import { html, useState, useEffect } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { fmtBytes } from '../lib/format.js';
import { Dialog } from '../components/dialog.js';
import { Pill } from '../components/pill.js';

export function nodeUp(node) {
  return String(node.status || '').endsWith('UP');
}

// clusterNodes is every node of a GET /cluster/{name} answer.
export function clusterNodes(status) {
  return Object.values(nodeTree(status)).flatMap(racks => Object.values(racks).flat());
}

// nodeTree is its nodes by datacenter, then rack.
export function nodeTree(status) {
  const state = status && status.nodes_status && status.nodes_status.endpointStates && status.nodes_status.endpointStates[0];
  return (state && state.endpoints) || {};
}

export function NodeDialog({ cluster, node, onClose }) {
  const [tokens, setTokens] = useState(null);
  const [tokenError, setTokenError] = useState('');
  const [availability, setAvailability] = useState('ALL');
  const stargate = node.type === 'STARGATE';

  useEffect(() => {
    let alive = true;
    if (!stargate) {
      api('GET', `/node/tokens/${encodeURIComponent(cluster)}/${encodeURIComponent(node.endpoint)}`)
        .then(t => alive && setTokens(Array.isArray(t) ? t : []))
        .catch(e => alive && setTokenError(e.message || 'failed'));
    }
    api('GET', '/reaper/datacenterAvailability')
      .then(c => alive && c && setAvailability(c.datacenterAvailability || 'ALL'))
      .catch(() => {});
    return () => { alive = false; };
  }, [cluster, node.endpoint]);

  return html`
    <${Dialog} open=${true} title=${(stargate ? 'Stargate node ' : 'Node ') + node.endpoint} onClose=${onClose} className="node-dialog">
      ${availability !== 'ALL' && html`<p class="alert alert-note">Reaper is configured with datacenterAvailability=${availability}: nodes in unreachable datacenters may show no live data.</p>`}
      <dl class="facts">
        <div><dt>Host id</dt><dd>${node.hostId}</dd></div>
        <div><dt>Datacenter and rack</dt><dd>${node.dc}, ${node.rack}</dd></div>
        <div><dt>Version</dt><dd>${node.releaseVersion}</dd></div>
        ${!stargate && html`
          <div><dt>Status</dt><dd><${Pill} state=${nodeUp(node) ? 'DONE' : 'ERROR'}>${nodeUp(node) ? 'Up' : 'Down'}<//> <span class="muted">${node.status}</span></dd></div>
          <div><dt>Severity</dt><dd>${node.severity}</dd></div>
          <div><dt>Data size on disk</dt><dd>${fmtBytes(node.load)}</dd></div>`}
      </dl>
      ${!stargate && html`
        <h3>Tokens${tokens ? ` (${tokens.length})` : ''}</h3>
        <div class="tokens">${tokenError ? 'Could not load the tokens: ' + tokenError : tokens === null ? 'Loading...' : tokens.length === 0 ? 'No tokens' : tokens.map(t => html`<div key=${t}>${t}</div>`)}</div>`}
    <//>`;
}
