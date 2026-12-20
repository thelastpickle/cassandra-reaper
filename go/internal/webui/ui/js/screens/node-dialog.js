// The popup for one node: host id, address, DC/rack, status and its tokens.
import { html, useState, useEffect } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { fmtBytes } from '../lib/format.js';
import { Dialog } from '../components/dialog.js';
import { Pill } from '../components/pill.js';

export function nodeUp(node) {
  return String(node.status || '').endsWith('UP');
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
    <${Dialog} open=${true} title=${'Endpoint ' + node.endpoint + (stargate ? ' (Stargate)' : '')} onClose=${onClose} className="node-dialog">
      ${availability !== 'ALL' && html`<p class="alert alert-warning">Reaper is configured with datacenterAvailability=${availability}: nodes in unreachable datacenters may show no live data.</p>`}
      <dl class="fields">
        <div><dt>Host id</dt><dd>${node.hostId}</dd></div>
        <div><dt>Address</dt><dd>${node.endpoint}</dd></div>
        <div><dt>Datacenter / Rack</dt><dd>${node.dc} / ${node.rack}</dd></div>
        <div><dt>Node type</dt><dd>${stargate ? 'Stargate' : 'Cassandra'}</dd></div>
        <div><dt>Release version</dt><dd>${node.releaseVersion}</dd></div>
        ${!stargate && html`
          <div><dt>Status</dt><dd><${Pill} state=${nodeUp(node) ? 'DONE' : 'ERROR'}>${node.status}<//></dd></div>
          <div><dt>Severity</dt><dd>${node.severity}</dd></div>
          <div><dt>Data size on disk</dt><dd>${fmtBytes(node.load)}</dd></div>`}
      </dl>
      ${!stargate && html`
        <h3 class="section-title">Tokens${tokens ? ` (${tokens.length})` : ''}</h3>
        <div class="tokens">${tokenError ? 'Could not load the tokens: ' + tokenError : tokens === null ? 'Loading...' : tokens.length === 0 ? 'No tokens' : tokens.map(t => html`<div key=${t}>${t}</div>`)}</div>`}
    <//>`;
}
