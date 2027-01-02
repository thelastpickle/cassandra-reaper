// Add a cluster by its seed node. Only the seed host is asked for; JMX settings are not
// part of Go Reaper.
import { html, useState } from '../vendor/preact-htm.js';
import { Dialog } from '../components/dialog.js';
import { Field } from '../components/field.js';
import { api } from '../lib/api.js';
import { toast } from '../components/toast.js';

export function ClusterForm({ onAdded }) {
  const [open, setOpen] = useState(false);
  const [seed, setSeed] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  const submit = async e => {
    e.preventDefault();
    if (!seed.trim() || busy) return;
    setBusy(true);
    setError('');
    try {
      await api('POST', '/cluster/auth', { form: { seedHost: seed.trim() } });
      toast('Cluster added', 'success');
      setSeed('');
      setOpen(false);
      onAdded();
    } catch (err) {
      setError(err.message || 'Could not add the cluster');
    } finally {
      setBusy(false);
    }
  };

  return html`
    <button type="button" class="button button-primary" onClick=${() => setOpen(true)}>Add cluster</button>
    <${Dialog} open=${open} title="Add cluster" onClose=${() => setOpen(false)} dismissable=${!busy} className="cluster-form">
      <form onSubmit=${submit}>
        <${Field} label="Address of any node" id="in_seed_node" hint="A host name or an IP address. Reaper finds the cluster's other nodes from it.">
          <input type="text" id="in_seed_node" autocomplete="off" placeholder="10.0.0.1" value=${seed} onInput=${e => setSeed(e.target.value)} />
        <//>
        ${error && html`<div class="alert" role="alert">${error}</div>`}
        <div class="form-actions">
          <button type="button" class="button" disabled=${busy} onClick=${() => setOpen(false)}>Cancel</button>
          <button type="submit" class="button button-primary" disabled=${!seed.trim() || busy}>${busy ? 'Connecting...' : 'Add cluster'}</button>
        </div>
      </form>
    <//>`;
}
