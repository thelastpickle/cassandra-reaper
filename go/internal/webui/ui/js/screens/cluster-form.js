// Add a cluster by its seed node. Only the seed host is asked for; JMX settings are not
// part of Go Reaper.
import { html, useState } from '../vendor/preact-htm.js';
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

  if (!open) {
    return html`<button type="button" class="button button-primary" onClick=${() => setOpen(true)}>Add cluster</button>`;
  }
  return html`
    <form class="card cluster-form" onSubmit=${submit}>
      ${error && html`<div class="alert alert-error">${error}</div>`}
      <div class="form-row">
        <label for="in_seed_node">Seed node</label>
        <input type="text" id="in_seed_node" placeholder="hostname or ip" value=${seed} onInput=${e => setSeed(e.target.value)} />
      </div>
      <div class="form-actions">
        <button type="submit" class="button button-primary" disabled=${!seed.trim() || busy}>Add cluster</button>
        <button type="button" class="button button-ghost" onClick=${() => setOpen(false)}>Cancel</button>
      </div>
    </form>`;
}
