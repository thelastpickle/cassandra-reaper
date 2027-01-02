// A thin progress bar; value out of max (default 100), coloured by the run's state.
import { html } from '../vendor/preact-htm.js';

export function Progress({ value, max = 100, label, state = 'RUNNING' }) {
  const pct = max > 0 ? Math.min(100, Math.max(0, (100 * (value || 0)) / max)) : 0;
  return html`
    <div class=${'progress progress-' + state.toLowerCase()} role="progressbar" aria-valuemin="0" aria-valuemax="100"
      aria-valuenow=${Math.round(pct)} aria-label=${label} title=${label}>
      <i style=${{ width: pct + '%' }}></i>
    </div>`;
}
