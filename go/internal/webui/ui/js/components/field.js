// A labelled form field with an optional hint under it.
import { html } from '../vendor/preact-htm.js';

export function Field({ label, id, hint, children }) {
  return html`
    <div class="form-row">
      <label for=${id}>${label}</label>
      ${children}
      ${hint && html`<p class="hint">${hint}</p>`}
    </div>`;
}
