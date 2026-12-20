// A status pill with a leading dot, coloured by state.
import { html } from '../vendor/preact-htm.js';

const KINDS = {
  RUNNING: 'running', ACTIVE: 'running',
  PAUSED: 'paused',
  DONE: 'done',
  ERROR: 'error', ABORTED: 'error', DELETED: 'error',
};

export function pillKind(state) {
  return KINDS[String(state || '').toUpperCase()] || 'neutral';
}

export function Pill({ state, children }) {
  return html`<span class="pill pill-${pillKind(state)}">${children ?? state}</span>`;
}
