// A state with its colour. Colour is only ever used for state in this UI, and always with words.
import { html } from '../vendor/preact-htm.js';

const STATES = {
  RUNNING: ['running', 'Running'], STARTED: ['running', 'Running'], ACTIVE: ['done', 'Active'],
  PAUSED: ['paused', 'Paused'], DONE: ['done', 'Done'], NOT_STARTED: ['neutral', 'Not started'],
  ERROR: ['error', 'Failed'], ABORTED: ['neutral', 'Aborted'], DELETED: ['neutral', 'Deleted'],
};

export function stateLabel(state) {
  return (STATES[state] || [])[1] || String(state || '');
}

export function Pill({ state, children }) {
  return html`<span class="pill pill-${(STATES[state] || ['neutral'])[0]}">${children ?? stateLabel(state)}</span>`;
}
