// toast(message, kind) shows a short notice in #toasts (created if index.html lacks it).
import { html, render } from '../vendor/preact-htm.js';

const LIFETIME = { success: 3000, info: 3000, error: 6000 };
let items = [];
let nextId = 1;

function container() {
  let el = document.getElementById('toasts');
  if (!el) {
    el = document.createElement('div');
    el.id = 'toasts';
    document.body.appendChild(el);
  }
  return el;
}

function dismiss(id) {
  items = items.filter(t => t.id !== id);
  draw();
}

function draw() {
  render(html`${items.map(t => html`
    <div key=${t.id} class=${'toast toast-' + t.kind} role=${t.kind === 'error' ? 'alert' : 'status'}
      onClick=${() => dismiss(t.id)}>${t.message}</div>`)}`, container());
}

export function toast(message, kind = 'info') {
  const id = nextId++;
  items = [...items, { id, message: String(message), kind }];
  draw();
  setTimeout(() => dismiss(id), LIFETIME[kind] || 3000);
}
