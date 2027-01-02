// Asks before an action that cannot be undone. With typed, the action stays disabled until that
// text is typed.
import { html, useState } from '../vendor/preact-htm.js';
import { Dialog } from './dialog.js';

export function Confirm({ title, action, typed, onConfirm, onClose, children }) {
  const [text, setText] = useState('');
  const ready = !typed || text === typed;
  const submit = e => {
    e.preventDefault();
    if (!ready) return;
    onClose();
    onConfirm();
  };
  return html`
    <${Dialog} open=${true} title=${title} onClose=${onClose} className="confirm-dialog">
      <form onSubmit=${submit}>
        ${children}
        ${typed && html`
          <div class="form-row">
            <label for="in_confirm">Type <b>${typed}</b> to confirm</label>
            <input type="text" id="in_confirm" autocomplete="off" value=${text} onInput=${e => setText(e.target.value)} />
          </div>`}
        <div class="form-actions">
          <button type="button" class="button" onClick=${onClose}>Cancel</button>
          <button type="submit" class="button button-danger" disabled=${!ready}>${action}</button>
        </div>
      </form>
    <//>`;
}
