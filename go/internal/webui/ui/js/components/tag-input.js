// A multi-value input: chosen values as removable tags, new ones picked from a datalist of
// options (Enter, comma or picking a suggestion adds; Backspace on an empty input removes the
// last). Only values among the options are accepted. No select library.
import { html, useState } from '../vendor/preact-htm.js';
import { CloseIcon } from './icons.js';

export function TagInput({ id, options, values, onChange, disabled, placeholder }) {
  const [text, setText] = useState('');
  const listId = id + '_options';
  const free = options.filter(o => !values.includes(o));

  const add = v => {
    const value = v.trim();
    if (!value || !free.includes(value)) return false;
    onChange([...values, value]);
    setText('');
    return true;
  };
  const onInput = e => {
    const v = e.target.value;
    // Picking a datalist suggestion fills the whole value at once: take it.
    if (e.inputType === undefined || e.inputType === 'insertReplacementText') {
      if (add(v)) return;
    }
    setText(v);
  };
  const onKeyDown = e => {
    if (e.key === 'Enter' || e.key === ',') {
      e.preventDefault();
      add(text);
    } else if (e.key === 'Backspace' && text === '' && values.length) {
      onChange(values.slice(0, -1));
    }
  };

  return html`
    <div class=${'tag-input' + (disabled ? ' disabled' : '')}>
      ${values.map(v => html`
        <span class="tag" key=${v}>${v}
          <button type="button" aria-label=${'Remove ' + v} disabled=${disabled}
            onClick=${() => onChange(values.filter(x => x !== v))}><${CloseIcon} /></button>
        </span>`)}
      <input type="text" id=${id} list=${listId} value=${text} disabled=${disabled} autocomplete="off"
        placeholder=${values.length ? '' : placeholder} onInput=${onInput} onKeyDown=${onKeyDown}
        onBlur=${() => add(text)} />
      <datalist id=${listId}>${free.map(o => html`<option key=${o} value=${o} />`)}</datalist>
    </div>`;
}
