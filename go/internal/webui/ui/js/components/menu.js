// A "more actions" menu on the browser's popover: it sits above everything (a scrolling table does
// not clip it) and closes on Escape or a click elsewhere without code here.
import { html, useEffect, useRef, useState } from '../vendor/preact-htm.js';
import { MoreIcon } from './icons.js';

let nextId = 1;

// items: {label, onSelect, danger}.
export function Menu({ label, items }) {
  const [id] = useState(() => 'menu_' + nextId++);
  const button = useRef(null);
  const list = useRef(null);

  useEffect(() => {
    const el = list.current;
    const close = () => el.hidePopover();
    const onToggle = e => {
      const open = e.newState === 'open';
      (open ? window.addEventListener : window.removeEventListener)('scroll', close, true);
      if (!open) return;
      const at = button.current.getBoundingClientRect();
      const up = at.bottom > window.innerHeight - 180;
      el.style.right = `${document.documentElement.clientWidth - at.right}px`;
      el.style.top = up ? 'auto' : `${at.bottom + 4}px`;
      el.style.bottom = up ? `${window.innerHeight - at.top + 4}px` : 'auto';
    };
    el.addEventListener('beforetoggle', onToggle);
    return () => {
      el.removeEventListener('beforetoggle', onToggle);
      window.removeEventListener('scroll', close, true);
    };
  }, []);

  return html`
    <button type="button" class="icon-button more" ref=${button} popovertarget=${id} aria-label=${label} title=${label}><${MoreIcon} /></button>
    <div class="menu" id=${id} ref=${list} popover="auto">
      ${items.map(i => html`
        <button type="button" key=${i.label} class=${i.danger ? 'danger' : ''}
          onClick=${() => { list.current.hidePopover(); i.onSelect(); }}>${i.label}</button>`)}
    </div>`;
}
