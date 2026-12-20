// A modal on a native <dialog>: open shows it, Escape or the close button call onClose.
import { html, useEffect, useRef } from '../vendor/preact-htm.js';
import { CloseIcon } from './icons.js';

export function Dialog({ open, title, onClose, className, children }) {
  const ref = useRef(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    const d = ref.current;
    if (open && !d.open) d.showModal();
    if (!open && d.open) d.close();
  }, [open]);

  useEffect(() => {
    const d = ref.current;
    // Escape closes the native dialog itself; report it so the owner's state follows.
    const onNativeClose = () => onCloseRef.current && onCloseRef.current();
    d.addEventListener('close', onNativeClose);
    return () => d.removeEventListener('close', onNativeClose);
  }, []);

  return html`
    <dialog ref=${ref} class=${'dialog' + (className ? ' ' + className : '')}>
      ${open && html`
        <header class="dialog-header">
          <h2>${title}</h2>
          <button type="button" class="icon-button" aria-label="Close" onClick=${() => onClose && onClose()}><${CloseIcon} /></button>
        </header>
        <div class="dialog-body">${children}</div>`}
    </dialog>`;
}
