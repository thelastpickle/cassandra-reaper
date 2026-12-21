// A modal on a native <dialog>: open shows it, Escape or the close button call onClose. With
// dismissable false (e.g. while saving) Escape and the close button do nothing; if the browser
// closes the dialog anyway (a cancel it does not let us refuse), onClose is still called, so the
// owner's state always follows the native dialog.
import { html, useEffect, useRef } from '../vendor/preact-htm.js';
import { CloseIcon } from './icons.js';

export function Dialog({ open, title, onClose, className, children, dismissable = true }) {
  const ref = useRef(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const dismissableRef = useRef(dismissable);
  dismissableRef.current = dismissable;

  useEffect(() => {
    const d = ref.current;
    if (open && !d.open) d.showModal();
    if (!open && d.open) d.close();
  }, [open]);

  useEffect(() => {
    const d = ref.current;
    // Escape closes the native dialog itself; report it so the owner's state follows.
    const onNativeClose = () => onCloseRef.current && onCloseRef.current();
    const onCancel = e => { if (!dismissableRef.current) e.preventDefault(); };
    d.addEventListener('close', onNativeClose);
    d.addEventListener('cancel', onCancel);
    return () => {
      d.removeEventListener('close', onNativeClose);
      d.removeEventListener('cancel', onCancel);
    };
  }, []);

  return html`
    <dialog ref=${ref} class=${'dialog' + (className ? ' ' + className : '')}>
      ${open && html`
        <header class="dialog-header">
          <h2>${title}</h2>
          <button type="button" class="icon-button" aria-label="Close" disabled=${!dismissable}
            onClick=${() => dismissable && onClose && onClose()}><${CloseIcon} /></button>
        </header>
        <div class="dialog-body">${children}</div>`}
    </dialog>`;
}
