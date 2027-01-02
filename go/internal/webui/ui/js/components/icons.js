// Inline SVG icons (no icon font): 24x24 stroke icons that take the text colour.
import { html } from '../vendor/preact-htm.js';

const icon = children => () => html`
  <svg class="icon" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor"
    stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${children}</svg>`;

// The mark: a token ring with one range being repaired.
export const LogoIcon = () => html`
  <svg class="icon logo" viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="4" aria-hidden="true">
    <circle cx="12" cy="12" r="9" opacity="0.35" /><path d="M12 3a9 9 0 0 1 9 9" />
  </svg>`;

export const SunIcon = icon(html`<circle cx="12" cy="12" r="4" /><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" />`);
export const MoonIcon = icon(html`<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z" />`);
export const CloseIcon = icon(html`<path d="M18 6 6 18M6 6l12 12" />`);
export const MoreIcon = icon(html`<path d="M5 12h.01M12 12h.01M19 12h.01" stroke-width="3.5" />`);
