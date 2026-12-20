// Inline SVG icons (no icon font): 24x24 stroke icons that take the text colour.
import { html } from '../vendor/preact-htm.js';

const icon = children => () => html`
  <svg class="icon" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor"
    stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${children}</svg>`;

export const LogoIcon = () => html`
  <svg class="icon logo" viewBox="0 0 24 24" width="18" height="18" aria-hidden="true">
    <path d="M12 2 22 12 12 22 2 12Z" fill="currentColor" />
  </svg>`;

export const ClustersIcon = icon(html`<circle cx="12" cy="5" r="2.5" /><circle cx="5" cy="18" r="2.5" /><circle cx="19" cy="18" r="2.5" /><path d="M12 7.5v4M12 11.5 6.5 16M12 11.5l5.5 4.5" />`);
export const RepairsIcon = icon(html`<path d="M14.7 6.3a4 4 0 0 0 5 5L22 14l-2 2-2.4-2.3a4 4 0 0 0-5.2 5.2L10 21l-7-7 2.1-2.4a4 4 0 0 0 5.2-5.2L8 4l2-2 2.7 2.3a4 4 0 0 0 2 2Z" />`);
export const SchedulesIcon = icon(html`<rect x="3" y="5" width="18" height="16" rx="2" /><path d="M16 3v4M8 3v4M3 10h18" />`);
export const SunIcon = icon(html`<circle cx="12" cy="12" r="4" /><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" />`);
export const MoonIcon = icon(html`<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z" />`);
export const LogoutIcon = icon(html`<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9" />`);
export const BugIcon = icon(html`<rect x="8" y="6" width="8" height="14" rx="4" /><path d="M12 20v-9M3 13h5M16 13h5M4 7l4 2M20 7l-4 2M4 19l4-2M20 19l-4-2M9 6a3 3 0 0 1 6 0" />`);
export const CloseIcon = icon(html`<path d="M18 6 6 18M6 6l12 12" />`);
