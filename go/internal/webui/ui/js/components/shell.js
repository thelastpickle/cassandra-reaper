// The app chrome: sidebar (brand, nav, report-a-bug), header (title, cluster selector, theme
// toggle, logout), the server-down banner and the version dialog.
import { html, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { url } from '../lib/prefix.js';
import { useRoute, hashFor, navigate } from '../lib/router.js';
import { getToken, clearToken } from '../lib/session.js';
import { getTheme, toggleTheme } from '../lib/theme.js';
import { Dialog } from './dialog.js';
import {
  LogoIcon, ClustersIcon, RepairsIcon, SchedulesIcon, SunIcon, MoonIcon, LogoutIcon, BugIcon,
} from './icons.js';

const REPO = 'https://github.com/thelastpickle/cassandra-reaper';
const POLL_MS = 2000;

const NAV = [
  { id: 'clusters', label: 'Clusters', path: '/clusters', Icon: ClustersIcon },
  { id: 'repairs', label: 'Repairs', path: '/repairs', Icon: RepairsIcon },
  { id: 'schedules', label: 'Schedules', path: '/schedules', Icon: SchedulesIcon },
];

function meta(name) {
  const el = document.querySelector(`meta[name="${name}"]`);
  return (el && el.content) || '';
}

const BUILD = { version: meta('reaper-version'), sha: meta('reaper-git-sha'), date: meta('reaper-build-date') };

function bugUrl() {
  return `${REPO}/issues/new?body=` + encodeURIComponent(`**Spotted on ${BUILD.version}${BUILD.sha ? ` (${BUILD.sha})` : ''}**`);
}

function VersionDialog({ open, onClose }) {
  return html`
    <${Dialog} open=${open} title=${'Version ' + (BUILD.version || 'unknown')} onClose=${onClose} className="version-dialog">
      ${BUILD.sha && html`
        <h3>Git commit</h3>
        <p><a href=${`${REPO}/commit/${BUILD.sha}`} target="_blank" rel="noopener noreferrer">${`${REPO}/commit/${BUILD.sha}`}</a></p>`}
      ${BUILD.date && html`<h3>Build date</h3><p>${BUILD.date}</p>`}
    <//>`;
}

function ServerBanner() {
  const { error } = usePoll(() => api('GET', '/ping'), POLL_MS, []);
  return error ? html`<div class="banner banner-error" role="alert">Reaper server is not available</div>` : null;
}

function ClusterSelect({ path, params }) {
  const { data } = usePoll(() => api('GET', '/cluster'), POLL_MS, []);
  const current = params.get('currentCluster') || '';
  const names = Array.isArray(data) ? data : [];
  const onChange = e => {
    const next = new URLSearchParams(params);
    if (e.target.value) next.set('currentCluster', e.target.value);
    else next.delete('currentCluster');
    navigate(hashFor(path, next));
  };
  return html`
    <label class="cluster-select">
      <span class="muted">Cluster</span>
      <select value=${current} onChange=${onChange}>
        <option value="">All clusters</option>
        ${names.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
        ${current && !names.includes(current) && html`<option value=${current}>${current}</option>`}
      </select>
    </label>`;
}

function ThemeToggle() {
  const [theme, setTheme] = useState(getTheme);
  const other = theme === 'light' ? 'dark' : 'light';
  return html`
    <button type="button" class="icon-button theme-toggle" title=${`Switch to ${other} theme`}
      aria-label=${`Switch to ${other} theme`} onClick=${() => setTheme(toggleTheme())}>
      ${theme === 'light' ? html`<${MoonIcon} />` : html`<${SunIcon} />`}
    </button>`;
}

function logout() {
  clearToken();
  location.assign(url('/webui/login.html'));
}

export function Shell({ active, children }) {
  const { path, params } = useRoute();
  const [versionOpen, setVersionOpen] = useState(false);
  const cluster = params.get('currentCluster');
  const keep = cluster ? { currentCluster: cluster } : {};
  const title = (NAV.find(n => n.id === active) || {}).label || '';
  return html`
    <div class="layout">
      <nav class="sidebar">
        <button type="button" class="brand" title="Version" onClick=${() => setVersionOpen(true)}>
          <${LogoIcon} /><span>Reaper</span>${BUILD.version && html`<small>${BUILD.version}</small>`}
        </button>
        <ul class="nav">
          ${NAV.map(n => html`
            <li key=${n.id}>
              <a href=${hashFor(n.path, keep)} class=${n.id === active ? 'active' : ''}
                aria-current=${n.id === active ? 'page' : undefined}><${n.Icon} /> ${n.label}</a>
            </li>`)}
        </ul>
        <div class="sidebar-footer">
          <a href=${bugUrl()} target="_blank" rel="noopener noreferrer"><${BugIcon} /> Report a bug</a>
        </div>
      </nav>
      <div class="main">
        <${ServerBanner} />
        <header class="topbar">
          <h1>${title}</h1>
          <div class="topbar-actions">
            <${ClusterSelect} path=${path} params=${params} />
            <${ThemeToggle} />
            ${getToken() && html`
              <button type="button" class="button button-ghost logout" onClick=${logout}><${LogoutIcon} /> Logout</button>`}
          </div>
        </header>
        <main class="content">${children}</main>
      </div>
    </div>
    <${VersionDialog} open=${versionOpen} onClose=${() => setVersionOpen(false)} />`;
}
