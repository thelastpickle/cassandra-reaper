// The app chrome: the top bar (brand, navigation, cluster scope, theme, log out), the server-down
// banner and the About dialog.
import { html, useEffect, useState } from '../vendor/preact-htm.js';
import { api } from '../lib/api.js';
import { usePoll } from '../lib/poll.js';
import { url } from '../lib/prefix.js';
import { useRoute, hashFor, navigate } from '../lib/router.js';
import { getToken, clearToken } from '../lib/session.js';
import { getTheme, toggleTheme } from '../lib/theme.js';
import { Dialog } from './dialog.js';
import { LogoIcon, SunIcon, MoonIcon } from './icons.js';

const REPO = 'https://github.com/thelastpickle/cassandra-reaper';
const POLL_MS = 2000;

const NAV = [
  { id: 'overview', label: 'Overview', path: '/overview' },
  { id: 'clusters', label: 'Clusters', path: '/clusters' },
  { id: 'repairs', label: 'Repairs', path: '/repairs' },
  { id: 'schedules', label: 'Schedules', path: '/schedules' },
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
      <dl class="facts">
        ${BUILD.sha && html`<div><dt>Git commit</dt><dd><a href=${`${REPO}/commit/${BUILD.sha}`} target="_blank" rel="noopener noreferrer">${BUILD.sha.slice(0, 12)}</a></dd></div>`}
        ${BUILD.date && html`<div><dt>Build date</dt><dd>${BUILD.date}</dd></div>`}
      </dl>
      <p><a href=${bugUrl()} target="_blank" rel="noopener noreferrer">Report a bug</a></p>
    <//>`;
}

function ServerBanner() {
  const { error } = usePoll(() => api('GET', '/ping'), POLL_MS, []);
  return error ? html`<div class="banner" role="alert">Reaper server is not available. This page shows the last data it received and keeps retrying.</div>` : null;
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
    <select class="cluster-select" aria-label="Cluster" value=${current} onChange=${onChange}>
      <option value="">All clusters</option>
      ${names.map(n => html`<option key=${n} value=${n}>${n}</option>`)}
      ${current && !names.includes(current) && html`<option value=${current}>${current}</option>`}
    </select>`;
}

function ThemeToggle() {
  const [theme, setTheme] = useState(getTheme);
  const label = `Switch to ${theme === 'light' ? 'dark' : 'light'} theme`;
  return html`
    <button type="button" class="icon-button theme-toggle" title=${label} aria-label=${label} onClick=${() => setTheme(toggleTheme())}>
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
  useEffect(() => { document.title = `${NAV.find(n => n.id === active).label} - Reaper`; }, [active]);
  return html`
    <header class="topbar">
      <button type="button" class="brand" title="Version and build" onClick=${() => setVersionOpen(true)}>
        <${LogoIcon} /><span>Reaper</span>
      </button>
      <nav class="nav" aria-label="Main">
        ${NAV.map(n => html`
          <a key=${n.id} href=${hashFor(n.path, keep)} class=${n.id === active ? 'active' : ''}
            aria-current=${n.id === active ? 'page' : undefined}>${n.label}</a>`)}
      </nav>
      <div class="topbar-actions">
        <${ClusterSelect} path=${path} params=${params} />
        <${ThemeToggle} />
        ${getToken() && html`<button type="button" class="button logout" onClick=${logout}>Log out</button>`}
      </div>
    </header>
    <${ServerBanner} />
    <main class="content">${children}</main>
    <${VersionDialog} open=${versionOpen} onClose=${() => setVersionOpen(false)} />`;
}
