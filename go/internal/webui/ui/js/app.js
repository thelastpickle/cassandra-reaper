// The single-page app: hash routes rendered inside the Shell.
import { html, render } from './vendor/preact-htm.js';
import { applyTheme } from './lib/theme.js';
import { useRoute, hashFor } from './lib/router.js';
import { Shell } from './components/shell.js';
import { Clusters } from './screens/clusters.js';
import { Repairs } from './screens/repairs.js';
import { Segments } from './screens/segments.js';

applyTheme();

// Old links (index.html?currentCluster=x) carry the cluster in the query: move it into the hash.
function migrateSearch() {
  const q = new URLSearchParams(location.search);
  if (!q.has('currentCluster')) return;
  const c = q.get('currentCluster');
  const h = location.hash.replace(/^#/, '');
  const i = h.indexOf('?');
  const params = new URLSearchParams(i < 0 ? '' : h.slice(i + 1));
  if (c && c !== 'all' && c !== 'null') params.set('currentCluster', c);
  history.replaceState(null, '', location.pathname + hashFor((i < 0 ? h : h.slice(0, i)) || '/clusters', params));
}
migrateSearch();

function Placeholder({ title }) {
  return html`<p class="muted">The ${title} screen is not built yet.</p>`;
}

// Routes: pattern on the hash path, the sidebar entry it highlights, and the screen. A
// pattern's capture groups are passed to the screen as `args`.
const ROUTES = [
  { pattern: /^\/clusters$/, active: 'clusters', screen: ({ params }) => html`<${Clusters} params=${params} />` },
  { pattern: /^\/repairs$/, active: 'repairs', screen: ({ params }) => html`<${Repairs} params=${params} />` },
  { pattern: /^\/repairs\/([^/]+)\/segments$/, active: 'repairs', screen: ({ args }) => html`<${Segments} args=${args} />` },
  { pattern: /^\/schedules$/, active: 'schedules', screen: () => html`<${Placeholder} title="Schedules" />` },
];

function App() {
  const { path, params } = useRoute();
  let route = ROUTES[0];
  let args = [];
  for (const r of ROUTES) {
    const m = r.pattern.exec(path);
    if (m) {
      route = r;
      args = m.slice(1).map(decodeURIComponent);
      break;
    }
  }
  return html`<${Shell} active=${route.active}>${route.screen({ params, args })}<//>`;
}

render(html`<${App} />`, document.getElementById('app'));
