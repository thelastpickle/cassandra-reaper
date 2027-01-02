// The single-page app: hash routes rendered inside the Shell.
import { html, render } from './vendor/preact-htm.js';
import { applyTheme } from './lib/theme.js';
import { useRoute, hashFor } from './lib/router.js';
import { Shell } from './components/shell.js';
import { Overview } from './screens/overview.js';
import { Clusters } from './screens/clusters.js';
import { Repairs } from './screens/repairs.js';
import { Schedules } from './screens/schedules.js';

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

// Routes: pattern on the hash path, the navigation entry it highlights, and the screen. A
// pattern's capture groups are passed to the screen as `args`.
const ROUTES = [
  { pattern: /^\/overview$/, active: 'overview', screen: ({ params }) => html`<${Overview} params=${params} />` },
  { pattern: /^\/clusters$/, active: 'clusters', screen: ({ params }) => html`<${Clusters} params=${params} />` },
  { pattern: /^\/repairs$/, active: 'repairs', screen: ({ params }) => html`<${Repairs} params=${params} />` },
  { pattern: /^\/repairs\/([^/]+)\/segments$/, active: 'repairs', screen: ({ params, args }) => html`<${Repairs} params=${params} segmentsOf=${args[0]} />` },
  { pattern: /^\/schedules$/, active: 'schedules', screen: ({ params }) => html`<${Schedules} params=${params} />` },
];

function App() {
  const { path, params } = useRoute();
  let route = ROUTES[0];
  let args = [];
  for (const r of ROUTES) {
    const m = r.pattern.exec(path);
    if (m) {
      try {
        args = m.slice(1).map(decodeURIComponent);
        route = r;
      } catch {
        // A malformed %-escape in the hash: show the overview instead of throwing.
      }
      break;
    }
  }
  return html`<${Shell} active=${route.active}>${route.screen({ params, args })}<//>`;
}

render(html`<${App} />`, document.getElementById('app'));
