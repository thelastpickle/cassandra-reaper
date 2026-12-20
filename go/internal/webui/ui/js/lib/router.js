// Hash routing: #/repairs?currentCluster=x is {path: '/repairs', params: currentCluster=x}.
import { useState, useEffect } from '../vendor/preact-htm.js';

export function parseHash(hash) {
  const h = hash.replace(/^#/, '');
  const i = h.indexOf('?');
  const path = i < 0 ? h : h.slice(0, i);
  return { path: path || '/clusters', params: new URLSearchParams(i < 0 ? '' : h.slice(i + 1)) };
}

// hashFor builds '#<path>?<params>', leaving out empty values.
export function hashFor(path, params) {
  const q = new URLSearchParams();
  for (const [k, v] of new URLSearchParams(params || {})) {
    if (v) q.set(k, v);
  }
  const s = q.toString();
  return '#' + path + (s ? '?' + s : '');
}

export function useRoute() {
  const [route, setRoute] = useState(() => parseHash(location.hash));
  useEffect(() => {
    const onChange = () => setRoute(parseHash(location.hash));
    window.addEventListener('hashchange', onChange);
    return () => window.removeEventListener('hashchange', onChange);
  }, []);
  return route;
}

export function navigate(hash) {
  location.hash = hash;
}
