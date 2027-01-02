// The login page: POST /login, keep the token in the jwtToken cookie, return to the app.
import { html, render, useState } from './vendor/preact-htm.js';
import { url } from './lib/prefix.js';
import { setToken, safeNext } from './lib/session.js';
import { applyTheme } from './lib/theme.js';
import { LogoIcon } from './components/icons.js';

applyTheme();

// The server's /webui filter redirects index.html#/route here and the browser keeps the
// fragment: turn it into ?next= so the route survives (replaceState is not a navigation).
const query = new URLSearchParams(location.search);
if (!query.has('next') && location.hash) {
  query.set('next', location.hash);
  history.replaceState(null, '', location.pathname + '?next=' + encodeURIComponent(location.hash));
}

function goToApp() {
  location.assign(url('/webui/index.html') + safeNext(query.get('next') || ''));
}

// errorText is the message of a JSON error body ({code, message}), else the body as is.
function errorText(text, status) {
  try {
    const j = JSON.parse(text);
    if (j && typeof j.message === 'string') return j.message;
  } catch {
    // not JSON
  }
  return text || `Login failed (HTTP ${status})`;
}

function LoginForm() {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [rememberMe, setRememberMe] = useState(false);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  const submit = async e => {
    e.preventDefault();
    setBusy(true);
    setError('');
    try {
      const res = await fetch(url('/login'), {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: new URLSearchParams({ username, password, rememberMe: String(rememberMe) }),
      });
      if (res.status === 404) return goToApp(); // access control is off
      const text = await res.text();
      if (!res.ok) throw new Error(errorText(text, res.status));
      const body = JSON.parse(text);
      if (body && body.token) setToken(body.token, rememberMe);
      goToApp();
    } catch (err) {
      setError(err.message || String(err));
      setBusy(false);
    }
  };

  return html`
    <main class="login">
      <form class="login-card" onSubmit=${submit}>
        <div class="login-brand"><${LogoIcon} /> <h1>Reaper</h1></div>
        <div class="form-row"><label for="in_username">Username</label>
        <input id="in_username" type="text" autocomplete="username" required value=${username}
          onInput=${e => setUsername(e.target.value)} /></div>
        <div class="form-row"><label for="in_password">Password</label>
        <input id="in_password" type="password" autocomplete="current-password" required value=${password}
          onInput=${e => setPassword(e.target.value)} /></div>
        <label class="check">
          <input id="in_rememberMe" type="checkbox" checked=${rememberMe} onChange=${e => setRememberMe(e.target.checked)} />
          Keep me logged in for 30 days
        </label>
        ${error && html`<div class="alert" role="alert">${error}</div>`}
        <button type="submit" class="button button-primary" disabled=${busy}>Log in</button>
      </form>
    </main>`;
}

render(html`<${LoginForm} />`, document.getElementById('app'));
