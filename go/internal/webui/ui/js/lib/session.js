// The login session: the JWT lives in the jwtToken cookie, which both the API calls (as a
// Bearer header) and the server's /webui filter read.
import { url } from './prefix.js';

const COOKIE = 'jwtToken';
const DAY = 24 * 60 * 60;
const SAFE_NEXT = /^#\/[A-Za-z0-9\/_\-?=&%.+*]*$/; // hashFor writes a space as +

export function getToken() {
  for (const part of document.cookie.split(';')) {
    const [k, ...v] = part.trim().split('=');
    if (k === COOKIE) return v.join('=') || null;
  }
  return null;
}

function writeCookie(value, maxAge) {
  const secure = location.protocol === 'https:' ? '; Secure' : '';
  document.cookie = `${COOKIE}=${value}; path=/; Max-Age=${maxAge}; SameSite=Strict${secure}`;
}

export function setToken(token, remember) {
  writeCookie(token, remember ? 30 * DAY : DAY);
}

export function clearToken() {
  writeCookie('', 0);
}

let leaving = false;

// toLogin clears the token and goes to the login page once, whatever number of callers (e.g.
// parallel polls answering 401) ask for it.
export function toLogin() {
  if (leaving) return;
  leaving = true;
  clearToken();
  location.assign(url('/webui/login.html') + '?next=' + encodeURIComponent(location.hash));
}

// safeNext keeps a return location only when it is a hash route of the app.
export function safeNext(next) {
  return typeof next === 'string' && SAFE_NEXT.test(next) ? next : '#/clusters';
}
