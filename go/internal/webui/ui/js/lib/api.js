// A small fetch wrapper for Reaper's API (replaces src/ui observable.js's $.ajax calls).
import { url } from './prefix.js';
import { getToken, toLogin } from './session.js';

export class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

function query(params) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params || {})) {
    if (v !== undefined && v !== null) q.append(k, v);
  }
  const s = q.toString();
  return s ? '?' + s : '';
}

export async function api(method, path, opts = {}) {
  const headers = {};
  const token = getToken();
  if (token) headers.Authorization = 'Bearer ' + token;
  let body;
  if (opts.form) {
    headers['Content-Type'] = 'application/x-www-form-urlencoded';
    body = new URLSearchParams(Object.entries(opts.form).filter(([, v]) => v !== undefined && v !== null));
  } else if (opts.json !== undefined) {
    headers['Content-Type'] = 'application/json';
    body = JSON.stringify(opts.json);
  }
  // onStatus gets the status of a successful call, where 201 and 204 mean different things.
  const res = await fetch(url(path) + query(opts.query), { method, headers, body });
  if (res.status === 401) {
    toLogin();
    throw new ApiError(401, await res.text());
  }
  if (!res.ok) throw new ApiError(res.status, await res.text());
  if (opts.onStatus) opts.onStatus(res.status);
  if (res.status === 204) return null;
  const text = await res.text();
  if (!text) return null;
  try {
    // bigInts: integers of 16+ digits (64-bit tokens) become strings, which JSON.parse would round.
    return JSON.parse(opts.bigInts ? text.replace(/([:[,]\s*)(-?\d{16,})(?=\s*[,\]}])/g, '$1"$2"') : text);
  } catch {
    return text;
  }
}
