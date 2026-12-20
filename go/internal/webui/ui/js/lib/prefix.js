// The URL prefix Reaper is served under: everything in the path before /webui
// (src/ui getUrlPrefix). Every API call and redirect goes through url().
const at = location.pathname.indexOf('/webui');

export const PREFIX = at >= 0 ? location.pathname.substring(0, at) : '';

export function url(path) {
  return PREFIX + path;
}
