// Dark is the default theme; the choice is kept in localStorage["reaper-theme"].
const KEY = 'reaper-theme';

export function getTheme() {
  try {
    return localStorage.getItem(KEY) === 'light' ? 'light' : 'dark';
  } catch {
    return 'dark';
  }
}

export function applyTheme(theme = getTheme()) {
  document.documentElement.dataset.theme = theme;
}

export function toggleTheme() {
  const next = getTheme() === 'light' ? 'dark' : 'light';
  try {
    localStorage.setItem(KEY, next);
  } catch {
    // storage blocked: the theme still switches for this page
  }
  applyTheme(next);
  return next;
}
