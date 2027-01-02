// The Overview's dismissed alerts, kept in this browser as {mark: cluster}. A mark names one
// occurrence of a problem (this failed run, that node being down), and is forgotten once the
// problem is gone: if it comes back, it shows again.
const KEY = 'reaper-dismissed';
let memory = {}; // when storage is blocked, dismissals last until the page is reloaded

export function dismissedMarks() {
  try {
    const kept = JSON.parse(localStorage.getItem(KEY));
    return kept && typeof kept === 'object' ? kept : memory;
  } catch {
    return memory;
  }
}

function save(marks) {
  memory = marks;
  try {
    localStorage.setItem(KEY, JSON.stringify(marks));
  } catch {
    // storage blocked: memory has them
  }
}

export const isDismissed = (problem, marks) => problem.marks.every(m => m in marks);

export function dismiss(problem) {
  save({ ...dismissedMarks(), ...Object.fromEntries(problem.marks.map(m => [m, problem.cluster])) });
}

export function restore(problem) {
  save(Object.fromEntries(Object.entries(dismissedMarks()).filter(([m]) => !problem.marks.includes(m))));
}

// forgetSolved drops the marks for which still(mark, cluster) is false.
export function forgetSolved(still) {
  const all = Object.entries(dismissedMarks());
  const left = all.filter(([m, cluster]) => still(m, cluster));
  if (left.length < all.length) save(Object.fromEntries(left));
}
