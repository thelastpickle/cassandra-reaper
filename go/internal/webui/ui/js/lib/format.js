// Date and duration formatting with Intl (replaces moment in src/ui).

function toDate(isoOrMillis) {
  if (isoOrMillis === null || isoOrMillis === undefined || isoOrMillis === '') return null;
  const d = new Date(isoOrMillis);
  return isNaN(d.getTime()) ? null : d;
}

const dateParts = new Intl.DateTimeFormat(undefined, {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});

// fmtDate is local time as YYYY-MM-DD HH:mm; '' for no or an invalid date.
export function fmtDate(isoOrMillis) {
  const d = toDate(isoOrMillis);
  if (!d) return '';
  const p = Object.fromEntries(dateParts.formatToParts(d).map(x => [x.type, x.value]));
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}`;
}

// fmtDuration shows the two largest units: 2d 3h, 1h 4m, 3m 12s, 12s.
export function fmtDuration(ms) {
  if (typeof ms !== 'number' || !isFinite(ms)) return '';
  let s = Math.max(0, Math.round(ms / 1000));
  const units = [['d', 86400], ['h', 3600], ['m', 60], ['s', 1]];
  const out = [];
  for (const [name, size] of units) {
    const n = Math.floor(s / size);
    s -= n * size;
    if (n > 0 || out.length > 0) out.push(`${n}${name}`);
    if (out.length === 2) break;
  }
  return out.length ? out.join(' ').replace(/ 0[a-z]$/, '') : '0s';
}

const relative = new Intl.RelativeTimeFormat(undefined, { numeric: 'auto' });
const steps = [['year', 31536000], ['month', 2592000], ['week', 604800], ['day', 86400], ['hour', 3600], ['minute', 60]];

// fmtRelative is e.g. "5 minutes ago" or "in 2 hours", seen from now (default: the browser's
// clock); '' for no or an invalid date.
export function fmtRelative(isoOrMillis, now) {
  const d = toDate(isoOrMillis);
  if (!d) return '';
  const base = toDate(now);
  const secs = Math.round((d.getTime() - (base ? base.getTime() : Date.now())) / 1000);
  for (const [unit, size] of steps) {
    if (Math.abs(secs) >= size) return relative.format(Math.round(secs / size), unit);
  }
  return relative.format(secs, 'second');
}

// fmtBytes formats a byte count in binary units: 0 B, 1.5 KiB, 3.2 GiB.
export function fmtBytes(n) {
  if (!Number.isFinite(n) || n < 0) return '';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return (i === 0 ? String(n) : n.toFixed(1)) + ' ' + units[i];
}

// utcMinute formats a date as UTC YYYY-MM-DDTHH:mm (the schedule trigger time format); '' for
// no or an invalid date.
export function utcMinute(dateOrString) {
  const d = toDate(dateOrString);
  if (!d) return '';
  return d.toISOString().slice(0, 16);
}

// localMinute formats a date as local YYYY-MM-DDTHH:mm, the value of an
// <input type="datetime-local">.
export function localMinute(date) {
  const p = n => String(n).padStart(2, '0');
  return `${date.getFullYear()}-${p(date.getMonth() + 1)}-${p(date.getDate())}T${p(date.getHours())}:${p(date.getMinutes())}`;
}
