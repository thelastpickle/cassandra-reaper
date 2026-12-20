// usePoll runs fn now and every ms milliseconds while the component is mounted, restarting
// when deps change. A failed call keeps the last good data and sets error; ticks are skipped
// while the tab is hidden, and the poll runs at once when the tab becomes visible again.
import { useState, useEffect, useRef, useCallback } from '../vendor/preact-htm.js';

const EMPTY = {};

export function usePoll(fn, ms, deps) {
  const [state, setState] = useState(EMPTY);
  const fnRef = useRef(fn);
  fnRef.current = fn;
  const runRef = useRef(() => {});

  useEffect(() => {
    let alive = true;
    let timer;
    let seq = 0;
    setState(s => (s === EMPTY ? s : EMPTY)); // data of the previous deps is not this data

    const run = async () => {
      clearTimeout(timer);
      const mine = ++seq;
      let next;
      try {
        const data = await fnRef.current();
        next = () => ({ data, error: undefined });
      } catch (error) {
        next = s => ({ data: s.data, error });
      }
      if (!alive || mine !== seq) return; // unmounted, or a newer call superseded this one
      setState(next);
      timer = setTimeout(tick, ms);
    };
    const tick = () => {
      if (document.hidden) timer = setTimeout(tick, ms);
      else run();
    };
    const onVisible = () => {
      if (!document.hidden) run();
    };

    runRef.current = run;
    document.addEventListener('visibilitychange', onVisible);
    run();
    return () => {
      alive = false;
      clearTimeout(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, deps);

  const refresh = useCallback(() => runRef.current(), []);
  return { data: state.data, error: state.error, refresh };
}
