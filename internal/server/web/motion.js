// Motion that explains a change. Everything here is an animation on top of the
// final state: nothing is hidden if it does not run, and nothing replays when a
// refresh moves an element. The durations and the curve are those of style.css.

export const FAST = 120;
export const MID = 180;
export const ENTER = 420;
const EASE = 'cubic-bezier(.2, .8, .2, 1)';

export const moves = () => !matchMedia('(prefers-reduced-motion: reduce)').matches;

export function animate(el, frames, duration = MID, delay = 0) {
  if (!moves()) return null;
  return el.animate(frames, { duration, delay, easing: EASE, fill: 'backwards' });
}

export const arrive = (el) => animate(el, [{ opacity: 0, translate: '0 -8px' }, { opacity: 1, translate: '0 0' }], ENTER);

// tick rings a value that a refresh changed.
export const tick = (el) => animate(el, [
  { outline: '2px solid currentColor', outlineOffset: '-1px' },
  { outline: '2px solid transparent', outlineOffset: '4px' },
], ENTER * 2);

// unfold slides in what a person just opened.
export function unfold(details) {
  for (const child of [...details.children].slice(1)) {
    animate(child, [{ opacity: 0, translate: '-10px 0' }, { opacity: 1, translate: '0 0' }]);
  }
}

// ghost lets something that is gone fade out. It is a blank shape of the same
// colour and size, so that nothing is in the document twice.
export function ghost(el) {
  if (!moves() || !el.isConnected) return;
  const r = el.getBoundingClientRect();
  const panel = el.closest('.panel')?.getBoundingClientRect();
  if (!r.width || !r.height || r.bottom < 0 || r.top > innerHeight) return;
  if (panel && (r.top < panel.top - 1 || r.bottom > panel.bottom + 1)) return;
  const style = getComputedStyle(el.tagName === 'TR' ? el.firstElementChild || el : el);
  const shape = document.createElement('div');
  shape.className = 'ghost';
  shape.setAttribute('aria-hidden', 'true');
  Object.assign(shape.style, {
    left: `${r.left}px`, top: `${r.top}px`, width: `${r.width}px`, height: `${r.height}px`,
    background: style.backgroundColor, borderRadius: style.borderRadius,
  });
  document.body.append(shape);
  const fade = shape.animate([{ opacity: 0.7, scale: 1 }, { opacity: 0, scale: 0.94 }], { duration: MID, easing: EASE });
  fade.onfinish = fade.oncancel = () => shape.remove();
}

const ITEMS = '.pass, li, tr';
const VALUES = '.num, dd, .badge, .pass h2 > span, .facts3 b, .results b, .split3 b, .people b, .count, .need .title';
const AGES = /\d+ (ms|s|min|h|d)\b/g; // an age that grew is not news

function parts(root) {
  const items = new Map();
  const id = (el) => el?.querySelector('[data-key]')?.dataset.key ?? el?.querySelector('h2, h3')?.textContent ?? '';
  for (const el of root.querySelectorAll(ITEMS)) if (id(el)) items.set(id(el), el);
  const values = new Map();
  const seen = new Map();
  for (const el of root.querySelectorAll(VALUES)) {
    const of = id(el.closest(ITEMS));
    const n = seen.get(of) || 0;
    seen.set(of, n + 1);
    values.set(`${of}|${n}`, el);
  }
  return { items, values };
}

// changed compares old with fresh, which is about to replace it, and returns
// what to play once fresh is in the document.
export function changed(old, fresh) {
  const was = parts(old);
  const now = parts(fresh);
  const text = (el) => el.textContent.replace(AGES, '');
  const rings = [...now.values].filter(([k, el]) => was.values.has(k) && text(was.values.get(k)) !== text(el));
  const added = [...now.items].filter(([k]) => !was.items.has(k));
  for (const [k, el] of was.items) if (!now.items.has(k)) ghost(el);
  return () => {
    rings.forEach(([, el]) => tick(el));
    added.forEach(([, el]) => arrive(el));
  };
}

// enter draws the timeline once: the passes from left to right, then the crash
// edge tears and the undo steps appear in order.
export function enter(chart) {
  for (const bar of chart.querySelectorAll('.plot .bar:not(.undo)')) {
    animate(bar, [{ clipPath: 'inset(0 100% 0 0)' }, { clipPath: 'inset(0 0 0 0)' }],
      ENTER / 2, (parseFloat(bar.getAttribute('x')) / 100) * (ENTER / 2) || 0);
  }
  for (const edge of chart.querySelectorAll('.tear path')) {
    animate(edge, [{ strokeDasharray: '1 1', strokeDashoffset: 1 }, { strokeDasharray: '1 1', strokeDashoffset: 0 }],
      ENTER - MID, MID);
  }
  const undo = [...chart.querySelectorAll('.plot .bar.undo')];
  undo.forEach((bar, i) => animate(bar, [{ opacity: 0, translate: '0 -6px' }, { opacity: 1, translate: '0 0' }],
    MID, MID + (i * MID) / undo.length));
}
