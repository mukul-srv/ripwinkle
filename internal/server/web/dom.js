// Run data is untrusted: it only ever becomes text nodes and attribute values
// set through the DOM, never markup.

import { arrive, changed, ghost, MID } from './motion.js';

const MAX_SHOWN = 20000; // characters of one payload

export const $ = (id) => document.getElementById(id);
export const main = $('main');

// app is what the pages need from the router, which fills it.
export const app = { failed: null, login: null, show: null, refresh: null, count: null };

// The page on screen. job is set while a bulk action runs.
export const route = { n: 0, job: false, tone: null }; // tone: set by the link to a run

// alive returns a check that the page shown now is still shown, so that a late
// answer cannot draw over a newer one.
export function alive() {
  const n = route.n;
  return () => n === route.n;
}

// h makes an element. Strings become text.
export function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs)) {
    if (name.startsWith('on')) el.addEventListener(name.slice(2), value);
    else if (value !== false && value != null) el.setAttribute(name, value === true ? '' : value);
  }
  el.append(...children.flat(Infinity).filter((c) => c != null && c !== false));
  return el;
}

export const say = (text) => { $('message').textContent = text; };

export const when = (t) => (t ? new Date(t).toLocaleString() : '');
export function duration(ms) {
  const s = Math.floor(ms / 1000);
  if (s < 120) return `${s} s`;
  if (s < 7200) return `${Math.floor(s / 60)} min`;
  return s < 172800 ? `${Math.floor(s / 3600)} h` : `${Math.floor(s / 86400)} d`;
}
// Each state has a shape besides its word and colour.
const SHAPES = {
  ok: 'M2 6.5l3 3 5-7', active: 'M3 2l7 4-7 4z', waiting: 'M6 1a5 5 0 1 0 .1 0M6 3.5V6l2 1.5', bad: 'M2.5 2.5l7 7m0-7l-7 7',
  blocked: 'M4 1h4l3 3v4l-3 3H4L1 8V4zM3.5 6h5', idle: 'M2 6h8',
};
const SHAPE_OF = {
  ok: 'ok', succeeded: 'ok', completed: 'ok', read: 'ok', active: 'active', running: 'active', queued: 'waiting',
  waiting: 'waiting', pending: 'waiting', unread: 'waiting', unserved: 'waiting', dead: 'bad', failed: 'bad',
  blocked: 'blocked', full: 'blocked',
};
export function icon(state) {
  const shape = SHAPE_OF[state] || 'idle';
  const el = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  for (const [k, v] of Object.entries({ class: 'icon', viewBox: '0 0 12 12', 'aria-hidden': 'true', 'data-icon': shape })) el.setAttribute(k, v);
  const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  path.setAttribute('d', SHAPES[shape]);
  el.append(path);
  return el;
}
export const badge = (s) => h('span', { class: 'badge ' + s }, icon(s), s);

// errorText is the message of an error preview: the start of the stored JSON,
// which may be cut. Without a message field the text is shown as it is.
export function errorText(preview) {
  const found = /"message"\s*:\s*"((?:[^"\\]|\\.)*)/.exec(preview || '');
  if (!found) return preview;
  const whole = found[1].replace(/(?<!\\)((?:\\\\)*)\\u[0-9a-fA-F]{0,3}$/, '$1'); // cut inside \uXXXX
  try {
    return JSON.parse(`"${whole}"`);
  } catch {
    return whole; // an escape that JSON does not have
  }
}
export const runHash = (id) => '#/run/' + encodeURIComponent(id);
export const runLink = (id) => h('a', { href: runHash(id), 'data-key': 'run ' + id }, id);
export const loading = () => h('p', { class: 'loading' }, 'Loading...');
export const heading = (text, attrs = {}) => h('h1', { tabindex: '-1', ...attrs }, text);

const synced = new WeakSet(); // boxes drawn before: only later changes move

// live is text that a refresh changes in place, so that a passing second does not
// rebuild what is around it. refreshLive takes a Map from key to the text now.
export const live = (key, value) => h('span', { 'data-live': key }, value);
export function refreshLive(box, now) {
  for (const el of box.querySelectorAll('[data-live]')) {
    const value = now.get(el.dataset.live);
    if (value !== undefined && el.textContent !== value) el.textContent = value;
  }
}

// sync makes the children of box match items, each [key, signature, make]. A
// child whose signature is unchanged stays as it is, so that a refresh does not
// move focus, text selection or scroll.
export function sync(box, items) {
  const old = new Map([...box.children].map((c) => [c.dataset.sync, c]));
  const focused = box.contains(document.activeElement) ? document.activeElement : null;
  const key = focused?.closest('[data-key]')?.dataset.key;
  const open = new Set([...box.querySelectorAll('details[open]')].map((d) => d.dataset.key));
  const scrolled = [...box.querySelectorAll('[data-scroll]')].map((el) => [el.dataset.scroll, el.scrollTop]);
  const seen = synced.has(box);
  synced.add(box);
  const effects = [];
  const next = items.filter(Boolean).map(([name, signature, make]) => {
    let el = old.get(name);
    if (el && el.ripwinkleSignature === signature) return el;
    const was = el;
    el = make();
    if (was) effects.push(changed(was, el));
    else if (seen) effects.push(() => arrive(el));
    el.dataset.sync = name;
    el.ripwinkleSignature = signature;
    return el;
  });
  const names = new Set(next.map((el) => el.dataset.sync));
  for (const child of [...box.children]) {
    if (next.includes(child)) continue;
    if (!names.has(child.dataset.sync)) ghost(child);
    child.remove();
  }
  let at = box.firstElementChild;
  for (const el of next) {
    if (el === at) at = at.nextElementSibling;
    else box.insertBefore(el, at);
  }
  for (const d of box.querySelectorAll('details')) if (open.has(d.dataset.key)) d.open = true;
  for (const [name, top] of scrolled) {
    const el = box.querySelector(`[data-scroll="${CSS.escape(name)}"]`);
    if (el && el.scrollTop !== top) el.scrollTo({ top, behavior: 'instant' }); // a write stops a scroll under way
  }
  if (focused && document.activeElement !== focused) {
    let target = focused;
    if (!focused.isConnected) {
      target = [...box.querySelectorAll('[data-key]')].find((el) => el.dataset.key === key);
      if (target?.tagName === 'DETAILS') target = target.querySelector('summary');
    }
    target?.focus({ preventScroll: true });
  }
  for (const effect of effects) effect();
}

// panel is a part that scrolls on its own, reachable with the keyboard.
export const panel = (name, attrs, ...children) => h('div', {
  role: 'region', 'aria-label': name, 'data-scroll': name, 'data-key': 'panel ' + name,
  ...attrs, class: 'panel ' + (attrs.class || ''),
}, ...children);

// A panel with data-rows ends on a whole row, and the element of class "more"
// after it says how many follow. An open row is read by scrolling.
const note = (el) => el.nextElementSibling?.classList.contains('more') && el.nextElementSibling;
const tell = (el, text) => { if (el && el.textContent !== text) el.textContent = text; };
const boxes = (el) => {
  const top = el.getBoundingClientRect().top - el.scrollTop;
  return [...el.querySelectorAll(el.dataset.rows)].map((row) => row.getBoundingClientRect())
    .map((r) => [r.top - top, r.bottom - top]);
};
// A fit resets the height, which stops a scroll under way, so a panel is fitted
// again only when the window, its rows or what stands around it changed.
const fitted = new WeakMap();
const shape = (el) => [innerWidth, innerHeight, el.clientWidth, el.parentElement.clientHeight, el.scrollHeight,
  el.querySelectorAll(el.dataset.rows).length, el.querySelectorAll('details[open]').length,
  [...document.fonts].filter((f) => f.status === 'loaded').length,
  ...[...el.parentElement.children].filter((c) => c !== el && !c.classList.contains('more')).map((c) => c.offsetHeight)].join();
function whole(el) {
  const at = el.scrollTop;
  Object.assign(el.style, { flex: '', maxHeight: '' });
  tell(note(el), '');
  if (el.scrollHeight <= el.clientHeight + 1 || !/auto|scroll/.test(getComputedStyle(el).overflowY)) return;
  tell(note(el), '\u2193'); // takes its line before the rows are measured
  if (el.querySelector('details[open]')) return;
  const all = boxes(el);
  const ends = all.map(([, end]) => end)
    .filter((end) => end <= el.clientHeight + 1 && !all.some(([top, bottom]) => top < end - 1 && bottom > end + 1));
  if (ends.length) Object.assign(el.style, { flex: '0 0 auto', maxHeight: `${Math.ceil(Math.max(...ends))}px` });
  el.scrollTop = at;
}
function count(el) {
  const end = el.scrollTop + el.clientHeight + 1;
  const n = el.scrollHeight > el.clientHeight + 1 ? boxes(el).filter(([, bottom]) => bottom > end).length : 0;
  tell(note(el), n ? `\u2193 ${n} more` : '');
}

// A panel that really scrolls is reachable with the keyboard.
let due = 0;
const later = () => { due ||= requestAnimationFrame(measure); };
const resized = () => { changedSize = true; later(); };
const sizes = new ResizeObserver(resized);
let changedSize = true; // not after a scroll alone, which must not move the end
function measure() {
  due = 0;
  const refit = changedSize;
  changedSize = false;
  for (const el of main.querySelectorAll('.panel')) {
    if (el.dataset.rows) {
      if (refit && fitted.get(el) !== shape(el)) {
        whole(el);
        fitted.set(el, shape(el));
      }
      count(el);
    }
    for (const part of [el, ...el.children]) sizes.observe(part);
    const scrolls = el.scrollHeight > el.clientHeight + 1 && /auto|scroll/.test(getComputedStyle(el).overflowY);
    if (scrolls) el.setAttribute('tabindex', '0');
    else if (document.activeElement !== el) el.removeAttribute('tabindex');
    el.toggleAttribute('data-scrolled', scrolls && el.scrollTop > 2);
  }
  changes.takeRecords(); // the lines written here must not ask for another pass
}
const changes = new MutationObserver(resized);
changes.observe(main, { childList: true, subtree: true, attributeFilter: ['open', 'hidden'] });
main.addEventListener('scroll', later, true);

// ask opens a dialog. It answers false when the person goes back, else the
// typed value of field, or true without one.
export function ask(message, yes, field) {
  return new Promise((done) => {
    let answer = false;
    const back = h('button', { type: 'button', onclick: () => dialog.close() }, 'Go back');
    for (const gone of document.querySelectorAll('dialog:not([open])')) gone.remove();
    const dialog = h('dialog', {
      'aria-labelledby': 'ask',
      onclose: () => {
        // the button that opened it can be disabled, so focus stays in here
        if (dialog.contains(document.activeElement)) document.activeElement.blur();
        setTimeout(() => dialog.remove(), MID); // it fades out first
        done(answer);
      },
    },
      h('form', {
        onsubmit: (e) => {
          e.preventDefault();
          answer = field ? field.value : true;
          dialog.close();
        },
      }, h('p', { id: 'ask' }, message), field && h('label', {}, 'Minutes', field),
      h('div', { class: 'row' }, back, h('button', { class: 'main' }, yes))));
    document.body.append(dialog);
    dialog.showModal();
    (field || back).focus();
  });
}

export const closeDialogs = () => { for (const d of document.querySelectorAll('dialog')) d.close(); };

// serial runs one load at a time, and at most one more waits.
export function serial(load) {
  let running = null;
  let queued = null;
  let forced = false;
  const run = (force = false) => {
    if (!running) return (running = load(force).finally(() => { running = null; }));
    forced ||= force;
    queued ||= running.catch(() => {}).then(() => {
      const again = forced;
      queued = null;
      forced = false;
      return run(again);
    });
    return queued;
  };
  return run;
}

export function pretty(value) {
  const text = JSON.stringify(value, null, 2);
  return text.length > MAX_SHOWN ? text.slice(0, MAX_SHOWN) + '\n... (cut)' : text;
}

// payload is a closed <details> that formats its value only when opened.
export function payload(key, label, value) {
  const pre = h('pre', { tabindex: '0' });
  return h('details', {
    'data-key': key,
    ontoggle: (e) => { if (e.target.open && !pre.textContent) pre.textContent = pretty(value); },
  }, h('summary', {}, label), pre);
}

// command is a line to copy. The clipboard exists only on https and localhost.
export function command(text) {
  return h('div', {}, h('pre', { tabindex: '0' }, text), navigator.clipboard && h('button', {
    type: 'button',
    onclick: (e) => { void navigator.clipboard.writeText(text).then(() => { e.target.textContent = 'Copied'; }); },
  }, 'Copy'));
}

export const startCommand = () => `curl -X POST ${location.origin}/v1/runs -H "Ripwinkle-Protocol: 1" ` +
  `-H "Content-Type: application/json"${sessionStorage.getItem('token') ? ' -H "Authorization: Bearer $TOKEN"' : ''} ` +
  `-d '{"workflow":"NAME","input":null}'`;

// mark shows for a moment how a request ended.
function mark(button, how) {
  button?.classList.add(how);
  setTimeout(() => button?.classList.remove(how), 1200);
}

// act runs a button's request, then draws the page again. A request that answers
// false did nothing: the person went back.
export async function act(button, request) {
  const here = alive();
  const key = button.dataset.key;
  button.disabled = true;
  button.classList.remove('done', 'failed');
  button.classList.add('pending');
  say('');
  try {
    if (await request() === false || !here()) return;
    await app.refresh(true);
    mark(button.isConnected ? button : key && main.querySelector(`[data-key="${CSS.escape(key)}"]`), 'done');
  } catch (err) {
    if (here()) {
      mark(button, 'failed');
      app.failed(err);
      $('message').scrollIntoView({ block: 'nearest' }); // the button may be far below it
    }
  } finally {
    button.classList.remove('pending');
    button.disabled = false;
    // disabling a button drops its focus: give it back, or to its new copy
    if (here() && document.activeElement === document.body) {
      const next = button.isConnected ? button : key && main.querySelector(`[data-key="${CSS.escape(key)}"]`);
      (next || main.querySelector('h1')).focus({ preventScroll: true });
    }
  }
}

// jsonText checks typed JSON. The text itself is sent, so large numbers stay exact.
export function jsonText(field) {
  const text = field.value.trim();
  if (text) JSON.parse(text);
  return text;
}
