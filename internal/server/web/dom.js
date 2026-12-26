// Run data is untrusted: it only ever becomes text nodes and attribute values
// set through the DOM, never markup.

const MAX_SHOWN = 20000; // characters of one payload

export const $ = (id) => document.getElementById(id);
export const main = $('main');

// app is what the pages need from the router, which fills it.
export const app = { failed: null, login: null, show: null, refresh: null };

// The page on screen. job is set while a bulk action runs.
export const route = { n: 0, job: false };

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
export const badge = (s) => h('span', { class: 'badge ' + s }, s);
export const runHash = (id) => '#/run/' + encodeURIComponent(id);
export const runLink = (id) => h('a', { href: runHash(id), 'data-key': 'run ' + id }, id);
export const loading = () => h('p', { class: 'loading' }, 'Loading...');
export const heading = (text, attrs = {}) => h('h1', { tabindex: '-1', ...attrs }, text);

// sync makes the children of box match items, each [key, signature, make]. A
// child whose signature is unchanged stays as it is, so that a refresh does not
// move focus, text selection or scroll.
export function sync(box, items) {
  const old = new Map([...box.children].map((c) => [c.dataset.sync, c]));
  const focused = box.contains(document.activeElement) ? document.activeElement : null;
  const key = focused?.closest('[data-key]')?.dataset.key;
  const open = new Set([...box.querySelectorAll('details[open]')].map((d) => d.dataset.key));
  const scrolled = [...box.querySelectorAll('[data-scroll]')].map((el) => [el.dataset.scroll, el.scrollTop]);
  const next = items.filter(Boolean).map(([name, signature, make]) => {
    let el = old.get(name);
    if (el && el.ripwinkleSignature === signature) return el;
    el = make();
    el.dataset.sync = name;
    el.ripwinkleSignature = signature;
    return el;
  });
  for (const child of [...box.children]) if (!next.includes(child)) child.remove();
  let at = box.firstElementChild;
  for (const el of next) {
    if (el === at) at = at.nextElementSibling;
    else box.insertBefore(el, at);
  }
  for (const d of box.querySelectorAll('details')) if (open.has(d.dataset.key)) d.open = true;
  for (const [name, top] of scrolled) {
    const el = box.querySelector(`[data-scroll="${CSS.escape(name)}"]`);
    if (el) el.scrollTop = top;
  }
  if (focused && document.activeElement !== focused) {
    let target = focused;
    if (!focused.isConnected) {
      target = [...box.querySelectorAll('[data-key]')].find((el) => el.dataset.key === key);
      if (target?.tagName === 'DETAILS') target = target.querySelector('summary');
    }
    target?.focus({ preventScroll: true });
  }
}

// panel is a part that scrolls on its own, reachable with the keyboard.
export const panel = (name, attrs, ...children) => h('div', {
  role: 'region', 'aria-label': name, tabindex: '0', 'data-scroll': name, 'data-key': 'panel ' + name,
  ...attrs, class: 'panel ' + (attrs.class || ''),
}, ...children);

// ask opens a dialog. It answers false when the person goes back, else the
// typed value of field, or true without one.
export function ask(message, yes, field) {
  return new Promise((done) => {
    let answer = false;
    const back = h('button', { type: 'button', onclick: () => dialog.close() }, 'Go back');
    const dialog = h('dialog', { 'aria-labelledby': 'ask', onclose: () => { dialog.remove(); done(answer); } },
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

// act runs a button's request, then draws the page again.
export async function act(button, request) {
  const here = alive();
  const key = button.dataset.key;
  button.disabled = true;
  say('');
  try {
    await request();
    if (!here()) return;
    await app.refresh(true);
  } catch (err) {
    if (here()) app.failed(err);
  } finally {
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
