// The Ripwinkle dashboard. Run data is untrusted: it only ever becomes text
// nodes and attribute values set through the DOM, never markup.

const STATUSES = ['queued', 'running', 'waiting', 'succeeded', 'dead', 'cancelled', 'blocked', 'continued'];
const MAX_SHOWN = 20000; // characters of one payload

const $ = (id) => document.getElementById(id);
const main = $('main');

// The token stays in this tab and travels only in the Authorization header.
let token = sessionStorage.getItem('token') || '';
let view = null; // {refresh} of the page shown
let shown = 0; // counts pages, so that a late answer cannot draw over a newer one
let stream = null;
let pollFailed = false; // the message shown is from a poll

// h makes an element. Strings become text.
function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs)) {
    if (name.startsWith('on')) el.addEventListener(name.slice(2), value);
    else if (value !== false && value != null) el.setAttribute(name, value === true ? '' : value);
  }
  el.append(...children.flat(Infinity).filter((c) => c != null && c !== false));
  return el;
}

const headers = () => ({
  'Ripwinkle-Protocol': '1',
  'Content-Type': 'application/json',
  ...(token && { Authorization: 'Bearer ' + token }),
});

async function api(path, method = 'GET', body) {
  const res = await fetch(path, { method, headers: headers(), body, cache: 'no-store' });
  const data = await res.json().catch(() => null);
  if (res.ok) return data;
  const err = new Error(data?.error ? `${data.error.code}: ${data.error.message}` : `HTTP ${res.status}`);
  err.status = res.status;
  throw err;
}

const say = (text) => { pollFailed = false; $('message').textContent = text; };

function failed(err) {
  if (err.status === 401) return login(token ? 'The token was not accepted.' : '');
  say(err.message);
}

// swap replaces the content of a box and keeps the focus and the open details,
// matched by data-key.
function swap(box, ...nodes) {
  const open = new Set([...box.querySelectorAll('details[open]')].map((d) => d.dataset.key));
  const focus = box.contains(document.activeElement) ? document.activeElement.closest('[data-key]') : null;
  const key = focus?.dataset.key;
  box.replaceChildren(...nodes.flat().filter(Boolean));
  for (const el of box.querySelectorAll('[data-key]')) {
    if (open.has(el.dataset.key)) el.open = true;
    if (el.dataset.key === key) (el.tagName === 'DETAILS' ? el.querySelector('summary') : el).focus();
  }
}

// changed reports whether data differs from what the box shows.
function changed(box, data) {
  const json = JSON.stringify(data);
  if (box.ripwinkleData === json) return false;
  box.ripwinkleData = json;
  return true;
}

const when = (t) => (t ? new Date(t).toLocaleString() : '');
const badge = (s) => h('span', { class: 'badge ' + s }, s);
const runLink = (id) => h('a', { href: '#/run/' + encodeURIComponent(id), 'data-key': 'run ' + id }, id);

// shortcut: numbers beyond 2^53 are shown rounded; a lossless JSON reader if that matters
function pretty(value) {
  const text = JSON.stringify(value, null, 2);
  return text.length > MAX_SHOWN ? text.slice(0, MAX_SHOWN) + '\n... (cut)' : text;
}

// payload is a closed <details> that formats its value only when opened.
function payload(key, label, value) {
  const pre = h('pre', { tabindex: '0' });
  return h('details', {
    'data-key': key,
    ontoggle: (e) => { if (e.target.open && !pre.textContent) pre.textContent = pretty(value); },
  }, h('summary', {}, label), pre);
}

// act runs a button's request, then draws the page again.
async function act(button, request) {
  const page = shown;
  button.disabled = true;
  say('');
  try {
    await request();
    await view?.refresh(true);
  } catch (err) {
    if (page === shown) failed(err);
  } finally {
    button.disabled = false;
  }
}

const post = (id, what, body = '{}') => api(`/v1/runs/${encodeURIComponent(id)}/${what}`, 'POST', body);

function runActions(run) {
  const button = (text, request) => h('button', {
    type: 'button', 'data-key': `${text} ${run.id}`,
    onclick: (e) => act(e.target, request),
  }, text);
  const out = [];
  if (run.status === 'dead' || run.status === 'blocked') {
    out.push(button('Retry', async () => {
      try {
        await post(run.id, 'retry');
      } catch (err) {
        if (!err.message.startsWith('deadline_passed')) throw err;
        const minutes = Number(prompt('The deadline has passed. New deadline in minutes from now:'));
        if (!(minutes > 0)) return;
        await post(run.id, 'retry', JSON.stringify({ deadline_ms: Math.round(minutes * 60000) }));
      }
    }));
  }
  if (['queued', 'running', 'waiting'].includes(run.status)) {
    out.push(button('Cancel', async () => {
      if (confirm(`Cancel run ${run.id}? Completed steps with compensations are undone.`)) await post(run.id, 'cancel');
    }));
  }
  if (['queued', 'waiting', 'blocked'].includes(run.status)) {
    out.push(button('Force cancel', async () => {
      if (confirm(`Force cancel run ${run.id}? It ends at once and NO compensation runs.`)) {
        await post(run.id, 'cancel', '{"force":true}');
      }
    }));
  }
  return out;
}

const runCard = (run, ...extra) => h('li', {},
  h('div', { class: 'row' }, h('strong', {}, run.workflow), badge(run.status)),
  h('div', {}, runLink(run.id)),
  h('div', { class: 'muted' }, `queue ${run.queue} · created ${when(run.created_at)}`),
  extra);

// runList is a box of runs that can load further pages.
function runList(filter, extra = () => null) {
  const box = h('div', {});
  let want = 50;
  async function refresh() {
    const page = shown;
    const query = new URLSearchParams({ ...filter, limit: want });
    const data = await api('/v1/runs?' + query);
    if (page !== shown || !changed(box, data)) return;
    swap(box,
      data.runs.length ? h('ul', { class: 'cards' }, data.runs.map((r) => runCard(r, extra(r)))) : h('p', {}, 'No runs.'),
      data.next_cursor && want < 500 && h('button', {
        type: 'button', 'data-key': 'more',
        onclick: (e) => { want += 50; void act(e.target, () => {}); },
      }, 'Load more'),
      // shortcut: one page of 500 is the most shown; follow next_cursor if people need older runs
      data.next_cursor && want >= 500 && h('p', { class: 'muted' }, 'Showing the newest 500. Filter to find older runs.'));
  }
  return { box, refresh };
}

function runsPage(params) {
  const filter = {};
  for (const name of ['status', 'workflow', 'queue']) if (params.get(name)) filter[name] = params.get(name);
  const field = (name, label) => h('label', {}, label, h('input', { name, value: filter[name] }));
  const status = h('select', { name: 'status' }, h('option', { value: '' }, 'any'),
    STATUSES.map((s) => h('option', { value: s, selected: filter.status === s }, s)));
  const form = h('form', {
    class: 'row',
    onsubmit: (e) => {
      e.preventDefault();
      const query = new URLSearchParams([...new FormData(form)].filter(([, v]) => v));
      const next = '#/runs?' + query;
      if (location.hash === next) void show();
      else location.hash = next;
    },
  }, h('label', {}, 'Status', status), field('workflow', 'Workflow'), field('queue', 'Queue'),
  h('button', {}, 'Filter'));
  const list = runList(filter);
  main.replaceChildren(h('h1', { tabindex: '-1' }, 'Runs'), form, list.box);
  return list;
}

function deadPage() {
  const extra = (run) => [
    run.error && payload('error ' + run.id, 'Error', run.error),
    h('div', { class: 'row' }, runActions(run),
      h('a', { href: '#/run/' + encodeURIComponent(run.id), 'data-key': 'fork ' + run.id }, 'Fork from a step')),
  ];
  const dead = runList({ status: 'dead' }, extra);
  const blocked = runList({ status: 'blocked' }, extra);
  main.replaceChildren(h('h1', { tabindex: '-1' }, 'Dead letters'),
    h('h2', {}, 'Dead'), dead.box,
    h('h2', {}, 'Blocked (code did not match the history)'), blocked.box);
  return { refresh: () => Promise.all([dead.refresh(), blocked.refresh()]) };
}

// timeline groups events by position, in the order they first appear. A reset
// supersedes the earlier events of the positions it covers.
function timeline(events) {
  const items = [];
  let live = new Map();
  for (const e of events) {
    if (e.type === 'reset') {
      for (const [seq, item] of live) {
        if (e.data.seqs.includes(seq) || (e.data.from_seq != null && seq >= e.data.from_seq)) {
          item.superseded = true;
          live.delete(seq);
        }
      }
    }
    if (e.seq == null) {
      items.push({ events: [e] });
    } else if (live.has(e.seq)) {
      live.get(e.seq).events.push(e);
    } else {
      const item = { seq: e.seq, events: [e] };
      live.set(e.seq, item);
      items.push(item);
    }
  }
  return items;
}

function stepState(item) {
  const last = item.events[item.events.length - 1];
  if (last.type === 'step_failed' || (last.type === 'http_done' && ['not_sent', 'unknown'].includes(last.data?.outcome))) return 'failed';
  if (last.type === 'child_done' && last.data?.status !== 'succeeded') return 'failed';
  if (['step_completed', 'marker', 'sleep_done', 'signal_received', 'signal_timeout', 'child_done', 'http_done'].includes(last.type)) return 'completed';
  return 'pending';
}

function timelineItem(item, forkFrom) {
  const [first] = item.events;
  const last = item.events[item.events.length - 1];
  const key = 'event ' + first.id;
  if (item.seq == null) {
    return h('li', {},
      h('div', {}, first.type.replaceAll('_', ' ')),
      h('div', { class: 'muted' }, when(first.created_at)),
      first.data != null && payload(key, 'Data', first.data));
  }
  const state = stepState(item);
  const child = item.events.find((e) => e.data?.child_run_id)?.data.child_run_id;
  return h('li', { class: item.superseded && 'superseded' },
    h('div', { class: 'row' }, h('strong', {}, `${item.seq}. ${first.name || first.type}`), badge(state),
      item.superseded && h('span', { class: 'muted' }, 'superseded by a retry')),
    h('div', { class: 'muted' }, `${last.type.replaceAll('_', ' ')} · ${when(first.created_at)}` +
      (last === first ? '' : ` · ${((new Date(last.created_at) - new Date(first.created_at)) / 1000).toFixed(3)} s`)),
    child && h('div', {}, 'Child ', runLink(child)),
    payload(key, `Events (${item.events.length})`, item.events.map(({ type, epoch, data, created_at }) => ({ type, epoch, created_at, data }))),
    !item.superseded && h('button', {
      type: 'button', 'data-key': 'forkat ' + item.seq, onclick: () => forkFrom(item.seq),
    }, `Fork from step ${item.seq}`));
}

function runPage(id) {
  const summary = h('div', {});
  const steps = h('div', {});
  const events = [];

  const from = h('input', { type: 'number', min: '0', step: '1', value: '0', required: true });
  const input = h('textarea', { spellcheck: 'false' });
  const forkForm = h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      const page = shown;
      void act(e.submitter || from, async () => {
        const text = input.value.trim();
        if (text) JSON.parse(text); // the text itself is sent, so large numbers stay exact
        const fork = await api(`/v1/runs/${encodeURIComponent(id)}/fork`, 'POST',
          `{"from_seq":${Number(from.value)}${text && `,"input":${text}`}}`);
        if (page === shown) location.hash = '#/run/' + encodeURIComponent(fork.id);
      });
    },
  }, h('h2', {}, 'Fork'),
  h('p', { class: 'muted' }, 'A new run that keeps the results before this step and runs the rest again.'),
  h('div', { class: 'row' }, h('label', {}, 'From step', from)),
  h('label', {}, 'New input (JSON, empty keeps the input)', input),
  h('p', {}, h('button', {}, 'Fork run')));
  const forkFrom = (seq) => { from.value = seq; from.focus(); forkForm.scrollIntoView(); };

  main.replaceChildren(h('h1', { tabindex: '-1' }, 'Run'), summary, forkForm, h('h2', {}, 'Timeline'), steps);

  let busy = null;
  async function load() {
    const page = shown;
    const path = '/v1/runs/' + encodeURIComponent(id);
    const run = await api(path);
    const more = await api(`${path}/events?after=${events.length ? events[events.length - 1].id : 0}`);
    if (page !== shown) return;
    events.push(...more.events);
    if (changed(summary, run)) {
      const rows = [['Status', badge(run.status)], ['ID', run.id], ['Workflow', run.workflow], ['Queue', run.queue],
        ['Created', when(run.created_at)], ['Finished', when(run.finished_at)], ['Wakes', when(run.status === 'waiting' && run.run_at)],
        ['Deadline', when(run.deadline_at)], ['Cancel requested', run.cancel_reason], ['Worker', run.worker_id], ['Crashes', `${run.crashes} of ${run.max_crashes}`],
        ['Priority', String(run.priority)], ['History', `${run.history_len} events, ${run.history_bytes} bytes` +
          (run.near_history_limit ? ' (near the limit)' : '') + (run.history_pruned ? ' (pruned)' : '')],
        ['Parent', run.parent_id && runLink(run.parent_id)]];
      swap(summary,
        h('dl', {}, rows.filter(([, v]) => v).map(([k, v]) => [h('dt', {}, k), h('dd', {}, v)])),
        h('div', { class: 'row' }, runActions(run)),
        payload('input', 'Input', run.input),
        run.output !== undefined && payload('output', 'Output', run.output),
        run.error && payload('error', 'Error', run.error));
    }
    if (changed(steps, events.length)) {
      swap(steps, h('ol', { class: 'cards' }, timeline(events).map((item) => timelineItem(item, forkFrom))));
    }
  }
  // one load at a time: two would append the same events twice
  const refresh = () => (busy = (busy || Promise.resolve()).catch(() => {}).then(load));
  return { refresh };
}

function queuesPage() {
  const box = h('div', {});
  const forms = new Map(); // by queue; a form someone is editing is not overwritten
  const limits = [['max_running', 'Max running'], ['max_running_per_key', 'Max running per key'],
    ['max_depth', 'Max depth'], ['starts_per_second', 'Starts per second']];

  function queueForm(name) {
    const inputs = limits.map(([field, label]) => [field, label, h('input', {
      type: 'number', min: field === 'starts_per_second' ? '0' : '1', step: field === 'starts_per_second' ? 'any' : '1',
      placeholder: 'no limit',
    })]);
    const paused = h('input', { type: 'checkbox' });
    const state = { dirty: false };
    state.fill = (q) => {
      for (const [field, , el] of inputs) el.value = q[field] ?? '';
      paused.checked = q.paused;
    };
    state.el = h('form', {
      'aria-label': 'Limits of queue ' + name,
      oninput: () => { state.dirty = true; },
      onsubmit: (e) => {
        e.preventDefault();
        const body = { paused: paused.checked };
        for (const [field, , el] of inputs) if (el.value !== '') body[field] = Number(el.value);
        const page = shown;
        void act(e.submitter || paused, async () => {
          await api('/v1/queues/' + encodeURIComponent(name), 'PUT', JSON.stringify(body));
          state.dirty = false;
          if (page === shown) say(`Saved ${name}.`);
        });
      },
    }, h('h2', {}, name),
    h('div', { class: 'row' }, inputs.map(([, label, el]) => h('label', {}, label, el))),
    h('div', { class: 'row' }, h('label', { class: 'check' }, paused, 'Paused'), h('button', {}, 'Save')));
    return state;
  }

  main.replaceChildren(h('h1', { tabindex: '-1' }, 'Queues'), box);
  return {
    async refresh() {
      const page = shown;
      const { queues } = await api('/v1/queues');
      if (page !== shown) return;
      if (!queues.length) return box.replaceChildren(h('p', {}, 'No queues yet.'));
      if (!forms.size) box.replaceChildren();
      for (const q of queues) {
        let form = forms.get(q.name);
        if (!form) {
          form = queueForm(q.name);
          forms.set(q.name, form);
          box.append(form.el);
        }
        if (!form.dirty) form.fill(q);
      }
    },
  };
}

// show draws the page the address names.
async function show() {
  shown++;
  say('');
  const [path, query] = location.hash.slice(1).split('?');
  const [, page, id] = path.split('/');
  if (page === 'run' && id) view = runPage(decodeURIComponent(id));
  else if (page === 'dead') view = deadPage();
  else if (page === 'queues') view = queuesPage();
  else view = runsPage(new URLSearchParams(query));
  for (const a of $('nav').querySelectorAll('a')) {
    if (a.hash === '#/' + (page || 'runs')) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  main.querySelector('h1').focus();
  await refresh();
}

async function refresh() {
  const page = shown;
  try {
    await view?.refresh();
    if (view && page === shown && pollFailed) say('');
  } catch (err) {
    if (page !== shown) return; // a page already left
    failed(err);
    pollFailed = true;
  }
}

// A burst of events gives one fetch.
let pending = 0;
function hint() {
  pending ||= setTimeout(() => { pending = 0; void refresh(); }, 300);
}

// listen reads the event stream with fetch, because EventSource cannot send the
// token in a header.
async function listen(signal) {
  while (!signal.aborted) {
    try {
      const res = await fetch('/v1/stream', { headers: headers(), signal, cache: 'no-store' });
      if (res.status === 401) return login('The token was not accepted.');
      if (!res.ok) throw new Error();
      $('live').textContent = 'live';
      hint(); // for what was missed while not connected
      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
      let text = '';
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        const messages = (text + value).split('\n\n');
        text = messages.pop();
        if (messages.some((m) => m.startsWith('event: run'))) hint();
      }
    } catch {
      // the server is away: try again
    }
    if (signal.aborted) return;
    $('live').textContent = 'reconnecting';
    await new Promise((ok) => setTimeout(ok, 3000));
  }
}

// keep leaves the token stored, for errors that do not say it is wrong.
function login(problem, keep = false) {
  stream?.abort();
  stream = null;
  view = null;
  shown++;
  if (!keep) {
    token = '';
    sessionStorage.removeItem('token');
  }
  $('nav').hidden = $('logout').hidden = true;
  $('live').textContent = '';
  say(problem);
  const field = h('input', { type: 'password', autocomplete: 'current-password', required: true });
  field.value = token;
  main.replaceChildren(h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      token = field.value.trim();
      void start();
    },
  }, h('h1', {}, 'Log in'), h('label', {}, 'Token (admin or read)', field), h('p', {}, h('button', {}, 'Log in'))));
  field.focus();
}

async function start() {
  try {
    await api('/v1/runs?limit=1');
  } catch (err) {
    if (err.status === 401) return login(token ? 'The token was not accepted.' : '');
    if (err.status === 403) return login('This token cannot read runs.');
    login(err.message, true);
    return;
  }
  if (token) sessionStorage.setItem('token', token);
  $('nav').hidden = false;
  $('logout').hidden = !token;
  stream = new AbortController();
  void listen(stream.signal);
  await show();
}

window.addEventListener('hashchange', () => {
  if (!stream) return;
  if (location.hash === '#main') return; // the skip link
  void show();
});
$('skip').addEventListener('click', (e) => { e.preventDefault(); main.focus(); });
$('logout').addEventListener('click', () => login(''));
// stream events can be missing (see the protocol)
setInterval(() => { if (stream && !document.hidden) void refresh(); }, 10000);
void start();
