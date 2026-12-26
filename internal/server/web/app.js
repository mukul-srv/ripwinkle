// The Ripwinkle dashboard: login, the pages the address names, and refresh.

import { api, canWrite, headers, session } from './api.js';
import { $, app, ask, closeDialogs, h, main, route, say } from './dom.js';
import { overviewPage } from './overview.js';
import { queuesPage } from './queues.js';
import { runPage } from './run.js';
import { runsPage } from './runs.js';
import { schedulesPage } from './schedules.js';
import { workersPage } from './workers.js';

const PAGES = { queues: queuesPage, schedules: schedulesPage, workers: workersPage };
const REFRESH_GAP = 2000; // a burst of events gives at most one fetch in this time

let view = null; // {refresh} of the page shown
let stream = null;
let pollFailed = false; // the message shown is from a poll
let current = ''; // the address of the page shown

function failed(err) {
  if (err.status === 401) return login(session.token ? 'The token was not accepted.' : '');
  pollFailed = false;
  say(err.message);
}

// show draws the page the address names.
async function show() {
  route.n++;
  route.job = false;
  current = location.hash;
  say('');
  pollFailed = false;
  const at = current.indexOf('?');
  const path = current.slice(1, at < 0 ? undefined : at);
  const params = new URLSearchParams(at < 0 ? '' : current.slice(at + 1));
  const [, page, id] = path.split('/');
  let runID = id;
  try {
    runID &&= decodeURIComponent(id);
  } catch {
    // shown as typed
  }
  if (page === 'run' && runID) view = runPage(runID);
  else if (Object.hasOwn(PAGES, page)) view = PAGES[page]();
  else if (['runs', 'run', 'dead'].includes(page)) view = runsPage(params, page === 'dead' && 'action');
  else view = overviewPage();
  const section = Object.hasOwn(PAGES, page) ? '#/' + page : ['runs', 'run', 'dead'].includes(page) ? '#/runs' : '#/';
  for (const a of $('nav').querySelectorAll('a')) {
    if (a.hash === section) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  main.querySelector('h1').focus();
  last = Date.now();
  await refresh();
}

let tallied = 0;
// count shows beside Runs how many need action.
function count({ queues }) {
  tallied = Date.now();
  const n = queues.reduce((sum, q) => sum + (q.runs.dead || 0) + (q.runs.blocked || 0), 0);
  $('need').textContent = n || '';
  $('need-words').textContent = n ? `${n} need action` : '';
}

// tally reads the number, unless the page shown has just done so.
async function tally() {
  if (!stream || Date.now() - tallied < 5000) return;
  tallied = Date.now();
  try {
    count(await api('/v1/overview'));
  } catch {
    // the page itself reports a server that is away
  }
}

function lost(away) {
  $('live').textContent = away ? 'reconnecting' : 'live';
  $('live').toggleAttribute('data-away', away);
}

async function refresh(force) {
  const n = route.n;
  try {
    await view?.refresh(force);
    if (n === route.n && pollFailed) { pollFailed = false; say(''); }
  } catch (err) {
    if (n !== route.n) return; // a page already left
    for (const el of main.querySelectorAll('.loading')) el.textContent = 'Could not load. Trying again.';
    failed(err);
    pollFailed = view !== null;
  } finally {
    void tally();
  }
}

let pending = 0;
let last = 0;
function hint() {
  pending ||= setTimeout(() => {
    pending = 0;
    last = Date.now();
    void refresh();
  }, Math.max(300, last + REFRESH_GAP - Date.now()));
}

// listen reads the event stream with fetch, because EventSource cannot send the
// token in a header.
async function listen(signal) {
  while (!signal.aborted) {
    try {
      const res = await fetch('/v1/stream', { headers: headers(), signal, cache: 'no-store' });
      if (res.status === 401) return login('The token was not accepted.');
      if (!res.ok) throw new Error();
      lost(false);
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
    lost(true);
    await new Promise((ok) => setTimeout(ok, 3000));
  }
}

// keep leaves the token stored, for errors that do not say it is wrong.
function login(problem, keep = false) {
  stream?.abort();
  stream = null;
  view = null;
  route.n++;
  route.job = false;
  closeDialogs();
  tallied = 0;
  $('need').textContent = $('need-words').textContent = '';
  if (!keep) {
    session.token = '';
    sessionStorage.removeItem('token');
  }
  $('nav').hidden = $('logout').hidden = true;
  $('live').textContent = '';
  pollFailed = false;
  say(problem);
  const field = h('input', { type: 'password', autocomplete: 'current-password', required: true });
  field.value = session.token;
  main.replaceChildren(h('form', {
    class: 'tk login',
    onsubmit: (e) => {
      e.preventDefault();
      session.token = field.value.trim();
      void start();
    },
  }, h('h1', {}, 'Log in'), h('label', {}, 'Token (admin or read)', field), h('p', {}, h('button', { class: 'main' }, 'Log in'))));
  field.focus();
}

async function start() {
  try {
    await api('/v1/runs?limit=1&view=summary');
    session.role = (await api('/v1/info')).role;
  } catch (err) {
    if (err.status === 401) return login(session.token ? 'The token was not accepted.' : '');
    if (err.status === 403) return login('This token cannot read runs.');
    return login(err.message, true);
  }
  if (session.token) sessionStorage.setItem('token', session.token);
  $('nav').hidden = false;
  $('logout').hidden = !session.token;
  $('role').textContent = canWrite() ? '' : 'read only';
  stream = new AbortController();
  void listen(stream.signal);
  await show();
}

Object.assign(app, { failed, login, show, refresh, count });

// mayLeave asks before a running bulk action is stopped by leaving the page.
const mayLeave = () => ask('A bulk action is still running. Leave and stop it?', 'Leave');

window.addEventListener('hashchange', async () => {
  if (!stream) return;
  if (location.hash === '#main' || location.hash === current) return; // the skip link, or a refused leave
  if (route.job) {
    const to = location.hash;
    history.replaceState(null, '', current || location.pathname);
    if (!(await mayLeave())) return;
    route.job = false;
    location.hash = to;
    return;
  }
  closeDialogs();
  void show();
});
window.addEventListener('beforeunload', (e) => { if (route.job) e.preventDefault(); });
$('skip').addEventListener('click', (e) => { e.preventDefault(); main.focus(); });
$('logout').addEventListener('click', async () => {
  if (route.job && !(await mayLeave())) return;
  $('role').textContent = '';
  login('');
});
// stream events can be missing (see the protocol)
setInterval(() => { if (stream && !document.hidden) hint(); }, 10000);
void start();
