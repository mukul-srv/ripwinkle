// What needs attention, and the state of each queue. Every number links to the
// runs behind it.

import { api } from './api.js';
import {
  alive, app, command, duration, errorText, h, heading, icon, loading, main, panel, runHash, serial, startCommand, sync,
} from './dom.js';

const STATUSES = ['queued', 'running', 'waiting', 'blocked', 'dead'];
const RESULTS = ['succeeded', 'dead', 'cancelled', 'continued'];
const DUE = 'queued,waiting'; // the list has no filter for "due"

// word, when given, is part of the link: a short number alone would need a wide gap for its target
function runs(n, query, label, word) {
  return h('a', { href: '#/runs?' + new URLSearchParams(query), 'data-key': label, 'aria-label': `${n} ${label}` },
    word ? `${n} ${word}` : String(n));
}

// the dead list counts without dismissed runs
const byStatus = (queue, status) => ({ queue, status, ...(status === 'dead' && { dismissed: 'false' }) });

// queueNumbers are the cells of one queue; health is its entry of the overview,
// absent when it has no runs.
export function queueNumbers(queue, health) {
  if (!health) return h('p', { class: 'muted' }, 'No runs on it now.');
  const cell = (label, value) => h('div', {}, h('dt', {}, label), h('dd', {}, value));
  return h('dl', { class: 'nums' },
    STATUSES.map((s) => cell(s, runs(health.runs[s] || 0, byStatus(queue, s), `${s} on ${queue}`))),
    cell('due wait', health.oldest_due_ms === undefined ? 'none'
      : runs(duration(health.oldest_due_ms), { queue, status: DUE }, `due on ${queue}`)));
}

const table = (labels, rows) => h('table', { class: 'cards' },
  h('thead', {}, h('tr', {}, labels.map((l) => h('th', { scope: 'col' }, l)))),
  h('tbody', {}, rows.map((cells) => h('tr', {}, cells.map((c, i) => h('td', { 'data-label': labels[i] }, c))))));

const since = (run) => duration(Date.now() - Date.parse(run.finished_at || run.created_at));
const total = (queues, s) => queues.reduce((n, q) => n + (q.runs[s] || 0), 0);

// live is text that a refresh changes in place, so that a passing second does not
// rebuild what is around it.
const live = (key, value) => h('span', { 'data-live': key }, value);
const unservedKey = (u) => JSON.stringify([u.queue, u.workflow]);

// needing counts the runs that need action, for this page and the menu.
export function needing({ queues, unserved }) {
  const dead = total(queues, 'dead');
  const blocked = total(queues, 'blocked');
  const noWorker = unserved.reduce((n, u) => n + u.runs, 0);
  return { dead, blocked, noWorker, all: dead + blocked + noWorker };
}

function needsAction({ queues, unserved, outbox }, stuck) {
  const { dead, blocked, noWorker, all: things } = needing({ queues, unserved });
  const state = things ? 'dead' : 'ok';
  return h('section', { class: `tk need filled ${state}` }, h('h2', {}, icon(state), 'Needs action'),
    h('p', { class: 'num', 'aria-hidden': 'true' }, String(things)),
    h('p', { class: 'title' }, things === 0 ? 'Nothing needs you' : h('span', { class: 'vh' }, `${things} `),
      things === 1 ? 'run needs you' : things > 1 && 'runs need you'),
    h('p', {}, runs(dead, { view: 'action', status: 'dead' }, 'dead runs', 'dead'), ', ',
      runs(blocked, { view: 'action', status: 'blocked' }, 'blocked runs', 'blocked'), ', ',
      h('strong', {}, String(noWorker)), ' with no worker'),
    panel('Runs that need action', { class: 'items' },
      unserved.length > 0 && [h('p', {}, 'No worker: due runs that no worker has asked for in the last 60 s.'),
        h('ul', { class: 'stack' }, unserved.map((u) => h('li', {},
          runs(u.runs, { queue: u.queue, workflow: u.workflow, status: DUE }, `unserved runs of ${u.workflow} on ${u.queue}`),
          ` of ${u.workflow} on queue ${u.queue}, the oldest waits `, live(unservedKey(u), duration(u.oldest_due_ms)))))],
      h('ul', { class: 'stack' }, stuck.map((r) => h('li', {}, h('a', { class: 'stub', href: runHash(r.id), 'data-key': 'stub ' + r.id },
        h('b', {}, r.workflow),
        h('em', { class: 'badge ' + r.status }, icon(r.status), `${r.status}, `, live(r.id, since(r))),
        h('span', {}, errorText(r.error_preview) || `on queue ${r.queue}`))))),
      dead + blocked > stuck.length && stuck.length > 0 &&
        h('p', {}, h('a', { href: '#/runs?view=action', 'data-key': 'all action' }, `All ${dead + blocked} runs that need action`)),
      outbox > 0 && h('p', {}, `${outbox} messages wait to be delivered to other shards.`)));
}

function people({ queues }) {
  const waiting = queues.filter((q) => q.waiting_for_signal);
  const all = waiting.reduce((n, q) => n + q.waiting_for_signal, 0);
  return h('section', { class: 'people' }, h('h2', {}, icon('waiting'), 'Waiting for people'),
    h('p', {}, runs(all, { view: 'waiting' }, 'runs waiting for a signal'), ' waiting for a signal'),
    panel('Waiting for a signal, by queue', {}, h('ul', {}, waiting.map((q) => h('li', {},
      runs(q.waiting_for_signal, { view: 'waiting', queue: q.queue }, `waiting for a signal on ${q.queue}`), ` on queue ${q.queue}`)))));
}

// pips draws the running runs against the limit.
function pips(running, max) {
  if (max <= 20) {
    return h('div', { class: 'pips', 'aria-hidden': 'true' },
      Array.from({ length: max }, (_, i) => h('i', { class: i < running && 'on' })));
  }
  const bar = (width, opacity) => {
    const rect = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
    for (const [k, v] of Object.entries({ width, height: 18, rx: 7, opacity })) rect.setAttribute(k, v);
    return rect;
  };
  const picture = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  picture.append(bar('100%', 0.25), bar(`${Math.min(100, (running / max) * 100)}%`, 1));
  return h('div', { class: 'pips', 'aria-hidden': 'true' }, picture);
}

// queueState is how a queue is marked, on this page and on Queues. limits is its
// configuration and health its entry of the overview; either may be absent.
export function queueState(name, limits, health, unserved) {
  const running = health?.runs.running || 0;
  // a limit past 2^53 arrives as JSON.rawJSON: its text is shown, its number is near enough for the bar
  const limit = limits?.max_running?.rawJSON ?? limits?.max_running;
  const max = limit == null ? null : Number(limit);
  const mine = unserved.filter((u) => u.queue === name);
  let tone = 'ok';
  let word = max == null ? 'no limit' : `${Math.max(0, max - running)} free`;
  if (max != null && running >= max) [tone, word] = ['full', 'full'];
  if (mine.length) [tone, word] = ['unserved', `no worker for ${mine.length === 1 ? mine[0].workflow : mine.length + ' workflows'}`];
  if (limits?.paused) [tone, word] = ['paused', 'paused'];
  return { tone, word, running, limit, max };
}

function queuePass(q, limits, unserved) {
  const { tone, word, running, limit, max } = queueState(q.queue, limits, q, unserved);
  return h('div', { class: `tk pass filled ${tone}` },
    h('h2', {}, h('a', { href: '#/runs?' + new URLSearchParams({ queue: q.queue }), 'data-key': 'queue ' + q.queue }, q.queue),
      h('span', {}, icon(tone), word)),
    h('p', { class: 'num' }, String(running), h('small', {}, max == null ? 'running' : `of ${limit} running`)),
    max != null && pips(running, max),
    queueNumbers(q.queue, q));
}

function health({ queues, unserved }, limits) {
  return h('section', {}, h('h2', {}, 'Queue health'),
    panel('Queues', {}, queues.length === 0 ? h('p', { class: 'sheet' }, 'No queue has a run that is unfinished or dead.')
      : h('div', { class: 'passes' }, queues.map((q) => queuePass(q, limits.find((l) => l.name === q.queue), unserved)))));
}

// share is one bar, cut in proportion to the results.
function share(sums) {
  const svg = (tag, attrs) => {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
    return el;
  };
  const all = sums.reduce((n, [, runs_]) => n + runs_, 0);
  const picture = svg('svg', { class: 'share', 'aria-hidden': 'true' });
  let at = 0;
  for (const [status, n] of sums) {
    if (!n) continue;
    picture.append(svg('rect', { x: `${(at / all) * 100}%`, width: `${(n / all) * 100}%`, height: '100%', class: status }));
    at += n;
  }
  return picture;
}

function ended(list) {
  const sum = (s) => list.reduce((n, e) => n + (e.status === s ? e.runs : 0), 0);
  const minutes = [...new Set(list.map((e) => e.minute))].reverse();
  const count = (m, s) => list.find((e) => e.minute === m && e.status === s)?.runs || 0;
  return h('section', { class: 'ended' }, h('h2', {}, 'Ended in the last hour'),
    h('div', { class: 'top' }, h('p', { class: 'num' }, String(RESULTS.reduce((n, s) => n + sum(s), 0))),
      share(RESULTS.map((s) => [s, sum(s)]))),
    h('ul', { class: 'results' }, RESULTS.map((s) => h('li', {}, h('span', { class: 'badge ' + s }, icon(s)),
      runs(sum(s), { status: s }, `${s} runs`, s)))),
    minutes.length > 0 && h('details', { 'data-key': 'minutes' }, h('summary', {}, 'Per minute'),
      h('p', { class: 'muted' }, 'The links above open all runs with that result, of any age.'),
      panel('Ended per minute', {},
        table(['Minute', ...RESULTS], minutes.map((m) => [new Date(m).toLocaleTimeString(), ...RESULTS.map((s) => String(count(m, s)))])))));
}

export function overviewPage() {
  const here = alive();
  const box = h('div', { class: 'overview' }, loading());
  main.replaceChildren(heading('Overview', { class: 'vh' }), box);
  return {
    refresh: serial(async () => {
      const [o, stuck, limits] = await Promise.all([api('/v1/overview'),
        api('/v1/runs?' + new URLSearchParams({ status: 'dead,blocked', dismissed: 'false', view: 'summary', limit: 20 })),
        api('/v1/queues').catch(() => ({ queues: [] }))]); // the counts stay readable without the limits
      if (!here()) return;
      app.count(o);
      box.querySelector(':scope > .loading')?.remove();
      const none = !o.queues.length && !o.ended.length && !o.unserved.length;
      const section = (name, data, make) => [name, JSON.stringify(data), make];
      sync(box, none ? [section('empty', null, () => h('div', { class: 'sheet' },
        h('p', {}, 'Nothing is running and nothing needs action. Start a worker, then a run with:'), command(startCommand())))] : [
        section('action', [total(o.queues, 'dead'), total(o.queues, 'blocked'), o.unserved.map((u) => [u.queue, u.workflow, u.runs]),
          o.outbox, stuck.runs.map((r) => [r.id, r.status, r.workflow, r.queue, r.error_preview])],
          () => needsAction(o, stuck.runs)),
        section('health', [o.queues, o.unserved, limits.queues.map((l) => [l.name, String(l.max_running?.rawJSON ?? l.max_running), l.paused])],
          () => health(o, limits.queues)),
        section('people', o.queues, () => people(o)),
        section('ended', o.ended, () => ended(o.ended)),
      ]);
      const now = new Map([...stuck.runs.map((r) => [r.id, since(r)]),
        ...o.unserved.map((u) => [unservedKey(u), duration(u.oldest_due_ms)])]);
      for (const el of box.querySelectorAll('[data-live]')) {
        const value = now.get(el.dataset.live);
        if (value !== undefined && el.textContent !== value) el.textContent = value;
      }
    }),
  };
}
