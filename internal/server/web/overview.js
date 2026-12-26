// What needs attention, and the state of each queue. Every number links to the
// runs behind it.

import { api } from './api.js';
import {
  alive, command, duration, h, heading, loading, main, panel, runHash, serial, startCommand, sync,
} from './dom.js';

const STATUSES = ['queued', 'running', 'waiting', 'blocked', 'dead'];
const RESULTS = ['succeeded', 'dead', 'cancelled', 'continued'];
const DUE = 'queued,waiting'; // the list has no filter for "due"

function runs(text, query, label) {
  return h('a', { href: '#/runs?' + new URLSearchParams(query), 'data-key': label, 'aria-label': `${text} ${label}` }, String(text));
}

// the dead list counts without dismissed runs
const byStatus = (queue, status) => ({ queue, status, ...(status === 'dead' && { dismissed: 'false' }) });

// queueNumbers is the line of one queue on the Queues page; health is its entry
// of the overview, absent when it has no runs.
export function queueNumbers(queue, health) {
  if (!health) return h('p', { class: 'muted' }, 'No runs on it now.');
  return h('p', { class: 'nums' },
    STATUSES.map((s) => [runs(health.runs[s] || 0, byStatus(queue, s), `${s} on ${queue}`), ` ${s}, `]),
    health.oldest_due_ms === undefined ? 'none due'
      : ['oldest due waits ', runs(duration(health.oldest_due_ms), { queue, status: DUE }, `due on ${queue}`)]);
}

const table = (labels, rows) => h('table', { class: 'cards' },
  h('thead', {}, h('tr', {}, labels.map((l) => h('th', { scope: 'col' }, l)))),
  h('tbody', {}, rows.map((cells) => h('tr', {}, cells.map((c, i) => h('td', { 'data-label': labels[i] }, c))))));

const since = (run) => duration(Date.now() - Date.parse(run.finished_at || run.created_at));
const total = (queues, s) => queues.reduce((n, q) => n + (q.runs[s] || 0), 0);

function needsAction({ queues, unserved, outbox }, stuck) {
  const dead = total(queues, 'dead');
  const blocked = total(queues, 'blocked');
  const things = dead + blocked + unserved.length;
  return h('section', { class: `tk need filled ${things ? 'dead' : 'ok'}` }, h('h2', {}, 'Needs action'),
    h('p', { class: 'num', 'aria-hidden': 'true' }, String(things)),
    h('p', { class: 'title' }, things === 0 ? 'Nothing needs you' : h('span', { class: 'vh' }, `${things} `),
      things === 1 ? 'thing needs you' : things > 1 && 'things need you'),
    h('p', {}, runs(dead, { view: 'action', status: 'dead' }, 'dead runs'), ' dead, ',
      runs(blocked, { view: 'action', status: 'blocked' }, 'blocked runs'), ' blocked'),
    panel('Runs that need action', { class: 'items' },
      h('ul', { class: 'stack' }, stuck.map((r) => h('li', {}, h('a', { class: 'stub', href: runHash(r.id), 'data-key': 'stub ' + r.id },
        h('b', {}, r.workflow), h('em', { class: 'badge ' + r.status }, `${r.status}, ${since(r)}`),
        h('span', {}, r.error_preview || `on queue ${r.queue}`))))),
      dead + blocked > stuck.length && stuck.length > 0 &&
        h('p', {}, h('a', { href: '#/runs?view=action', 'data-key': 'all action' }, `All ${dead + blocked} runs that need action`)),
      unserved.length > 0 && [h('p', {}, 'Unserved work: due runs that no worker has asked for in the last 60 s.'),
        h('ul', { class: 'stack' }, unserved.map((u) => h('li', {},
          runs(u.runs, { queue: u.queue, workflow: u.workflow, status: DUE }, `unserved runs of ${u.workflow} on ${u.queue}`),
          ` of ${u.workflow} on queue ${u.queue}, the oldest waits ${duration(u.oldest_due_ms)}`)))],
      outbox > 0 && h('p', {}, `${outbox} messages wait to be delivered to other shards.`)));
}

function people({ queues }) {
  const waiting = queues.filter((q) => q.waiting_for_signal);
  const all = waiting.reduce((n, q) => n + q.waiting_for_signal, 0);
  return h('section', { class: 'people' }, h('h2', {}, 'Waiting for people'),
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

function queuePass(q, limits, unserved, i) {
  const running = q.runs.running || 0;
  const max = limits?.max_running;
  let tone = i % 2 ? 'running' : 'ok';
  let word = max == null ? 'no limit' : `${Math.max(0, max - running)} free`;
  if (max != null && running >= max) [tone, word] = ['full', 'full'];
  if (unserved.some((u) => u.queue === q.queue)) [tone, word] = ['unserved', 'no worker'];
  if (limits?.paused) [tone, word] = ['paused', 'paused'];
  return h('div', { class: `tk pass filled ${tone}` },
    h('h2', {}, h('a', { href: '#/runs?' + new URLSearchParams({ queue: q.queue }), 'data-key': 'queue ' + q.queue }, q.queue),
      h('span', {}, word)),
    h('p', { class: 'num' }, String(running), h('small', {}, max == null ? 'running' : `of ${max} running`)),
    max != null && pips(running, Number(max)),
    queueNumbers(q.queue, q));
}

function health({ queues, unserved }, limits) {
  return h('section', {}, h('h2', {}, 'Queue health'),
    panel('Queues', {}, queues.length === 0 ? h('p', { class: 'sheet' }, 'No queue has a run that is unfinished or dead.')
      : h('div', { class: 'passes' }, queues.map((q, i) => queuePass(q, limits.find((l) => l.name === q.queue), unserved, i)))));
}

// chart draws one bar for each minute in which runs ended, red on top for dead.
function chart(minutes, count) {
  const svg = (tag, attrs) => {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
    return el;
  };
  const all = minutes.map((m) => [RESULTS.reduce((n, s) => n + count(m, s), 0), count(m, 'dead')]).reverse();
  const top = Math.max(1, ...all.map(([n]) => n));
  const picture = svg('svg', { class: 'bars', 'aria-hidden': 'true' });
  all.forEach(([n, dead], i) => {
    const x = `${(i * 100) / 60}%`;
    const bar = (size, attrs) => picture.append(svg('rect', { x, width: '1.2%', y: `${100 - size}%`, height: `${size}%`, ...attrs }));
    bar((n / top) * 100, {});
    if (dead) picture.append(svg('rect', { x, width: '1.2%', y: `${100 - (n / top) * 100}%`, height: `${(dead / top) * 100}%`, class: 'bad' }));
  });
  return picture;
}

function ended(list) {
  const sum = (s) => list.reduce((n, e) => n + (e.status === s ? e.runs : 0), 0);
  const minutes = [...new Set(list.map((e) => e.minute))].reverse();
  const count = (m, s) => list.find((e) => e.minute === m && e.status === s)?.runs || 0;
  return h('section', { class: 'ended' }, h('h2', {}, 'Ended in the last hour'),
    h('div', { class: 'top' }, h('p', { class: 'num' }, String(RESULTS.reduce((n, s) => n + sum(s), 0))), chart(minutes, count)),
    h('p', { class: 'results' }, RESULTS.map((s) => [runs(sum(s), { status: s }, `${s} runs`), ` ${s} `])),
    h('p', { class: 'muted' }, 'The links open all runs with that result, not only those of the last hour.'),
    minutes.length > 0 && h('details', { 'data-key': 'minutes' }, h('summary', {}, 'Per minute'),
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
      box.querySelector(':scope > .loading')?.remove();
      const none = !o.queues.length && !o.ended.length && !o.unserved.length;
      const section = (name, data, make) => [name, JSON.stringify(data), make];
      sync(box, none ? [section('empty', null, () => h('div', { class: 'sheet' },
        h('p', {}, 'Nothing is running and nothing needs action. Start a worker, then a run with:'), command(startCommand())))] : [
        section('action', [o.queues, o.unserved, o.outbox, stuck.runs.map((r) => [r.id, r.status, since(r)])],
          () => needsAction(o, stuck.runs)),
        section('health', [o.queues, o.unserved, limits.queues.map((l) => [l.name, String(l.max_running?.rawJSON ?? l.max_running), l.paused])],
          () => health(o, limits.queues)),
        section('people', o.queues, () => people(o)),
        section('ended', o.ended, () => ended(o.ended)),
      ]);
    }),
  };
}
