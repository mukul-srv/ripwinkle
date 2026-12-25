// What needs attention, and the state of each queue. Every number links to the
// runs behind it.

import { api } from './api.js';
import {
  alive, command, duration, h, heading, loading, main, serial, startCommand, sync,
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
  return h('p', {},
    STATUSES.map((s) => [runs(health.runs[s] || 0, byStatus(queue, s), `${s} on ${queue}`), ` ${s}, `]),
    health.oldest_due_ms === undefined ? 'none due'
      : ['oldest due waits ', runs(duration(health.oldest_due_ms), { queue, status: DUE }, `due on ${queue}`)]);
}

const table = (labels, rows) => h('table', { class: 'cards' },
  h('thead', {}, h('tr', {}, labels.map((l) => h('th', { scope: 'col' }, l)))),
  h('tbody', {}, rows.map((cells) => h('tr', {}, cells.map((c, i) => h('td', { 'data-label': labels[i] }, c))))));

function needsAction({ queues, unserved, outbox }) {
  const total = (s) => queues.reduce((n, q) => n + (q.runs[s] || 0), 0);
  return h('section', {}, h('h2', {}, 'Needs action'),
    h('p', {}, runs(total('dead'), { view: 'action', status: 'dead' }, 'dead runs'), ' dead, ',
      runs(total('blocked'), { view: 'action', status: 'blocked' }, 'blocked runs'), ' blocked'),
    unserved.length > 0 && [h('p', {}, 'Unserved work: due runs that no worker has asked for in the last 60 s.'),
      h('ul', {}, unserved.map((u) => h('li', {},
        runs(u.runs, { queue: u.queue, workflow: u.workflow, status: DUE }, `unserved runs of ${u.workflow} on ${u.queue}`),
        ` of ${u.workflow} on queue ${u.queue}, the oldest waits ${duration(u.oldest_due_ms)}`)))],
    outbox > 0 && h('p', {}, `${outbox} messages wait to be delivered to other shards.`));
}

function people({ queues }) {
  const waiting = queues.filter((q) => q.waiting_for_signal);
  const total = waiting.reduce((n, q) => n + q.waiting_for_signal, 0);
  return h('section', {}, h('h2', {}, 'Waiting for people'),
    h('p', {}, runs(total, { view: 'waiting' }, 'runs waiting for a signal'), ' waiting for a signal'),
    h('ul', {}, waiting.map((q) => h('li', {},
      runs(q.waiting_for_signal, { view: 'waiting', queue: q.queue }, `waiting for a signal on ${q.queue}`), ` on queue ${q.queue}`))));
}

function health({ queues }) {
  return h('section', {}, h('h2', {}, 'Queue health'), queues.length === 0 ? h('p', {}, 'No queue has a run that is unfinished or dead.')
    : table(['Queue', ...STATUSES, 'Oldest due waits'], queues.map((q) => [
      h('a', { href: '#/runs?' + new URLSearchParams({ queue: q.queue }), 'data-key': 'queue ' + q.queue }, q.queue),
      ...STATUSES.map((s) => runs(q.runs[s] || 0, byStatus(q.queue, s), `${s} on ${q.queue}`)),
      q.oldest_due_ms === undefined ? 'none due' : runs(duration(q.oldest_due_ms), { queue: q.queue, status: DUE }, `due on ${q.queue}`),
    ])));
}

function ended(list) {
  const total = (s) => list.reduce((n, e) => n + (e.status === s ? e.runs : 0), 0);
  const minutes = [...new Set(list.map((e) => e.minute))].reverse();
  const count = (m, s) => list.find((e) => e.minute === m && e.status === s)?.runs || 0;
  return h('section', {}, h('h2', {}, 'Ended in the last hour'),
    h('p', {}, RESULTS.map((s) => [runs(total(s), { status: s }, `${s} runs`), ` ${s} `])),
    h('p', { class: 'muted' }, 'The links open all runs with that result, not only those of the last hour.'),
    minutes.length > 0 && h('details', { 'data-key': 'minutes' }, h('summary', {}, 'Per minute'),
      table(['Minute', ...RESULTS], minutes.map((m) => [new Date(m).toLocaleTimeString(), ...RESULTS.map((s) => String(count(m, s)))]))));
}

export function overviewPage() {
  const here = alive();
  const box = h('div', {}, loading());
  main.replaceChildren(heading('Overview'), box);
  return {
    refresh: serial(async () => {
      const o = await api('/v1/overview');
      if (!here()) return;
      const none = !o.queues.length && !o.ended.length && !o.unserved.length;
      const section = (name, data, make) => [name, JSON.stringify(data), make];
      sync(box, none ? [section('empty', null, () => h('div', {},
        h('p', {}, 'Nothing is running and nothing needs action. Start a worker, then a run with:'), command(startCommand())))] : [
        section('action', [o.queues, o.unserved, o.outbox], () => needsAction(o)),
        section('people', o.queues, () => people(o)),
        section('health', o.queues, () => health(o)),
        section('ended', o.ended, () => ended(o.ended)),
      ]);
    }),
  };
}
