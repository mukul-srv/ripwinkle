// What needs attention, and the state of each queue. Every number links to the
// runs behind it.

import { api } from './api.js';
import {
  alive, app, command, duration, errorText, h, heading, icon, live, loading, main, panel, refreshLive, runHash, serial, startCommand, sync,
} from './dom.js';

const STATUSES = ['queued', 'running', 'waiting', 'blocked', 'dead'];
const RESULTS = ['succeeded', 'dead', 'cancelled', 'continued'];
const DUE = 'queued,waiting'; // the list has no filter for "due"
const LONG_WAIT = 60000; // the age at which work with no worker is reported

function runs(n, query, label) {
  return h('a', { href: '#/runs?' + new URLSearchParams(query), 'data-key': label, 'aria-label': `${n} ${label}` }, String(n));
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

const unservedKey = (u) => JSON.stringify([u.queue, u.workflow]);

// needing counts the runs that need action, for this page and the menu.
export function needing({ queues, unserved }) {
  const dead = total(queues, 'dead');
  const blocked = total(queues, 'blocked');
  const noWorker = unserved.reduce((n, u) => n + u.runs, 0);
  return { dead, blocked, noWorker, all: dead + blocked + noWorker };
}

// alike puts together the runs that are the same workflow, state and error. A
// preview the server may have cut, or none, does not show that two are alike.
function alike(runs_) {
  const groups = new Map();
  for (const r of runs_) {
    const same = r.error_preview && [...r.error_preview].length < 300;
    const key = JSON.stringify(same ? [r.workflow, r.status, r.error_preview] : r.id);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(r);
  }
  return [...groups.values()];
}

const age = (r) => h('em', { class: 'badge ' + r.status }, icon(r.status), `${r.status}, `, live(r.id, since(r)));

// ticket is one failure. Alike runs share it, and it opens to each of them.
// more is set when the server has runs beyond those read, so a count is a floor.
function ticket(group, more) {
  const [r] = group;
  const text = errorText(r.error_preview) || `on queue ${r.queue}`;
  const top = (count) => [h('b', {}, r.workflow, count), age(r), h('span', { class: 'why' }, text)];
  if (group.length === 1) return h('li', {}, h('a', { class: 'stub', href: runHash(r.id), 'data-key': 'stub ' + r.id }, top()));
  return h('li', {}, h('details', { class: 'group', 'data-key': 'stub ' + group.at(-1).id },
    h('summary', { class: 'stub' }, top(h('i', { class: 'count' }, `\u00d7${group.length}${more ? '+' : ''}`))),
    h('ul', {}, group.map((one) => h('li', {}, h('a', { href: runHash(one.id), 'data-key': 'stub ' + one.id },
      h('span', {}, one.queue), h('code', {}, one.id.slice(-8)), live(one.id, since(one))))))));
}

// missing is one workflow that no worker asks for.
function missing(u) {
  return h('li', {}, h('a', {
    class: 'gap', href: '#/runs?' + new URLSearchParams({ queue: u.queue, workflow: u.workflow, status: DUE }),
    'data-key': `unserved runs of ${u.workflow} on ${u.queue}`,
  }, icon('unserved'), h('b', {}, u.workflow), h('small', {}, h('span', { class: 'vh' }, ' on queue '), u.queue),
  h('strong', {}, String(u.runs), h('span', { class: 'vh' }, ' runs, the oldest waits')),
  live(unservedKey(u), duration(u.oldest_due_ms))));
}

// split is the total cut by kind: a bar, and a link or a button under it.
function split(dead, blocked, noWorker) {
  const kinds = [['dead', dead], ['blocked', blocked], ['unserved', noWorker]].filter(([, n]) => n);
  const part = (kind, n) => {
    const word = kind === 'unserved' ? 'no worker' : kind;
    const content = [h('b', {}, h('i', { class: 'sw ' + kind, 'aria-hidden': 'true' }), String(n)), h('span', {}, icon(kind), word)];
    if (kind !== 'unserved') {
      return h('a', { href: '#/runs?' + new URLSearchParams({ view: 'action', status: kind }), 'data-key': kind + ' runs' }, content);
    }
    // the list of runs has no filter for "no worker": the rows below link each
    return h('button', {
      type: 'button', 'data-key': 'no worker',
      onclick: (e) => {
        const first = e.target.closest('section').querySelector('.gap');
        first.scrollIntoView({ block: 'nearest' });
        first.focus();
      },
    }, content);
  };
  return [share(kinds), h('div', { class: 'split3' }, kinds.map(([kind, n]) => part(kind, n)))];
}

function needsAction({ queues, unserved, outbox }, stuck) {
  const { dead, blocked, noWorker, all: things } = needing({ queues, unserved });
  const state = things ? 'dead' : 'ok';
  const more = dead + blocked > stuck.length;
  return h('section', { class: `tk need filled ${state}` }, h('h2', {}, icon(state), 'Needs action'),
    things ? h('p', { class: 'num', 'aria-hidden': 'true' }, String(things)) : h('p', { class: 'num' }, icon('ok')),
    h('p', { class: things ? 'vh' : 'title' }, things === 0 ? 'Nothing needs you' : `${things} ${things === 1 ? 'run needs' : 'runs need'} you`),
    things > 0 && split(dead, blocked, noWorker),
    noWorker > 0 && h('details', { class: 'help', 'data-key': 'help' },
      h('summary', { 'aria-label': 'What does no worker mean?' }, h('i', { 'aria-hidden': 'true' }, '?')),
      h('p', {}, 'No worker: due runs that no worker has asked for in the last 60 s.')),
    panel('Runs that need action', { class: 'items' },
      stuck.length > 0 && h('ul', { class: 'stack tickets' }, alike(stuck).map((g) => ticket(g, more))),
      unserved.length > 0 && h('ul', { class: 'gaps', 'aria-label': 'No worker' }, unserved.map(missing)),
      outbox > 0 && h('p', {}, `${outbox} messages wait to be delivered to other shards.`)),
    h('p', { class: 'more' }),
    dead + blocked > 0 && h('a', { class: 'all', href: '#/runs?view=action', 'data-key': 'all action' },
      `View ${dead + blocked} stopped ${dead + blocked === 1 ? 'run' : 'runs'}`));
}

// A panel of fixed height shows whole rows only, and says how many follow.
const overflows = (area) => area.scrollHeight > area.clientHeight + 1;
const say = (el, text) => { if (el.textContent !== text) el.textContent = text; };

// fitNeed hides trailing tickets, which the link below has, but never the one
// with the focus, and then ends the panel on the last whole row.
function fitNeed(area) {
  if (!area) return;
  const at = area.scrollTop;
  const note = area.parentElement.querySelector(':scope > .more');
  Object.assign(area.style, { flex: '', maxHeight: '' });
  say(note, '');
  const tickets = [...area.querySelectorAll('.tickets > li')];
  for (const li of tickets) li.hidden = false;
  if (area.querySelector('details[open]')) return; // an open ticket is read by scrolling
  const keep = Math.max(0, tickets.findIndex((li) => li.contains(document.activeElement)));
  for (let i = tickets.length - 1; i > keep && overflows(area); i--) tickets[i].hidden = true;
  if (!overflows(area)) return;
  say(note, '\u2193'); // takes its line before the rows are measured
  const top = area.getBoundingClientRect().top - area.scrollTop;
  const ends = [...area.querySelectorAll('.tickets > li:not([hidden]), .gaps > li, :scope > p')]
    .map((el) => el.getBoundingClientRect().bottom - top).filter((end) => end <= area.clientHeight + 1);
  if (ends.length) Object.assign(area.style, { flex: '0 0 auto', maxHeight: `${Math.max(...ends)}px` });
  area.scrollTop = at;
}

// fitQueues gives the rows of cards a height at which whole ones fill the panel.
function fitQueues(cards) {
  if (!cards) return;
  const area = cards.parentElement;
  const at = area.scrollTop;
  cards.style.gridAutoRows = '';
  // the height of the layout: a card that still rises does not count
  if (cards.offsetHeight > area.clientHeight + 1) {
    const card = cards.firstElementChild.offsetHeight;
    const gap = Number.parseFloat(getComputedStyle(cards).rowGap);
    const n = Math.max(1, Math.floor((area.clientHeight + gap) / (card + gap)));
    cards.style.gridAutoRows = `${Math.max(card, (area.clientHeight - (n - 1) * gap) / n)}px`;
  }
  area.scrollTop = at;
}

// follow counts what is below the end of each panel.
function follow(box) {
  const need = box.querySelector('.need .panel');
  if (need) {
    const end = need.getBoundingClientRect().bottom;
    const n = [...need.querySelectorAll('.gaps > li')].filter((li) => li.getBoundingClientRect().bottom > end + 1).length;
    say(need.parentElement.querySelector(':scope > .more'),
      n ? `\u2193 ${n} more ${n === 1 ? 'workflow' : 'workflows'} with no worker` : '');
  }
  const cards = box.querySelector('.passes');
  if (cards) {
    const area = cards.parentElement;
    const end = area.scrollTop + area.clientHeight + 1;
    const n = [...cards.children].filter((c) => c.offsetTop - cards.firstElementChild.offsetTop + c.offsetHeight > end).length;
    say(cards.closest('section').querySelector('h2 .more'), n ? `\u2193 ${n} more` : '');
  }
}

// A fit resets heights, which stops a scroll under way, so only a new size, a
// new section, or an opened or focused ticket asks for one.
const fitted = new WeakMap();
function fit(box) {
  const fonts = [...document.fonts].filter((f) => f.status === 'loaded').length; // a late font moves the rows
  const now = [box.clientWidth, box.clientHeight, fonts, ...box.children, ...box.querySelectorAll('details[open], .tickets > li:focus-within')];
  const last = fitted.get(box);
  if (last?.length === now.length && now.every((v, i) => v === last[i])) return follow(box);
  fitted.set(box, now);
  fitNeed(box.querySelector('.need .panel'));
  fitQueues(box.querySelector('.passes'));
  follow(box);
}

function people({ queues }) {
  const waiting = queues.filter((q) => q.waiting_for_signal);
  const all = waiting.reduce((n, q) => n + q.waiting_for_signal, 0);
  // hidden words complete the name: an aria-label would not hold the visible text
  const link = (query, key, ...content) => h('a', { href: '#/runs?' + new URLSearchParams(query), 'data-key': key }, ...content);
  const said = (text) => h('span', { class: 'vh' }, text);
  return h('section', { class: 'people' }, h('h2', {}, icon('waiting'), 'Waiting for people'),
    panel('Waiting for a signal, by queue', {}, h('ul', {},
      h('li', {}, link({ view: 'waiting' }, 'runs waiting for a signal',
        all ? h('b', { class: 'num' }, String(all)) : [icon('ok'), 'Nobody'], said(' waiting for a signal'))),
      waiting.map((q) => h('li', {}, link({ view: 'waiting', queue: q.queue }, `waiting for a signal on ${q.queue}`,
        h('b', {}, String(q.waiting_for_signal)), said(' waiting for a signal on'), ' ', q.queue))))));
}

// pips draws the running runs against the limit.
export function pips(running, max) {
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

// facts are what matters now about a queue: no count of zero.
export function facts(q) {
  const { dead, blocked, queued } = q.runs;
  const fact = (n, shape, word, query) => n && h('a', {
    href: '#/runs?' + new URLSearchParams(query), 'data-key': `${word} on ${q.queue}`, 'aria-label': `${n} ${word} on ${q.queue}`,
  }, icon(shape), h('b', {}, String(n)), ' ', word);
  return [
    fact(dead, 'dead', 'dead', byStatus(q.queue, 'dead')),
    fact(blocked, 'blocked', 'blocked', byStatus(q.queue, 'blocked')),
    fact(queued, 'queued', 'queued', byStatus(q.queue, 'queued')),
    q.oldest_due_ms >= LONG_WAIT && fact(duration(q.oldest_due_ms), 'waiting', 'wait', { queue: q.queue, status: DUE }),
  ].filter(Boolean);
}

function queuePass(q, limits, unserved) {
  const { tone, word, running, limit, max } = queueState(q.queue, limits, q, unserved);
  return h('div', { class: `tk pass filled ${tone}` },
    h('h2', {}, h('a', { href: '#/runs?' + new URLSearchParams({ queue: q.queue }), 'data-key': 'queue ' + q.queue }, q.queue),
      h('span', {}, icon(tone), word)),
    h('p', { class: 'num' }, String(running), h('small', {}, max == null ? 'running' : `of ${limit} running`)),
    max != null && pips(running, max),
    h('div', { class: 'facts3' }, facts(q).slice(0, 2), // the rest is on the Queues page
      h('a', { class: 'go', href: '#/queues', 'data-key': 'figures ' + q.queue, 'aria-label': 'All figures of queue ' + q.queue }, '\u2192')));
}

// balance gives each card its columns of 12, so that no row is left with one
// card while others have more: rows differ by one card at most.
function balance(cards, size, most) {
  const rows = Math.ceil(cards.length / most);
  let at = 0;
  for (let row = 0; row < rows; row++) {
    const n = Math.floor(cards.length / rows) + (row < cards.length % rows ? 1 : 0);
    for (let i = 0; i < n; i++) cards[at++].dataset[size] = String(12 / n);
  }
}

function health({ queues, unserved }, limits) {
  const cards = queues.map((q) => queuePass(q, limits.find((l) => l.name === q.queue), unserved));
  const n = cards.length;
  balance(cards, 'wide', n <= 6 || n === 9 ? 3 : 4);
  balance(cards, 'mid', n === 2 || n === 4 ? 2 : 3);
  return h('section', {}, h('h2', {}, 'Queue health', h('span', { class: 'more' })),
    panel('Queues', {}, n === 0 ? h('p', { class: 'sheet' }, 'No queue has a run that is unfinished or dead.')
      : h('div', { class: 'passes' }, cards)));
}

// share is one bar, cut in proportion to the results.
function share(sums) {
  const svg = (tag, attrs) => {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
    return el;
  };
  const some = sums.filter(([, n]) => n);
  const all = some.reduce((n, [, runs_]) => n + runs_, 0);
  // no part is a sliver: each has a least width, and together they fill the track
  const widths = some.map(([, n]) => Math.max(n / all, 0.06));
  const whole = widths.reduce((a, b) => a + b, 0);
  const picture = svg('svg', { class: 'share', 'aria-hidden': 'true' });
  let at = 0;
  some.forEach(([status], i) => {
    const width = (widths[i] / whole) * 100;
    const part = svg('rect', { x: `${at}%`, width: `${width}%`, height: '100%', class: status });
    if (status === 'unserved') {
      // stripes, so that no worker is not read as an empty track
      const stripes = svg('pattern', { id: 'stripes', width: 7, height: 7, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' });
      stripes.append(svg('rect', { width: 7, height: 7, class: 'ground' }), svg('rect', { width: 3, height: 7, class: 'stripe' }));
      picture.append(stripes);
      part.setAttribute('fill', 'url(#stripes)');
    }
    picture.append(part);
    at += width;
  });
  return picture;
}

function ended(list) {
  const sum = (s) => list.reduce((n, e) => n + (e.status === s ? e.runs : 0), 0);
  const minutes = [...new Set(list.map((e) => e.minute))].reverse();
  const count = (m, s) => list.find((e) => e.minute === m && e.status === s)?.runs || 0;
  const results = (some) => h('ul', { class: 'results' }, RESULTS.filter((s) => Boolean(sum(s)) === some)
    .map((s) => h('li', {}, h('a', {
      href: '#/runs?' + new URLSearchParams({ status: s }), 'data-key': `${s} runs`, 'aria-label': `${sum(s)} ${s} runs`,
    }, h('span', { class: 'badge ' + s }, icon(s)), some && h('b', {}, String(sum(s))), ' ', s))));
  return h('section', { class: 'ended' }, h('h2', {}, 'Ended in the last hour'),
    h('div', { class: 'top' }, h('p', { class: 'num' }, String(RESULTS.reduce((n, s) => n + sum(s), 0))),
      share(RESULTS.map((s) => [s, sum(s)]))),
    results(true),
    h('details', { 'data-key': 'minutes' }, h('summary', {}, 'Details'),
      panel('Ended per minute', {},
        h('p', { class: 'muted' }, 'The result links open all runs with that result, of any age.'),
        results(false),
        minutes.length > 0 && table(['Minute', ...RESULTS], minutes.map((m) => [new Date(m).toLocaleTimeString(), ...RESULTS.map((s) => String(count(m, s)))])))));
}

export function overviewPage() {
  const here = alive();
  const box = h('div', { class: 'overview' }, loading());
  main.replaceChildren(heading('Overview', { class: 'vh' }), box);
  const resized = new ResizeObserver(() => (here() ? fit(box) : resized.disconnect()));
  resized.observe(box);
  box.addEventListener('toggle', () => fit(box), true);
  box.addEventListener('scroll', () => follow(box), true);
  void document.fonts.ready.then(() => fit(box));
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
      refreshLive(box, now);
      fit(box);
    }),
  };
}
