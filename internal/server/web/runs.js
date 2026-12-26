// The list of runs: saved views, filters kept in the address, pages, opening by
// ID, starting a run and bulk actions.

import { api, canWrite, newKey, runPath } from './api.js';
import {
  act, alive, app, ask, badge, command, duration, errorText, h, heading, jsonText, loading, main, panel, route, runHash, runLink, say,
  serial, startCommand, when,
} from './dom.js';
import { ACTIONS, askDeadline } from './run.js';
import { table } from './table.js';

// of one bulk action (the number of requests at a time, the most runs taken)
const AT_A_TIME = 8;
const MAX_BULK = 10000;

const STATUSES = ['queued', 'running', 'waiting', 'succeeded', 'dead', 'cancelled', 'blocked', 'continued'];
const VIEWS = {
  all: { label: 'All', query: {} },
  action: { label: 'Needs action', query: { status: 'dead,blocked', dismissed: 'false' } },
  waiting: { label: 'Waiting for a signal', query: { waiting_for: '*' } },
};
// filter name, label, input type
const MORE = [['worker', 'Worker'], ['parent', 'Parent run'], ['concurrency_key', 'Concurrency key'],
  ['idempotency_key', 'Idempotency key'], ['waiting_for', 'Waiting for signal (* is any)'],
  ['created_after', 'Created after', 'datetime-local'], ['created_before', 'Created before', 'datetime-local']];
const FILTERS = ['status', 'workflow', 'queue', 'dismissed', ...MORE.map(([name]) => name)];

const local = (iso) => {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? '' : new Date(d - d.getTimezoneOffset() * 60000).toISOString().slice(0, 19);
};

function words(filter) {
  const parts = Object.entries(filter).map(([name, value]) => {
    if (name === 'status') return 'status ' + value.replaceAll(',', ' or ');
    if (name === 'dismissed') return value === 'true' ? 'dismissed' : 'not dismissed';
    if (name === 'waiting_for' && value === '*') return 'waiting for any signal';
    return `${name.replaceAll('_', ' ')} ${value}`;
  });
  return parts.length ? parts.join(', ') : 'no filter';
}

function startForm() {
  let key = '';
  const here = alive();
  const workflow = h('input', { required: true });
  const queue = h('input', { placeholder: 'default' });
  const input = h('textarea', { spellcheck: 'false' });
  const box = h('details', {
    ontoggle: (e) => { key = e.target.open ? key || newKey() : ''; },
  }, h('summary', {}, 'Start run'), h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || workflow, async () => {
        const text = jsonText(input);
        const body = JSON.stringify({ workflow: workflow.value, queue: queue.value || undefined, idempotency_key: key });
        const run = await api('/v1/runs', 'POST', text ? `${body.slice(0, -1)},"input":${text}}` : body);
        if (here()) location.hash = runHash(run.id);
      });
    },
  }, h('div', { class: 'row' }, h('label', {}, 'Workflow', workflow), h('label', {}, 'Queue', queue)),
  h('label', {}, 'Input (JSON, empty is null)', input), h('p', {}, h('button', {}, 'Start'))));
  return box;
}

export function runsPage(params, forced) {
  const here = alive();
  const view = VIEWS[forced || params.get('view')] ? forced || params.get('view') : 'all';
  const cursors = params.getAll('cursor');
  const chosen = {};
  for (const name of FILTERS) if (params.get(name)) chosen[name] = params.get(name);
  const filter = { ...chosen, ...VIEWS[view].query };
  if (view === 'action' && ['dead', 'blocked'].includes(chosen.status)) filter.status = chosen.status;
  if (view === 'waiting' && chosen.waiting_for) filter.waiting_for = chosen.waiting_for;
  const address = (values, stack = []) => {
    const query = new URLSearchParams(values);
    if (view !== 'all') query.set('view', view);
    for (const c of stack) query.append('cursor', c);
    return '#/runs' + (query.size ? '?' + query : '');
  };
  const go = (next) => { if (location.hash === next) void app.show(); else location.hash = next; };

  // filters
  const field = (name, label, type = 'text') => h('label', {}, label, h('input', {
    name, type, step: type === 'datetime-local' ? '1' : false,
    value: type === 'datetime-local' && chosen[name] ? local(chosen[name]) : chosen[name],
  }));
  const select = (name, label, options) => h('label', {}, label, h('select', { name },
    options.map(([value, text]) => h('option', { value, selected: (chosen[name] || '') === value }, text))));
  const statuses = view === 'action' ? ['dead', 'blocked'] : [...STATUSES];
  if (chosen.status && !statuses.includes(chosen.status)) statuses.push(chosen.status); // a comma list from a link
  const form = h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      const values = [...new FormData(form)].filter(([, v]) => v).map(([k, v]) =>
        (k.startsWith('created_') ? [k, new Date(v).toISOString()] : [k, v]));
      go(address(values));
    },
  }, h('div', { class: 'row' },
    view !== 'waiting' && select('status', 'Status', [['', 'any'], ...statuses.map((s) => [s, s])]),
    field('workflow', 'Workflow'), field('queue', 'Queue'), h('button', {}, 'Filter'),
    Object.keys(chosen).length > 0 && h('a', { href: address({}) }, 'Clear filters')),
  h('details', { open: Object.keys(chosen).some((n) => !['status', 'workflow', 'queue'].includes(n)) },
    h('summary', {}, 'More filters'),
    h('div', { class: 'row' }, MORE.map(([name, label, type]) => field(name, label, type)),
      view !== 'action' && select('dismissed', 'Dismissed', [['', 'any'], ['true', 'yes'], ['false', 'no']]))));

  const runID = h('input', { required: true, autocomplete: 'off' });
  const open = h('form', {
    class: 'row',
    onsubmit: (e) => { e.preventDefault(); location.hash = runHash(runID.value.trim()); },
  }, h('label', {}, 'Run ID', runID), h('button', {}, 'Open'));

  // rows and selection
  const selected = new Map(); // id to run
  let everything = false; // all that match the filter, also on other pages
  let next = '';
  let loaded = false;
  let shownIDs = [];

  const count = h('span', { role: 'status' });
  const bulkButtons = Object.entries(ACTIONS).map(([what, a]) => h('button', { type: 'button', onclick: () => bulk(what) }, a.label));
  const all = h('input', {
    type: 'checkbox',
    onchange: () => {
      everything = false;
      selected.clear();
      if (all.checked) for (const run of rows) selected.set(run.id, run);
      list.update(rows);
      drawSelection();
    },
  });
  const matching = h('button', {
    type: 'button', onclick: () => { everything = true; drawSelection(); bulkButtons[0].focus(); },
  }, 'Select all matching');
  const bar = h('div', { class: 'row bulk', hidden: true },
    h('label', { class: 'check' }, h('span', { class: 'tick' }, all), 'Select page'), matching, count, h('div', { class: 'row' }, bulkButtons));
  const result = h('div', { class: 'stack' });
  let rows = [];

  function drawSelection() {
    all.checked = rows.length > 0 && rows.every((r) => selected.has(r.id));
    if (!all.checked) everything = false;
    count.textContent = everything ? 'All matching runs selected' : `${selected.size} selected`;
    matching.hidden = everything || !all.checked || (!next && !cursors.length);
    for (const b of bulkButtons) b.disabled = route.job || !selected.size;
  }

  const detail = (r) => errorText(r.error_preview) || (r.waiting_for && `waits for ${r.waiting_for.join(', ')}`);
  // the whole ID and the times are on the page of the run
  const short = (r) => h('a', {
    class: 'id', href: runHash(r.id), 'data-key': 'run ' + r.id, 'aria-label': `${r.id.slice(-8)}, full ID ${r.id}`, title: r.id,
  }, r.id.slice(-8));
  const list = table([
    ['State', (r) => [badge(r.status), r.dismissed_at && h('span', { class: 'muted' }, ' dismissed')]],
    ['Workflow', (r) => r.workflow],
    ['Queue', (r) => r.queue],
    ['Run', (r) => [short(r), detail(r) && h('span', { class: 'why', title: detail(r) }, detail(r))]],
    ['Created', (r) => h('span', { title: when(r.created_at) }, `${duration(Date.now() - Date.parse(r.created_at))} ago`), true],
  ], canWrite() ? { selected, onSelect: () => { everything = false; drawSelection(); } } : {});

  const newer = h('button', { type: 'button', onclick: () => go(address(chosen, cursors.slice(0, -1))) }, 'Newer');
  const older = h('button', { type: 'button', onclick: () => go(address(chosen, [...cursors, next])) }, 'Older');
  const note = h('div', {}, loading());
  const paging = h('div', { class: 'row' }, newer, older,
    cursors.length > 0 && h('span', { class: 'muted' }, 'An older page: it does not refresh by itself.'));
  list.el.hidden = older.hidden = true;
  newer.hidden = !cursors.length;

  const query = (cursor, limit) => '/v1/runs?' + new URLSearchParams({ ...filter, view: 'summary', limit, ...(cursor && { cursor }) });

  function empty() {
    if (cursors.length) return h('p', {}, 'No older runs.');
    if (Object.keys(chosen).length) return h('p', {}, 'No runs match. ', h('a', { href: address({}) }, 'Clear the filters.'));
    if (view === 'action') return h('p', {}, 'Nothing needs action.');
    if (view === 'waiting') return h('p', {}, 'No run waits for a signal.');
    return h('div', {}, h('p', {}, 'No runs yet. Start a worker, then start a run here or with:'), command(startCommand()));
  }

  const refresh = serial(async (force) => {
    if (cursors.length && loaded && !force) return;
    const data = await api(query(cursors[cursors.length - 1], 50));
    if (!here()) return;
    loaded = true;
    rows = data.runs;
    next = data.next_cursor;
    for (const id of selected.keys()) if (!rows.some((r) => r.id === id)) selected.delete(id);
    for (const r of rows) if (selected.has(r.id)) selected.set(r.id, r);
    const ids = rows.map((r) => r.id).join();
    if (ids !== shownIDs || !rows.length) note.replaceChildren(...(rows.length ? [] : [empty()]));
    shownIDs = ids;
    list.update(rows);
    list.el.hidden = !rows.length;
    bar.hidden = !canWrite() || !rows.length;
    older.hidden = !next;
    drawSelection();
  });

  async function bulk(what) {
    const { label, can } = ACTIONS[what];
    const whole = everything;
    let runs = [...selected.values()];
    let done = 0;
    let skipped = 0;
    const failures = [];
    let deadline = null; // asked for once
    let at = 0;
    let stop = false;
    let fatal = null; // ends the job: the server is away or refuses
    let cut = false; // more match than are taken
    route.job = true;
    drawSelection();
    say('');
    const progress = h('p', { role: 'status' });
    const stopButton = h('button', {
      type: 'button',
      onclick: () => { stop = true; stopButton.disabled = true; stopButton.textContent = 'Stopping'; },
    }, 'Stop');
    result.replaceChildren(progress, stopButton);
    const tally = () => `${done} done, ${skipped} skipped, ${failures.length} failed`;

    async function handle(run) {
      const send = (body = '{}') => api(runPath(run.id, '/' + what), 'POST', body);
      try {
        try {
          await send();
        } catch (err) {
          if (err.code !== 'deadline_passed') throw err;
          if (stop || fatal || !here()) return;
          deadline ??= askDeadline(); // the promise is kept: the runs in flight cannot ask again
          const ms = await deadline;
          if (stop || fatal || !here()) return;
          if (!ms) throw err;
          await send(JSON.stringify({ deadline_ms: ms }));
        }
        done++;
      } catch (err) {
        if (err.away || [401, 403, 503].includes(err.status)) throw err;
        // a run whose state changed meanwhile is skipped, not an error
        // null: the run was pruned meanwhile
        const now = err.code === 'invalid_state'
          ? await api(runPath(run.id)).catch((e) => { if (e.code !== 'not_found') throw e; return null; })
          : undefined;
        if (err.code === 'not_found' || now === null || (now && !can(now))) skipped++;
        else failures.push([run.id, err.message]);
      }
    }

    try {
      if (whole) {
        runs = [];
        let cursor = '';
        do {
          progress.textContent = `Collecting runs: ${runs.length}`;
          const page = await api(query(cursor, 500));
          if (!here()) return;
          runs.push(...page.runs);
          cursor = page.next_cursor;
        } while (cursor && runs.length < MAX_BULK && !stop);
        if (stop) {
          show(`${label} stopped while collecting: nothing was changed.`);
          return;
        }
        cut = !!cursor || runs.length > MAX_BULK;
        runs = runs.slice(0, MAX_BULK);
      }
      const todo = runs.filter((r) => can(r));
      const unfit = runs.length - todo.length;
      skipped = unfit;
      let text = `${label} ${todo.length} ${todo.length === 1 ? 'run' : 'runs'}` +
        (whole ? `: all that match ${words(filter)}` : ` selected from the list with ${words(filter)}`) + '.';
      if (cut) text += ` More than ${MAX_BULK} match: only the first ${MAX_BULK} are taken.`;
      if (skipped) text += ` ${skipped} more cannot be handled this way and are skipped.`;
      if (what === 'retry' && todo.length > 1) {
        const limited = new Set((await api('/v1/queues')).queues
          .filter((q) => q.max_running != null || q.starts_per_second != null).map((q) => q.name));
        if (!here()) return;
        const free = [...new Set(todo.map((r) => r.queue))].filter((q) => !limited.has(q));
        if (free.length) text += ` No limit on queue ${free.join(', ')}: they can all start at once.`;
      }
      const agreed = todo.length > 0 && await ask(text, label + ' runs');
      if (!here()) return;
      if (!agreed) {
        result.replaceChildren(...(todo.length ? [] : [h('p', {}, `${label}: none of these runs can be handled this way.`)]));
        return;
      }
      stopButton.focus();
      const worker = async () => {
        while (!stop && !fatal && at < todo.length && here()) { // NOSONAR: the Stop button sets stop during the await
          try {
            await handle(todo[at++]);
          } catch (err) {
            fatal ||= err;
          }
          progress.textContent = `${label}: ${done + failures.length + skipped - unfit} of ${todo.length}`;
        }
      };
      progress.textContent = `${label}: 0 of ${todo.length}`;
      await Promise.all(Array.from({ length: AT_A_TIME }, worker));
      if (!here()) return;
      if (fatal) throw fatal;
      selected.clear();
      everything = false;
      const left = runs.length - done - skipped - failures.length;
      show(stop && left ? `${label} stopped: ${tally()}, ${left} not done.` : `${label} finished: ${tally()}.`);
    } catch (err) {
      const stopped = `${label} stopped: ${tally()}, ${Math.max(runs.length - done - skipped - failures.length, 0)} not done.`;
      if (err.status === 401) return app.login(`The token was not accepted. ${stopped}`);
      if (here()) show(`${stopped} ${err.message}`);
    } finally {
      if (here()) {
        route.job = false;
        list.update(rows);
        drawSelection();
        // the buttons were off while the dialog was open, so it could not give the focus back
        const restore = () => {
          if (!here() || document.activeElement !== document.body) return;
          const button = bulkButtons[Object.keys(ACTIONS).indexOf(what)];
          // the selected runs can have left the list: the button is off, or the bar is gone
          (bar.hidden ? main.querySelector('h1') : button.disabled ? all : button).focus();
        };
        restore();
        void app.refresh(true).then(restore);
      }
    }
    function show(line) {
      const title = h('p', { tabindex: '-1' }, line);
      result.replaceChildren(title, h('ul', {}, failures.map(([id, message]) => h('li', {}, runLink(id), ' ', message))));
      title.focus();
    }
  }

  const tabs = h('nav', { 'aria-label': 'Saved views', class: 'tabs' }, Object.entries(VIEWS).map(([name, v]) => h('a', {
    href: '#/runs' + (name === 'all' ? '' : '?view=' + name), 'aria-current': name === view && 'page',
  }, v.label)));
  const search = h('details', { class: 'search', open: Object.keys(chosen).length > 0 },
    h('summary', {}, 'Search'), h('div', { class: 'filters' }, form, open));
  main.replaceChildren(h('div', { class: 'pagehead' }, heading('Runs'), tabs, search, canWrite() ? startForm() : ''),
    bar, result, panel('Runs', { class: 'tablebox', 'data-rows': 'tbody tr' }, note, list.el), h('p', { class: 'more' }), paging);
  return { refresh };
}
