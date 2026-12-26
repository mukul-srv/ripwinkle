// One run: summary, open waits, children, signals, actions and timeline.

import { api, canWrite, newKey, rounded, runPath } from './api.js';
import {
  act, alive, ask, badge, h, heading, icon, jsonText, live, loading, main, panel, payload, refreshLive, route, runHash, runLink, say, serial,
  sync, when,
} from './dom.js';
import { legend, timelineView } from './timeline-view.js';
import { length } from './timeline.js';

// What can be done to a run, here and in bulk.
export const ACTIONS = {
  retry: { label: 'Retry', can: (r) => r.status === 'dead' || r.status === 'blocked' },
  cancel: { label: 'Cancel', can: (r) => ['queued', 'running', 'waiting'].includes(r.status) },
  dismiss: { label: 'Dismiss', can: (r) => r.status === 'dead' && !r.dismissed_at },
};

export async function askDeadline() {
  const field = h('input', { type: 'number', min: '1', step: 'any', required: true });
  const minutes = Number(await ask('The deadline has passed. New deadline in minutes from now:', 'Retry', field));
  const ms = Math.round(minutes * 60000);
  return ms > 0 && Number.isFinite(ms) ? ms : 0;
}

const post = (id, what, body = '{}') => api(runPath(id, '/' + what), 'POST', body);

async function retry(id) {
  try {
    await post(id, 'retry');
  } catch (err) {
    if (err.code !== 'deadline_passed') throw err;
    const ms = await askDeadline();
    if (!ms) return false;
    await post(id, 'retry', JSON.stringify({ deadline_ms: ms }));
  }
}

const TITLES = {
  queued: 'is queued', running: 'is running', waiting: 'is waiting', blocked: 'is blocked',
  succeeded: 'succeeded', dead: 'died', cancelled: 'was cancelled', continued: 'continued',
};

// undone tells that the server refuses a retry as compensated: the run is dead,
// an unwind started, and it did not die by crashes (its last crash is under its
// epoch). A blocked run, or one that crashed, resumes its unwind instead.
const undone = (run, events) => run.status === 'dead' && run.unwind_at != null &&
  !events.some((e) => e.type === 'run_crashed' && e.epoch === run.epoch);

// forkPoint is where a fork of such a run starts: the earliest step that failed
// or has a compensation, and unwind_at at the latest.
const forkPoint = (run, rows) => Math.min(run.unwind_at, ...rows.filter((r) => r.seq != null && !r.undo && !r.superseded &&
  (r.state === 'failed' || r.events.some((e) => e.data?.undo === true))).map((r) => r.seq));

// reason is the one sentence under the name of the run, where there is something to explain.
function reason(run, rows) {
  const failed = rows.findLast((r) => r.seq != null && !r.undo && !r.superseded && r.state === 'failed');
  if (run.error) {
    const back = rows.filter((r) => r.undoneBy?.length && !r.superseded).length;
    return [h('strong', {}, `${failed ? failed.name + ' failed: ' : ''}${run.error.message || run.error.code}.`),
      back > 0 && ` ${back} ${back === 1 ? 'step was' : 'steps were'} compensated, last one first.`];
  }
  if (run.status === 'waiting' && run.waiting_for?.length) return `Waits for the signal ${run.waiting_for.join(', ')}.`;
  return '';
}

const took = (run) => length((run.finished_at ? Date.parse(run.finished_at) : Date.now()) - Date.parse(run.created_at));

// figures are the few numbers of a run that are read first.
function figures(run, rows) {
  const steps = rows.filter((r) => r.seq != null && !r.undo && !r.superseded).length;
  return [
    [live('took', took(run)), run.finished_at ? 'total' : 'so far'],
    [String(steps), steps === 1 ? 'step' : 'steps'],
    run.crashes > 0 && [String(run.crashes), run.crashes === 1 ? 'crash' : 'crashes'],
    [run.queue, 'queue'],
  ].filter(Boolean).map(([value, label]) => h('li', {}, h('b', { class: 'num' }, value), ' ', h('span', {}, label)));
}

// openWait describes a position of an unfinished run that has no result yet.
function openWait(item) {
  const [first] = item.events;
  const last = item.events[item.events.length - 1];
  const data = first.data || {};
  if (first.type === 'sleep_started') return `Sleep until ${when(data.wake_at)}`;
  if (first.type === 'signal_waiting') return `Signal "${first.name}"` + (data.timeout_at ? `, until ${when(data.timeout_at)}` : '');
  if (first.type === 'child_started') return ['Child run ', runLink(data.child_run_id)];
  if (last.data?.retry_at) return `Step ${first.name}, next attempt ${when(last.data.retry_at)}`;
  return `Step ${first.name || first.type}`;
}

export function runPage(id) {
  const here = alive();
  const events = [];
  const signals = [];
  let pages = 1; // of signals
  let run = null;

  const block = (title) => {
    const box = h('div', {});
    const section = h('section', { hidden: true }, h('h2', {}, title), box);
    return { box, section };
  };
  const summary = h('div', {}, loading());
  const actions = h('div', { class: 'buttons' });
  const title = heading('Run');
  const why = h('p', { class: 'why' });
  const noRetry = h('p', { hidden: true }, 'No retry: this run started to undo its steps. Fork it instead.');
  const acts = h('div', { class: 'acts', hidden: true }, actions, noRetry);
  const carried = route.tone === null ? '' : ` morph ${route.tone}`;
  route.tone = null;
  const stats = h('ul', { class: 'stats' });
  const head = h('section', { class: 'tk head filled' + carried }, h('div', {}, title, why, stats), acts);
  let rows = [];
  const data = h('div', {});
  const waits = block('Open waits');
  const children = block('Children');
  const sent = block('Signals');
  const steps = h('div', {});

  // Send signal: one key per opened form, kept after a failure, so that trying
  // again cannot deliver twice.
  let key = '';
  const names = h('datalist', { id: 'signal-names' });
  const name = h('input', { list: 'signal-names', required: true, autocomplete: 'off' });
  const signalData = h('textarea', { spellcheck: 'false' });
  const waitingText = h('p', { class: 'muted' });
  const signalForm = h('details', {
    class: 'send',
    hidden: true,
    ontoggle: (e) => {
      if (!e.target.open) { key = ''; return; }
      key ||= newKey();
      if (!name.value && run.waiting_for?.length) name.value = run.waiting_for[0];
    },
  }, h('summary', {}, 'Send signal'), h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || name, async () => {
        const text = jsonText(signalData);
        await post(id, 'signals', `{"name":${JSON.stringify(name.value)},"idempotency_key":"${key}"${text && `,"payload":${text}`}}`);
        e.target.reset();
        signalForm.open = false;
        key = '';
        if (here()) say(`Signal sent.`);
      });
    },
  }, waitingText, h('label', {}, 'Signal name', name, names), h('label', {}, 'Payload (JSON, empty is null)', signalData),
  h('p', {}, h('button', {}, 'Send'))));

  const from = h('input', { type: 'number', min: '0', step: '1', value: '0', required: true });
  const input = h('textarea', { spellcheck: 'false' });
  const forkFields = h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || from, async () => {
        const text = jsonText(input);
        const fork = await post(id, 'fork', `{"from_seq":${Number(from.value)}${text && `,"input":${text}`}}`);
        if (here()) location.hash = runHash(fork.id);
      });
    },
  }, h('p', { class: 'muted' }, 'A new run that keeps the results before this step and runs the rest again.'),
  h('div', { class: 'row' }, h('label', {}, 'From step', from)),
  h('label', {}, 'New input (JSON, empty keeps the input)', input),
  h('p', {}, h('button', {}, 'Fork run')));
  const forkForm = h('details', { class: 'fork', hidden: true }, h('summary', {}, 'Fork'), forkFields);
  const forkFrom = (seq) => {
    from.value = seq;
    forkForm.open = true;
    from.focus();
    forkForm.scrollIntoView({ block: 'nearest' });
  };
  const picture = h('div', {});
  const draw = timelineView(id, picture, steps, forkFrom);
  const kinds = legend();

  let againKey = '';
  async function startAgain() {
    if (rounded.has(run)) {
      throw new Error('This input has a number this browser cannot keep exactly. Start the run with another client.');
    }
    if (!(await ask(`Start a new run of ${run.workflow} on queue ${run.queue} with the same input?`, 'Start run'))) return false;
    againKey ||= newKey();
    const next = await api('/v1/runs', 'POST', JSON.stringify({
      workflow: run.workflow, queue: run.queue, input: run.input, priority: run.priority,
      concurrency_key: run.concurrency_key, max_crashes: run.max_crashes, idempotency_key: againKey,
    }));
    if (here()) location.hash = runHash(next.id);
  }

  const button = (text, request, main_) => () => h('button', {
    type: 'button', class: main_ && 'main', 'data-key': text, onclick: (e) => act(e.target, request),
  }, text);

  function drawActions() {
    const has = (what) => ACTIONS[what].can(run);
    const forceable = ['queued', 'waiting', 'blocked'].includes(run.status);
    const lost = undone(run, events);
    const at = lost ? forkPoint(run, rows) : 0;
    noRetry.hidden = !lost;
    sync(actions, [
      lost && ['fork', String(at), () => h('button', {
        type: 'button', class: 'main', 'data-key': 'fork head', onclick: () => forkFrom(at),
      }, `Fork from step ${at}`)],
      has('retry') && !lost && ['retry', '', button('Retry', () => retry(id), true)],
      has('cancel') && ['cancel', '', button('Cancel', async () =>
        await ask(`Cancel run ${id}? Completed steps with compensations are undone.`, 'Cancel run') && post(id, 'cancel'))],
      forceable && ['force', '', button('Force cancel', async () =>
        await ask(`Force cancel run ${id}? It ends at once and NO compensation runs.`, 'Force cancel') && post(id, 'cancel', '{"force":true}'))],
      has('dismiss') && ['dismiss', '', button('Dismiss', async () =>
        await ask(`Dismiss run ${id}? It leaves Needs action and is pruned after the retention time.`, 'Dismiss') && post(id, 'dismiss'))],
      ['again', '', button('Start again with the same input', startAgain)],
    ]);
  }

  function drawSummary() {
    const rows = [['Status', run.status, () => badge(run.status)], ['ID', run.id], ['Workflow', run.workflow], ['Queue', run.queue],
      ['Created', when(run.created_at)], ['Finished', when(run.finished_at)], ['Wakes', when(run.status === 'waiting' && run.run_at)],
      ['Deadline', when(run.deadline_at)], ['Dismissed', when(run.dismissed_at)], ['Cancel requested', run.cancel_reason],
      ['Worker', run.worker_id], ['Crashes', `${run.crashes} of ${run.max_crashes}`], ['Priority', String(run.priority)],
      ['Concurrency key', run.concurrency_key], ['Idempotency key', run.idempotency_key],
      ['History', `${run.history_len} events, ${run.history_bytes} bytes` +
        (run.near_history_limit ? ' (near the limit)' : '') + (run.history_pruned ? ' (pruned)' : '')],
      ['Parent', run.parent_id, () => runLink(run.parent_id)]];
    let list = summary.querySelector('dl');
    if (!list) summary.replaceChildren(h('details', { 'data-key': 'all details' }, h('summary', {}, 'Details'), list = h('dl', {})));
    sync(list, rows.filter(([, v]) => v).map(([k, v, make]) => [k, String(v), () => h('div', {}, h('dt', {}, k), h('dd', {}, make ? make() : v))]));
    const value = (label, v) => [label, JSON.stringify(v), () => payload(label, label, v)];
    sync(data, [value('Input', run.input), run.output !== undefined && value('Output', run.output), run.error && value('Error', run.error)]);
  }

  // shortcut: all signal pages loaded so far are fetched on each refresh; keep the read ones if runs get many large signals
  async function loadSignals() {
    const list = [];
    let after = 0;
    let more = false;
    for (let i = 0; i < pages; i++) {
      const page = (await api(runPath(id, `/signals?limit=20&after=${after}`))).signals;
      list.push(...page);
      more = page.length === 20;
      if (!more) break;
      after = page[page.length - 1].id;
    }
    return { list, more };
  }

  async function load() {
    let next;
    try {
      next = await api(runPath(id));
    } catch (err) {
      if (err.status !== 404 || !here()) throw err;
      summary.replaceChildren(h('p', {}, 'No run with this ID. It may have been pruned. ', h('a', { href: '#/runs' }, 'See all runs.')));
      acts.hidden = true;
      main.replaceChildren(head, h('div', { class: 'sheet' }, summary));
      return;
    }
    const after = events.length ? events[events.length - 1].id : 0;
    const [more, kids, mail] = await Promise.all([
      api(runPath(id, `/events?view=summary&after=${after}`)),
      api('/v1/runs?' + new URLSearchParams({ parent: id, view: 'summary', limit: 100 })),
      loadSignals(),
    ]);
    if (!here()) return;
    run = next;
    events.push(...more.events);
    drawSummary();
    const items = draw(run, events, canWrite());
    rows = items;
    kinds.hidden = !picture.querySelector('.chart');
    // only the kinds that are drawn
    for (const el of kinds.children) el.hidden = !picture.querySelector('.bar.' + el.dataset.kind);
    head.className = `tk head filled ${run.status}`;
    const name = `${run.workflow} ${TITLES[run.status] || run.status}`;
    if (title.dataset.name !== name) title.replaceChildren(icon(run.status), h('span', { class: 'vh' }, 'Run: '), name);
    title.dataset.name = name;
    sync(why, [['why', JSON.stringify([run.status, run.error, run.worker_id, run.waiting_for, events.length]),
      () => h('span', {}, reason(run, items))]]);
    sync(stats, figures(run, items).map((li, i) => [String(i), li.textContent.replace(/^.* (total|so far)$/, '$1'), () => li]));
    refreshLive(stats, new Map([['took', took(run)]]));
    const ended = ['succeeded', 'dead', 'cancelled', 'continued'].includes(run.status);
    if (canWrite()) {
      acts.hidden = false;
      drawActions();
      signalForm.hidden = ended && run.status !== 'continued'; // signals follow the chain
      forkForm.hidden = false;
    }
    const waiting = run.waiting_for || [];
    waitingText.textContent = waiting.length ? `The run waits for: ${waiting.join(', ')}` : 'The run waits for no signal now.';
    sync(names, waiting.map((n) => [n, '', () => h('option', { value: n })]));

    const open = ended ? [] : items.filter((i) => i.seq != null && !i.superseded && i.state === 'pending');
    waits.section.hidden = !open.length;
    sync(waits.box, open.map((i) => [String(i.events[0].id), String(i.events.length), () => h('p', {}, openWait(i))]));

    children.section.hidden = !kids.runs.length;
    sync(children.box, [
      ...kids.runs.map((r) => [r.id, r.status, () => h('p', {}, badge(r.status), ' ', r.workflow, ' ', runLink(r.id))]),
      kids.next_cursor && ['all', '', () => h('p', {}, h('a', { href: '#/runs?' + new URLSearchParams({ parent: id }) }, 'All children'))],
    ]);

    sent.section.hidden = !mail.list.length;
    sync(sent.box, [
      ...mail.list.map((s) => [String(s.id), s.consumed_at || '', () => h('div', {},
        h('div', {}, h('strong', {}, s.name), ' ', badge(s.consumed_at ? 'read' : 'unread'),
          h('span', { class: 'muted' }, ` sent ${when(s.created_at)}`)),
        payload('signal ' + s.id, `Payload of ${s.name}`, s.payload))]),
      mail.more && ['more', '', () => h('button', {
        type: 'button', 'data-key': 'more signals', onclick: (e) => { pages++; void act(e.target, () => {}); },
      }, 'Load more signals')],
    ]);
  }

  main.replaceChildren(head, h('div', { class: 'split' },
    h('div', {},
      h('section', { class: 'timeline' }, h('h2', {}, 'Timeline'), panel('Timeline', {}, picture), kinds),
      panel('Run details', { class: 'facts' }, summary, data, children.section, sent.section)),
    h('div', {}, panel('Steps', { class: 'steps', 'data-rows': '.card, .send, .fork' }, signalForm, waits.section, h('h2', {}, 'Steps'), steps, forkForm),
      h('p', { class: 'more' }))));
  return { refresh: serial(load) };
}
