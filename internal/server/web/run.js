// One run: summary, open waits, children, signals, actions and timeline.

import { api, canWrite, newKey, rounded, runPath } from './api.js';
import {
  act, alive, badge, h, heading, jsonText, loading, main, payload, runHash, runLink, say, serial, sync, when,
} from './dom.js';
import { timelineView } from './timeline-view.js';

// What can be done to a run, here and in bulk.
export const ACTIONS = {
  retry: { label: 'Retry', can: (r) => r.status === 'dead' || r.status === 'blocked' },
  cancel: { label: 'Cancel', can: (r) => ['queued', 'running', 'waiting'].includes(r.status) },
  dismiss: { label: 'Dismiss', can: (r) => r.status === 'dead' && !r.dismissed_at },
};

export function askDeadline() {
  const minutes = Number(prompt('The deadline has passed. New deadline in minutes from now:'));
  const ms = Math.round(minutes * 60000);
  return ms > 0 && Number.isFinite(ms) ? ms : 0;
}

const post = (id, what, body = '{}') => api(runPath(id, '/' + what), 'POST', body);

async function retry(id) {
  try {
    await post(id, 'retry');
  } catch (err) {
    if (err.code !== 'deadline_passed') throw err;
    const ms = askDeadline();
    if (ms) await post(id, 'retry', JSON.stringify({ deadline_ms: ms }));
  }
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
  const actions = h('div', { class: 'row' });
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
  const forkForm = h('form', {
    hidden: true,
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || from, async () => {
        const text = jsonText(input);
        const fork = await post(id, 'fork', `{"from_seq":${Number(from.value)}${text && `,"input":${text}`}}`);
        if (here()) location.hash = runHash(fork.id);
      });
    },
  }, h('h2', {}, 'Fork'),
  h('p', { class: 'muted' }, 'A new run that keeps the results before this step and runs the rest again.'),
  h('div', { class: 'row' }, h('label', {}, 'From step', from)),
  h('label', {}, 'New input (JSON, empty keeps the input)', input),
  h('p', {}, h('button', {}, 'Fork run')));
  const forkFrom = (seq) => { from.value = seq; from.focus(); forkForm.scrollIntoView(); };
  const draw = timelineView(id, steps, forkFrom);

  let againKey = '';
  async function startAgain() {
    if (rounded.has(run)) {
      throw new Error('This input has a number this browser cannot keep exactly. Start the run with another client.');
    }
    if (!confirm(`Start a new run of ${run.workflow} on queue ${run.queue} with the same input?`)) return;
    againKey ||= newKey();
    const next = await api('/v1/runs', 'POST', JSON.stringify({
      workflow: run.workflow, queue: run.queue, input: run.input, priority: run.priority,
      concurrency_key: run.concurrency_key, max_crashes: run.max_crashes, idempotency_key: againKey,
    }));
    if (here()) location.hash = runHash(next.id);
  }

  const button = (text, request) => () => h('button', {
    type: 'button', 'data-key': text, onclick: (e) => act(e.target, request),
  }, text);

  function drawActions() {
    const has = (what) => ACTIONS[what].can(run);
    const forceable = ['queued', 'waiting', 'blocked'].includes(run.status);
    sync(actions, [
      has('retry') && ['retry', '', button('Retry', () => retry(id))],
      has('cancel') && ['cancel', '', button('Cancel', async () => {
        if (confirm(`Cancel run ${id}? Completed steps with compensations are undone.`)) await post(id, 'cancel');
      })],
      forceable && ['force', '', button('Force cancel', async () => {
        if (confirm(`Force cancel run ${id}? It ends at once and NO compensation runs.`)) await post(id, 'cancel', '{"force":true}');
      })],
      has('dismiss') && ['dismiss', '', button('Dismiss', async () => {
        if (confirm(`Dismiss run ${id}? It leaves Needs action and is pruned after the retention time.`)) await post(id, 'dismiss');
      })],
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
    if (!list) summary.replaceChildren(list = h('dl', {}));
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
      actions.replaceChildren();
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
    const ended = ['succeeded', 'dead', 'cancelled', 'continued'].includes(run.status);
    if (canWrite()) {
      drawActions();
      signalForm.hidden = ended && run.status !== 'continued'; // signals follow the chain
      forkForm.hidden = false;
    }
    const waiting = run.waiting_for || [];
    waitingText.textContent = waiting.length ? `The run waits for: ${waiting.join(', ')}` : 'The run waits for no signal now.';
    sync(names, waiting.map((n) => [n, '', () => h('option', { value: n })]));

    const items = draw(run, events, canWrite());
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

  main.replaceChildren(heading('Run'), summary, actions, signalForm, data, waits.section, children.section, sent.section,
    forkForm, h('h2', {}, 'Timeline'), steps);
  return { refresh: serial(load) };
}
