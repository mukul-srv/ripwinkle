// The schedules: create, edit, pause, run now and delete. A PUT replaces the
// whole schedule, so each change starts from what the server has now.

import { api, canWrite, newKey, rounded } from './api.js';
import {
  act, alive, ask, badge, command, duration, h, heading, jsonText, live, loading, main, panel, payload, refreshLive, runLink, say, serial,
  sync,
} from './dom.js';

const INEXACT = 'A schedule has a number this browser cannot keep exactly. Change schedules with another client.';
const SKIP_NOTE = 'A run started with Run now does not count for overlap "skip".';

const path = (name) => '/v1/schedules/' + encodeURIComponent(name);

// the server reads cron in UTC unless it names a zone; an @every interval has none
const zoned = (cron) => (/^(CRON_)?TZ=|^@every /.test(cron) ? cron : `${cron} (UTC)`);
// in the browser's zone, which is named
const local = (t) => (t ? new Date(t).toLocaleString([], { timeZoneName: 'short' }) : '');

const until = (t) => (Date.parse(t) > Date.now() ? duration(Date.parse(t) - Date.now()) : 'due now');
const isDue = (t) => Date.parse(t) <= Date.now();

async function fetchExact() {
  const data = await api('/v1/schedules');
  if (rounded.has(data)) throw new Error(INEXACT);
  return data.schedules;
}

async function find(name) {
  const found = (await fetchExact()).find((s) => s.name === name);
  if (!found) throw new Error(`There is no schedule ${name} any more.`);
  return found;
}

// put sends the input as text, so that large numbers stay exact. Without paused,
// the server keeps the current value.
const put = (name, { cron, workflow, queue, overlap, paused }, input) => api(path(name), 'PUT',
  `${JSON.stringify({ cron, workflow, queue, overlap, paused }).slice(0, -1)},"input":${input || 'null'}}`);

export function schedulesPage() {
  const here = alive();
  const box = panel('Schedules', { class: 'grid schedules', 'data-rows': ':scope > .tk' }, loading());
  const keys = new Map(); // of runs not yet known to be started, by request

  const name = h('input', { required: true, autocomplete: 'off' });
  const cron = h('input', { required: true, placeholder: '@every 1h or 0 9 * * 1' });
  const workflow = h('input', { required: true });
  const queue = h('input', { placeholder: 'default' });
  const overlap = h('select', {}, h('option', { value: 'skip' }, 'skip'), h('option', { value: 'allow' }, 'allow'));
  const paused = h('input', { type: 'checkbox' });
  const pausedLabel = h('label', { class: 'check' }, paused, 'Paused');
  const input = h('textarea', { spellcheck: 'false' });
  const title = h('summary', {}, 'New schedule');
  let editing = false;

  function fill(sc) {
    editing = !!sc;
    name.value = sc?.name ?? '';
    name.readOnly = editing;
    cron.value = sc?.cron ?? '';
    workflow.value = sc?.workflow ?? '';
    queue.value = sc?.queue ?? '';
    overlap.value = sc?.overlap ?? 'skip';
    paused.checked = false;
    pausedLabel.hidden = editing;
    input.value = sc ? JSON.stringify(sc.input, null, 2) : '';
    title.textContent = editing ? 'Edit schedule ' + sc.name : 'New schedule';
  }

  const form = h('form', {
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || name, async () => {
        const text = jsonText(input);
        const id = name.value;
        if (!editing && (await api('/v1/schedules')).schedules.some((s) => s.name === id) &&
          !(await ask(`Schedule ${id} exists. Replace it?`, 'Replace'))) return false;
        await put(id, {
          cron: cron.value, workflow: workflow.value, queue: queue.value || undefined, overlap: overlap.value,
          paused: editing ? undefined : paused.checked,
        }, text);
        if (!here()) return;
        fill();
        editor.open = false;
        title.focus();
        say(`Saved ${id}.`);
      });
    },
  }, h('p', { class: 'muted' }, SKIP_NOTE), h('div', { class: 'row' }, h('label', {}, 'Name', name), h('label', {}, 'Cron (UTC unless TZ=)', cron),
    h('label', {}, 'Workflow', workflow), h('label', {}, 'Queue', queue), h('label', {}, 'Overlap', overlap)),
  pausedLabel,
  h('label', {}, 'Input (JSON, empty is null)', input),
  h('div', { class: 'row' }, h('button', {}, 'Save'),
    h('button', { type: 'button', onclick: () => { fill(); editor.open = false; title.focus(); } }, 'Cancel')));
  const editor = h('details', {}, title, form);

  const button = (text, key, request) => h('button', {
    type: 'button', 'data-key': `${key} ${text}`, onclick: (e) => act(e.target, request),
  }, text);

  function actions(sc) {
    const id = sc.name;
    return h('div', { class: 'row' },
      button('Edit', 'edit ' + id, async () => {
        const fresh = await find(id);
        if (!here()) return;
        fill(fresh);
        editor.open = true;
        cron.focus();
      }),
      // one key for both labels, so that focus stays on the button
      h('button', {
        type: 'button', 'data-key': 'pause ' + id,
        onclick: (e) => act(e.target, async () => {
          const fresh = await find(id);
          await put(id, { ...fresh, paused: !sc.paused }, JSON.stringify(fresh.input));
        }),
      }, sc.paused ? 'Resume' : 'Pause'),
      button('Run now', 'run ' + id, async () => {
        const fresh = await find(id);
        if (!(await ask(`Start a run of ${fresh.workflow} on queue ${fresh.queue} now? ${SKIP_NOTE}`, 'Start run'))) return false;
        const request = `"workflow":${JSON.stringify(fresh.workflow)},"queue":${JSON.stringify(fresh.queue)},"input":${JSON.stringify(fresh.input)}`;
        const key = keys.get(request) || newKey(); // kept after a failure: trying again cannot start two
        keys.set(request, key);
        const run = await api('/v1/runs', 'POST', `{${request},"idempotency_key":"${key}"}`);
        keys.delete(request);
        if (here()) say(`Started run ${run.id}.`);
      }),
      button('Delete', 'delete ' + id, async () =>
        await ask(`Delete schedule ${id}? Its runs stay.`, 'Delete schedule') && api(path(id), 'DELETE')));
  }

  function card(sc) {
    const row = (k, v) => h('div', {}, h('dt', {}, k), h('dd', {}, v));
    return h('div', { class: `tk filled ${sc.paused ? 'paused' : 'ok'}` },
      h('h2', {}, sc.name, ' ', badge(sc.paused ? 'paused' : 'active')),
      sc.paused || !sc.next_at ? h('p', { class: 'big' }, h('b', { class: 'num' }, '\u2013'), ' no next run')
        : h('p', { class: 'big' }, h('b', { class: 'num' }, live(sc.name, until(sc.next_at))), !isDue(sc.next_at) && ' to the next run'),
      h('p', {}, h('code', {}, zoned(sc.cron))),
      h('p', {}, `${sc.workflow} on ${sc.queue}`),
      h('details', { 'data-key': 'more ' + sc.name }, h('summary', {}, 'Details'),
        h('dl', {}, row('Overlap', sc.overlap),
          row('Next time', sc.paused ? 'none while paused' : local(sc.next_at)),
          row('Last run', sc.last_run_id ? runLink(sc.last_run_id) : 'none')),
        payload('input ' + sc.name, 'Input', sc.input)),
      canWrite() && actions(sc));
  }

  const createCommand = () => `curl -X PUT ${location.origin}/v1/schedules/NAME -H "Ripwinkle-Protocol: 1" ` +
    `-H "Content-Type: application/json"${sessionStorage.getItem('token') ? ' -H "Authorization: Bearer $TOKEN"' : ''} ` +
    `-d '{"cron":"@every 1h","workflow":"NAME","input":null,"overlap":"skip"}'`;

  main.replaceChildren(h('div', { class: 'pagehead' }, heading('Schedules'), canWrite() ? editor : ''), box, h('p', { class: 'more' }));
  return {
    refresh: serial(async () => {
      const { schedules } = await api('/v1/schedules');
      if (!here()) return;
      sync(box, schedules.length ? schedules.map((sc) => ['schedule ' + sc.name, JSON.stringify([sc, isDue(sc.next_at)]), () => card(sc)])
        : [['empty', '', () => h('div', { class: 'sheet' }, h('p', {}, 'No schedules yet. Create one with:'), command(createCommand()))]]);
      refreshLive(box, new Map(schedules.map((sc) => [sc.name, until(sc.next_at)])));
    }),
  };
}
