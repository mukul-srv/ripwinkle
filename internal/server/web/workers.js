// The workers: who asks for work, and what they hold.

import { api } from './api.js';
import {
  alive, command, duration, h, heading, icon, loading, main, panel, serial, sync,
} from './dom.js';

const GONE = 60000; // ms without a request; an idle worker asks at least every 30 s

function card(w) {
  const [tone, word] = w.seen_ms_ago >= GONE ? ['paused', 'gone'] : w.running ? ['running', 'busy'] : ['ok', 'idle'];
  return h('li', { class: `tk filled ${tone}` },
    h('div', {}, h('a', { href: '#/runs?' + new URLSearchParams({ worker: w.id }), 'data-key': 'worker ' + w.id }, w.id)),
    h('div', {}, icon(tone), `${word} · ${w.running} running · queue ${w.queue} · ${w.workflows.join(', ')}`),
    h('div', { class: 'muted' }, `seen ${duration(w.seen_ms_ago)} ago`));
}

export function workersPage() {
  const here = alive();
  const box = panel('Workers', { class: 'grid' }, loading());
  main.replaceChildren(heading('Workers'), box);
  const workerCommand = () => `RIPWINKLE_URL=${location.origin} ` +
    `${sessionStorage.getItem('token') ? 'RIPWINKLE_TOKEN=$TOKEN ' : ''}RIPWINKLE_DSN=$DATABASE go run ./examples/order "1 Main St"`;
  return {
    refresh: serial(async () => {
      const { workers } = await api('/v1/workers');
      if (!here()) return;
      workers.sort((a, b) => b.running - a.running || a.id.localeCompare(b.id));
      const active = workers.filter((w) => w.seen_ms_ago < GONE);
      const gone = workers.filter((w) => w.seen_ms_ago >= GONE);
      const list = (of) => h('ul', { class: 'grid' }, of.map(card));
      sync(box, [
        !active.length && ['empty', '', () => h('div', { class: 'sheet' },
          h('p', {}, 'No worker was seen in the last 60 s. Start one, for example the order example of the repository:'),
          command(workerCommand()))],
        active.length > 0 && ['active', JSON.stringify(active), () => list(active)],
        gone.length > 0 && ['gone', JSON.stringify(gone), () => h('details', { 'data-key': 'gone' },
          h('summary', {}, `Not seen for 60 s (${gone.length})`), list(gone))],
      ]);
    }),
  };
}
