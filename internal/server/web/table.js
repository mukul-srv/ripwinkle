// A table that becomes cards on a narrow screen. Rows are kept by ID and only
// changed cells are drawn again, so a refresh does not move focus or selection.

import { h, sync } from './dom.js';
import { tick } from './motion.js';

// columns are [label, cell(row), live]; a live cell changes without a mark. selected, a Map from ID to row, adds a
// checkbox to each row; onSelect is called when it changes.
export function table(columns, { selected, onSelect } = {}) {
  const body = h('tbody', {});
  const el = h('table', { class: 'cards' },
    h('thead', {}, h('tr', {}, selected && h('th', {}, 'Select'), columns.map(([label]) => h('th', { scope: 'col' }, label)))),
    body);
  let rows = [];

  function makeRow(row) {
    const box = selected && h('input', {
      type: 'checkbox', 'data-key': 'select ' + row.id, 'aria-label': 'Select run ' + row.id,
      onchange: () => {
        if (box.checked) selected.set(row.id, rows.find((r) => r.id === row.id));
        else selected.delete(row.id);
        onSelect();
      },
    });
    return h('tr', {}, box && h('td', {}, h('label', { class: 'tick' }, box)), columns.map(([label]) => h('td', { 'data-label': label })));
  }

  function update(next) {
    rows = next;
    sync(body, rows.map((row) => [row.id, '', () => makeRow(row)]));
    rows.forEach((row, i) => {
      const tr = body.children[i];
      columns.forEach(([, cell, live], j) => {
        const td = tr.children[j + (selected ? 1 : 0)];
        const content = [cell(row)].flat().filter(Boolean);
        const signature = JSON.stringify(content.map((c) => (c instanceof Element ? [c.tagName, c.className, c.getAttribute('href'), c.textContent] : c)));
        if (td.ripwinkleSignature === signature) return;
        if (td.ripwinkleSignature !== undefined && !live) tick(td);
        td.ripwinkleSignature = signature;
        const focused = td.contains(document.activeElement);
        td.replaceChildren(...content);
        if (focused) td.querySelector('a, button')?.focus({ preventScroll: true });
      });
      if (selected) tr.querySelector('input').checked = selected.has(row.id);
    });
  }
  return { el, update };
}
