// The server under test, and what the tests share.
const { spawn } = require('node:child_process');
const base = require('@playwright/test');

const PORT = process.env.RIPWINKLE_BROWSER_PORT || '7301';
const URL = 'http://127.0.0.1:' + PORT;
const TOKENS = { admin: 'adm', worker: 'wk', read: 'rd' };

class Server {
  async start() {
    if (!process.env.RIPWINKLE_BIN) throw new Error('run these through: go test ./internal/server/webtest');
    // a server left on the port would answer in place of this one
    if (await fetch(URL + '/healthz').then(() => true, () => false)) throw new Error(`port ${PORT} is taken`);
    this.child = spawn(process.env.RIPWINKLE_BIN, ['serve', '-addr', '127.0.0.1:' + PORT], {
      stdio: 'ignore',
      env: {
        ...process.env,
        RIPWINKLE_REDIS: '', RIPWINKLE_HTTP_ALLOW: '', RIPWINKLE_HOSTS: '', RIPWINKLE_RETENTION: '',
        RIPWINKLE_ADMIN_TOKEN: TOKENS.admin, RIPWINKLE_WORKER_TOKEN: TOKENS.worker, RIPWINKLE_READ_TOKEN: TOKENS.read,
      },
    });
    await base.expect.poll(() => fetch(URL + '/readyz').then((r) => r.ok, () => false)).toBe(true);
  }

  async stop() {
    const child = this.child;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const gone = new Promise((ok) => child.once('exit', ok));
    child.kill('SIGKILL');
    await gone;
  }
}

// call is the API as another client sees it.
async function call(path, method = 'GET', body, token = TOKENS.admin) {
  const res = await fetch(URL + path, {
    method,
    headers: { 'Ripwinkle-Protocol': '1', 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },
    body: typeof body === 'string' ? body : body && JSON.stringify(body),
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path}: ${text}`);
  return text;
}
const json = async (...args) => JSON.parse(await call(...args));

const claim = async (workflow, worker = 'tester') => (await json('/v1/worker/claim', 'POST',
  { worker_id: worker, queue: 'default', workflows: [workflow], max: 1, wait_ms: 3000 }, TOKENS.worker)).tasks[0];

async function logIn(page, token = TOKENS.admin) {
  await page.goto('/dashboard.html');
  await page.getByLabel('Token (admin or read)').fill(token);
  await page.keyboard.press('Enter');
  await base.expect(page.getByRole('navigation', { name: 'Main' })).toBeVisible();
}

const test = base.test.extend({
  server: [async ({}, use) => {
    const server = new Server();
    await server.start();
    await use(server);
    await server.stop();
  }, { scope: 'worker', auto: true }],
  // no test may leave a script error behind
  page: async ({ page }, use) => {
    const errors = [];
    page.on('pageerror', (e) => errors.push(e.message));
    page.on('console', (m) => {
      // a failed request is logged by the browser itself
      if (m.type() === 'error' && !/Failed to load resource|NetworkError|access control|Cross-Origin|Fetch API/.test(m.text())) {
        errors.push(m.text());
      }
    });
    await use(page);
    base.expect(errors).toEqual([]);
  },
});

module.exports = { test, expect: base.expect, call, json, claim, logIn, TOKENS };
