// The HTTP API: the token, errors, and numbers the browser cannot hold exactly.

export const session = { token: sessionStorage.getItem('token') || '', role: 'read' };

// canWrite: only an admin token changes anything that the dashboard offers.
export const canWrite = () => session.role === 'admin';

export const headers = () => ({
  'Ripwinkle-Protocol': '1',
  'Content-Type': 'application/json',
  ...(session.token && { Authorization: 'Bearer ' + session.token }),
});

// decimal writes a JSON number in one form, so that two spellings can be compared.
function decimal(source) {
  const [, sign, int, frac = '', exp = 0] = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(source);
  const digits = (int + frac).replace(/^0+/, '');
  let end = digits.length; // a /0+$/ here takes quadratic time
  while (digits[end - 1] === '0') end--;
  const short = digits.slice(0, end);
  return short ? `${sign}${short}e${Number(exp) - frac.length + digits.length - short.length}` : '0';
}

function exact(source) {
  const n = Number(source);
  return Number.isFinite(n) && decimal(source) === decimal(String(n));
}

// Answers with a number that was rounded, in a browser without JSON.rawJSON.
// Such data must not be sent back.
export const rounded = new WeakSet();

function parse(text) {
  if (typeof JSON.rawJSON === 'function') {
    return JSON.parse(text, (_, value, context) =>
      (typeof value === 'number' && context && !exact(context.source) ? JSON.rawJSON(context.source) : value));
  }
  const data = JSON.parse(text);
  const tokens = text.match(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g) || [];
  if (data && typeof data === 'object' && tokens.some((t) => t[0] !== '"' && !exact(t))) rounded.add(data);
  return data;
}

export async function api(path, method = 'GET', body) {
  let res;
  let text;
  try {
    res = await fetch(path, { method, headers: headers(), body, cache: 'no-store' });
    text = await res.text();
  } catch {
    throw Object.assign(new Error('The server cannot be reached.'), { away: true });
  }
  let data = null;
  try {
    data = parse(text);
  } catch {
    // not JSON, as from a proxy
  }
  if (res.ok && data !== null) return data;
  const code = data?.error?.code;
  throw Object.assign(new Error(code ? `${code}: ${data.error.message}` : `HTTP ${res.status}`), { status: res.status, code });
}

export const runPath = (id, rest = '') => `/v1/runs/${encodeURIComponent(id)}${rest}`;

// newKey makes an idempotency key. randomUUID does not exist on plain http pages.
export const newKey = () => Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');
