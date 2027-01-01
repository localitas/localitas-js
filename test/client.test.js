/**
 * Package and connection tests against a real local WebSocket server; no
 * cluster needed. Run: npm run test:unit
 */

const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const vm = require('node:vm');
const { execFileSync } = require('node:child_process');
const { WebSocketServer } = require('ws');

const ROOT = path.join(__dirname, '..');
const BUNDLE = path.join(ROOT, 'dist', 'localitas-pubsub.min.js');

function startServer() {
  return new Promise((resolve) => {
    const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 }, () => resolve(wss));
  });
}

test('the package main exports PubSubWS', () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
  assert.ok(fs.existsSync(path.join(ROOT, pkg.main)), 'main ' + pkg.main + ' does not exist');
  assert.strictEqual(typeof require(ROOT).PubSubWS, 'function');
});

test('the build writes the browser bundle, exposing LocalitasPubSub.PubSubWS and DataClient', () => {
  assert.ok(fs.existsSync(BUNDLE), BUNDLE + ' was not built');
  const page = { window: {} };
  vm.runInNewContext(fs.readFileSync(BUNDLE, 'utf8'), page);
  assert.strictEqual(typeof page.LocalitasPubSub.PubSubWS, 'function');
  assert.strictEqual(typeof page.LocalitasPubSub.DataClient, 'function');
});

test('the packed package carries the main file and the browser bundle', () => {
  const out = execFileSync('npm', ['pack', '--dry-run', '--json', '--ignore-scripts'], { cwd: ROOT, encoding: 'utf8' });
  const files = JSON.parse(out)[0].files.map((f) => f.path);
  const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
  assert.ok(files.includes(path.normalize(pkg.main)), 'pack lacks main ' + pkg.main + ': ' + files.join(', '));
  assert.ok(files.includes('dist/localitas-pubsub.min.js'), 'pack lacks the bundle: ' + files.join(', '));
});

test('the socket opens the given URL as is', async () => {
  const { PubSubWS } = require(ROOT);
  const wss = await startServer();
  const url = 'ws://127.0.0.1:' + wss.address().port + '/apps/cache/ws/c';
  const seen = new Promise((resolve) => wss.on('connection', (_, req) => resolve(req.url)));
  const pubsub = new PubSubWS({ url: url });
  try {
    assert.strictEqual(await seen, '/apps/cache/ws/c');
  } finally {
    pubsub.disconnect();
    wss.close();
  }
});

function withLocation(location, fn) {
  const had = Object.prototype.hasOwnProperty.call(globalThis, 'location');
  const saved = globalThis.location;
  globalThis.location = location;
  const restore = () => {
    if (had) globalThis.location = saved;
    else delete globalThis.location;
  };
  try {
    const out = fn();
    if (out && typeof out.then === 'function') return out.finally(restore);
    restore();
    return out;
  } catch (e) {
    restore();
    throw e;
  }
}

test("a cache's socket is on the page's own origin: wss on an https page", () => {
  const { socketUrl } = require(ROOT);
  withLocation({ protocol: 'https:', host: 'example.test' }, () => {
    assert.strictEqual(socketUrl({ cache: 'my cache' }), 'wss://example.test/apps/cache/ws/my%20cache');
    assert.strictEqual(socketUrl({ url: 'ws://other.test/apps/cache/ws/c', cache: 'x' }), 'ws://other.test/apps/cache/ws/c');
  });
  withLocation({ protocol: 'http:', host: 'example.test:8443' }, () => {
    assert.strictEqual(socketUrl({ cache: 'c/1' }), 'ws://example.test:8443/apps/cache/ws/c%2F1');
  });
});

test("the socket opens /apps/cache/ws/<cache> on the page's host", async () => {
  const { PubSubWS } = require(ROOT);
  const wss = await startServer();
  const seen = new Promise((resolve, reject) => {
    wss.on('connection', (_, req) => resolve([req.headers.host, req.url]));
    setTimeout(() => reject(new Error('no socket opened')), 5000).unref();
  });
  const host = '127.0.0.1:' + wss.address().port;
  let pubsub = null;
  try {
    pubsub = withLocation({ protocol: 'http:', host: host }, () => new PubSubWS({ cache: 'my cache' }));
    assert.deepStrictEqual(await seen, [host, '/apps/cache/ws/my%20cache']);
  } finally {
    if (pubsub) pubsub.disconnect();
    wss.close();
  }
});

test('without a cache or a url, or a page to take the origin from, the client says what to pass', () => {
  const { PubSubWS } = require(ROOT);
  withLocation({ protocol: 'https:', host: 'example.test' }, () => {
    assert.throws(() => new PubSubWS({}), /cache/);
  });
  assert.strictEqual(globalThis.location, undefined);
  assert.throws(() => new PubSubWS({ cache: 'c' }), /url/);
});

test('a token option is refused: core reads no token from the URL', () => {
  const { PubSubWS } = require(ROOT);
  let err = null;
  try {
    new PubSubWS({ url: 'ws://127.0.0.1:1/apps/cache/ws/c', token: 'lt_x' }).disconnect();
  } catch (e) {
    err = e;
  }
  assert.ok(err, 'a token option was accepted');
  assert.match(err.message, /session cookie/);
  assert.match(err.message, /Authorization/);
});

/**
 * Core's readiness long poll and a cache socket on one port. A readiness
 * question with a timeout is held until core is ready; refuse makes every
 * handshake fail.
 */
async function startCore({ ready = true, refuse = false } = {}) {
  const core = { ready, refuse, asks: [], events: [], waiters: [], held: [], sockets: [] };
  core.event = (e) => {
    const waiter = core.waiters.shift();
    if (waiter) waiter(e);
    else core.events.push(e);
  };
  core.next = () => {
    if (core.events.length) return Promise.resolve(core.events.shift());
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('core heard nothing from the client')), 5000);
      core.waiters.push((e) => { clearTimeout(timer); resolve(e); });
    });
  };
  core.becomeReady = () => {
    core.ready = true;
    for (const answer of core.held.splice(0)) answer();
  };
  core.server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://core');
    if (url.pathname !== '/api/system/ready') {
      res.writeHead(404).end();
      return;
    }
    core.asks.push(url.searchParams);
    core.event('ready');
    const answer = () => {
      if (res.writableEnded) return;
      const status = core.ready ? 200 : 503;
      const headers = { 'Content-Type': 'application/json' };
      if (!core.ready) headers['Retry-After'] = '1';
      res.writeHead(status, headers).end(JSON.stringify({ phase: core.ready ? 'ready' : 'serving', want: 'ready', ready: core.ready }));
    };
    if (core.ready || !/[1-9]/.test(url.searchParams.get('timeout') || '')) answer();
    else core.held.push(answer);
  });
  core.wss = new WebSocketServer({
    server: core.server,
    verifyClient: (_, done) => {
      core.event('handshake');
      if (core.refuse) done(false, 404);
      else done(true);
    },
  });
  core.wss.on('connection', (socket) => {
    core.sockets.push(socket);
    core.event('connection');
  });
  await new Promise((r) => core.server.listen(0, '127.0.0.1', r));
  core.url = 'ws://127.0.0.1:' + core.server.address().port + '/apps/cache/ws/c';
  core.close = () => {
    core.becomeReady();
    core.wss.close();
    core.server.closeAllConnections();
    core.server.close();
  };
  return core;
}

test('a socket core drops waits on core\'s readiness long poll before reconnecting', async () => {
  const { PubSubWS } = require(ROOT);
  const core = await startCore();
  const pubsub = new PubSubWS({ url: core.url });
  try {
    assert.deepStrictEqual([await core.next(), await core.next()], ['handshake', 'connection']);
    core.ready = false;
    core.sockets[0].close(1001);

    assert.strictEqual(await core.next(), 'ready', 'the client reconnected before core\'s readiness answered');
    const q = core.asks[0];
    assert.strictEqual(q.get('phase'), 'ready');
    assert.match(q.get('timeout') || '', /[1-9]/, 'readiness asked with timeout ' + q.get('timeout') + ': not a long poll');

    core.becomeReady();
    assert.deepStrictEqual([await core.next(), await core.next()], ['handshake', 'connection']);
    assert.strictEqual(core.asks.length, 1, 'more than one readiness request: polled, not one long poll');
  } finally {
    pubsub.disconnect();
    core.close();
  }
});

// A socket core closes with 4401 was opened with a session or token that has
// ended (signed out, revoked, its person disabled): the client tells its
// 'signed_out' listeners and does not connect again, nor ask whether core is
// ready to: the page signs in again. Red before: it reconnected.
test('a socket core closes signed out is not reconnected', async () => {
  const { PubSubWS, CLOSE_SIGNED_OUT } = require(ROOT);
  const core = await startCore();
  const pubsub = new PubSubWS({ url: core.url });
  const signedOut = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('no signed_out event for a socket closed with 4401')), 5000);
    pubsub.on('signed_out', (e) => { clearTimeout(timer); resolve(e); });
  });
  try {
    assert.deepStrictEqual([await core.next(), await core.next()], ['handshake', 'connection']);
    core.sockets[0].close(4401, 'signed out');
    assert.deepStrictEqual(await signedOut, { code: CLOSE_SIGNED_OUT, reason: 'signed out' });
    await assert.rejects(core.next(), /heard nothing/, 'the client asked to connect again after it was signed out');
  } finally {
    pubsub.disconnect();
    core.close();
  }
});

test('a socket core refuses while it is ready is not retried', async () => {
  const { PubSubWS } = require(ROOT);
  const core = await startCore({ refuse: true });
  const pubsub = new PubSubWS({ url: core.url });
  const refused = new Promise((resolve) => pubsub.on('error', (e) => { if (e instanceof Error) resolve(e); }));
  try {
    assert.deepStrictEqual([await core.next(), await core.next(), await core.next()], ['handshake', 'ready', 'handshake']);
    const err = await refused;
    assert.match(err.message, /refused/);
    assert.deepStrictEqual(core.events, [], 'the client tried again after core, ready, refused its socket');
  } finally {
    pubsub.disconnect();
    core.close();
  }
});

test('a keyed client sends its Idempotency-Key on writes, never on reads, and the client it came from none', async () => {
  const { DataClient } = require(ROOT);
  const seen = [];
  const server = http.createServer((req, res) => {
    seen.push([req.method + ' ' + req.url, req.headers['idempotency-key'] || '']);
    res.setHeader('Content-Type', 'application/json');
    res.end('{}');
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const plain = new DataClient({ url: 'http://127.0.0.1:' + server.address().port });
    const keyed = plain.withIdempotencyKey('order-42');
    await keyed.sqlExec('db1', 'INSERT INTO t VALUES (1)');
    await keyed.deleteDatabase('db1');
    await keyed.getDatabase('db1');
    await keyed._do('POST', '/own', {}, { 'Idempotency-Key': 'its-own' });
    await plain.sqlExec('db1', 'INSERT INTO t VALUES (1)');
    assert.deepStrictEqual(seen, [
      ['POST /apps/data/api/databases/db1/exec', 'order-42'],
      ['DELETE /apps/data/api/databases/db1', 'order-42'],
      ['GET /apps/data/api/databases/db1', ''],
      ['POST /own', 'its-own'],
      ['POST /apps/data/api/databases/db1/exec', ''],
    ]);
  } finally {
    server.close();
  }
});
