/**
 * Package and connection tests against a real local WebSocket server; no
 * cluster needed. Run: npm run test:unit
 */

const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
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

test('the build writes the browser bundle, exposing LocalitasPubSub.PubSubWS', () => {
  assert.ok(fs.existsSync(BUNDLE), BUNDLE + ' was not built');
  const page = { window: {} };
  vm.runInNewContext(fs.readFileSync(BUNDLE, 'utf8'), page);
  assert.strictEqual(typeof page.LocalitasPubSub.PubSubWS, 'function');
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
