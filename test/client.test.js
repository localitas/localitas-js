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
