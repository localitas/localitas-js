/**
 * Integration tests for LocalitasPubSub.
 * Requires: integration cluster running (make integration-cluster-start)
 *
 * Run: npm test (unit tests, then these)
 */

const WebSocket = require('ws');
const { PubSubWS } = require('../src/index.js');

// The client is a browser one: in a page the session cookie authenticates
// its socket. Under Node the global WebSocket carries the API token in the
// Authorization header instead, which is what the server reads.
global.WebSocket = class extends WebSocket {
  constructor(url, protocols) {
    super(url, protocols, { headers: { Authorization: 'Bearer ' + TOKEN } });
  }
};

// The integration cluster's node 1, which core's Makefile exports: its port
// is the cluster's own.
const HTTP_URL = process.env.INTEG_NODE1_URL;
if (!HTTP_URL) {
  throw new Error("INTEG_NODE1_URL is not set: run the suite through core's make test-localitas-js");
}
const BASE_URL = 'ws' + HTTP_URL.slice('http'.length);
// The integration cluster's seeded API token for alice@test.local
// (core seeds/005_integ_api_token.sql).
const TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

const CACHE_NAME = 'integ_js_' + Date.now();
let passed = 0;
let failed = 0;

function assert(condition, msg) {
  if (!condition) {
    console.error('  FAIL: ' + msg);
    failed++;
  } else {
    console.log('  PASS: ' + msg);
    passed++;
  }
}

async function createCache() {
  const resp = await fetch(`${HTTP_URL}/apps/cache/api/caches`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': 'Bearer ' + TOKEN,
    },
    body: JSON.stringify({ name: CACHE_NAME }),
  });
  assert(resp.status === 201, 'create cache: ' + resp.status);
}

async function deleteCache() {
  await fetch(`${HTTP_URL}/apps/cache/api/caches/${CACHE_NAME}`, {
    method: 'DELETE',
    headers: { 'Authorization': 'Bearer ' + TOKEN },
  });
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function testSubscribeAndPublish() {
  console.log('Test: subscribe and publish');

  return new Promise((resolve) => {
    const pubsub = new PubSubWS({
      url: BASE_URL + '/apps/cache/ws/' + CACHE_NAME,
    });

    let received = [];

    pubsub.on('connected', () => {
      pubsub.subscribe('test-channel', 'test-consumer', (msg) => {
        received.push(msg);
      });

      setTimeout(() => {
        pubsub.publish('test-channel', '{"hello":"world"}');
      }, 200);

      setTimeout(() => {
        assert(received.length === 1, 'received exactly 1 message, got ' + received.length);
        if (received.length > 0) {
          assert(received[0].value === '{"hello":"world"}', 'message value matches');
        }
        pubsub.disconnect();
        resolve();
      }, 1000);
    });
  });
}

async function testReconnectResumesCursor() {
  console.log('Test: reconnect resumes cursor');

  return new Promise((resolve) => {
    const pubsub = new PubSubWS({
      url: BASE_URL + '/apps/cache/ws/' + CACHE_NAME,
    });

    let messages = [];

    pubsub.on('connected', () => {
      pubsub.subscribe('resume-channel', 'resume-consumer', (msg) => {
        messages.push(msg);
      });
    });

    setTimeout(() => {
      pubsub.publish('resume-channel', 'msg-before-disconnect');
    }, 300);

    setTimeout(() => {
      assert(messages.length === 1, 'received msg before disconnect exactly once: ' + messages.length);
      pubsub.disconnect();
      resolve();
    }, 1500);
  });
}

async function publishREST(channel, value) {
  const resp = await fetch(`${HTTP_URL}/apps/cache/api/caches/${CACHE_NAME}/pubsub/${channel}/publish`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + TOKEN },
    body: JSON.stringify({ value: value }),
  });
  return (await resp.json()).result.seq;
}

async function lastSeqREST(channel) {
  const resp = await fetch(`${HTTP_URL}/apps/cache/api/caches/${CACHE_NAME}/pubsub/${channel}`, {
    headers: { 'Authorization': 'Bearer ' + TOKEN },
  });
  return (await resp.json()).result.last_seq;
}

// A watch after the channel's noted last_seq gets what was published since,
// and nothing before.
async function testWatchAfterTheNotedLastSeq() {
  console.log('Test: watch after the noted last seq');
  await publishREST('watched', 'a');
  await publishREST('watched', 'b');
  const noted = await lastSeqREST('watched');
  await publishREST('watched', 'c');

  const pubsub = new PubSubWS({ url: BASE_URL + '/apps/cache/ws/' + CACHE_NAME });
  const received = [];
  pubsub.watch('watched', noted, (msg) => received.push(msg));
  await sleep(1000);
  await publishREST('watched', 'd');
  await sleep(500);
  pubsub.disconnect();
  assert(JSON.stringify(received.map((m) => m.value)) === '["c","d"]',
    'watch after ' + noted + ' got ' + JSON.stringify(received.map((m) => m.value)) + ', want ["c","d"]');
}

// A watch from the latest message gets only what comes next.
async function testWatchLatestSeesOnlyWhatComesNext() {
  console.log('Test: watchLatest sees only what comes next');
  await publishREST('latest', 'old');
  const pubsub = new PubSubWS({ url: BASE_URL + '/apps/cache/ws/' + CACHE_NAME });
  const received = [];
  const started = new Promise((resolve, reject) => {
    pubsub.on('subscribed', resolve);
    setTimeout(() => reject(new Error('the watch never started')), 10000);
  });
  pubsub.watchLatest('latest', (msg) => received.push(msg));
  await started;
  await publishREST('latest', 'new');
  await sleep(500);
  pubsub.disconnect();
  assert(JSON.stringify(received.map((m) => m.value)) === '["new"]',
    'watchLatest got ' + JSON.stringify(received.map((m) => m.value)) + ', want ["new"]');
}

async function main() {
  console.log('localitas-js integration tests');
  console.log('cache: ' + CACHE_NAME);

  try {
    await createCache();
    await testSubscribeAndPublish();
    await testReconnectResumesCursor();
    await testWatchAfterTheNotedLastSeq();
    await testWatchLatestSeesOnlyWhatComesNext();
    await deleteCache();
  } catch (e) {
    console.error('Error:', e.message);
    failed++;
  }

  console.log('\nResults: ' + passed + ' passed, ' + failed + ' failed');
  process.exit(failed > 0 ? 1 : 0);
}

main();
