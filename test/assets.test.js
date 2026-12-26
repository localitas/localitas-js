/**
 * DataClient's assets against the integration cluster, through both of its
 * nodes: an asset made, an update keyed by its Idempotency-Key recorded once
 * and running the asset's consumer, its events and its consumers read. Run
 * through core's make test-localitas-js, which names the cluster's nodes.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const os = require('node:os');
const { DataClient } = require('../src/index.js');

const NODE1_URL = process.env.INTEG_NODE1_URL;
const NODE2_URL = process.env.INTEG_NODE2_URL;
if (!NODE1_URL || !NODE2_URL) {
  throw new Error("INTEG_NODE1_URL and INTEG_NODE2_URL are not set: run the suite through core's make test-localitas-js");
}
const TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const pageFetch = global.fetch;
global.fetch = (url, init) => pageFetch(url, { ...init, headers: { ...(init && init.headers), Authorization: 'Bearer ' + TOKEN } });

function lanIP() {
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family === 'IPv4' && !a.internal && !a.address.startsWith('169.254.')) return a.address;
    }
  }
  throw new Error('no LAN address: core refuses a loopback URL');
}

describe('DataClient: assets', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  let server;
  let called;
  let asset;
  let consumer;

  before(async () => {
    called = new Promise((resolve) => {
      server = http.createServer((req, res) => {
        let raw = '';
        req.on('data', (c) => { raw += c; });
        req.on('end', () => {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end('{}');
          resolve(JSON.parse(raw || '{}'));
        });
      });
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    const url = 'http://' + lanIP() + ':' + server.address().port;
    const suffix = String(process.hrtime.bigint());
    asset = await node1.createAsset('js_asset_' + suffix, { uri: 's3://b/' + suffix });
    const name = 'js_asset_consumer_' + suffix;
    consumer = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js assets test', trigger_type: 'asset', trigger_config: { asset: { any: [asset.id] } }, is_enabled: true,
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node', metadata: { url: url + '/consume', method: 'POST', max_retries: 0, timeout_ms: 30000 } },
      ] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + consumer.id);
    await node1.deleteAsset(asset.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('records a keyed update once and runs its consumer', async () => {
    const key = 'js-load-' + asset.id;
    const first = await node2.emitAssetEvent(asset.id, { rows: 5 }, { idempotencyKey: key });
    const again = await node1.emitAssetEvent(asset.id, { rows: 5 }, { idempotencyKey: key });
    assert.strictEqual(again.id, first.id);
    await assert.rejects(node1.emitAssetEvent(asset.id, { rows: 6 }, { idempotencyKey: key }), (e) => e.status === 409 || e.statusCode === 409);
    const body = await called;
    assert.strictEqual(body.assets[asset.name].event.id, first.id);
    const events = await node2.listAssetEvents(asset.id, { limit: 10 });
    assert.deepStrictEqual(events.map((e) => [e.id, e.idempotency_key]), [[first.id, key]]);
    const detail = await node2.getAsset(asset.id);
    assert.deepStrictEqual(detail.consumers.map((c) => c.id), [consumer.id]);
    assert.ok((await node1.listAssets()).some((a) => a.id === asset.id));
    await assert.rejects(node1.deleteAsset(asset.id), (e) => e.status === 409 || e.statusCode === 409);
  });
});
