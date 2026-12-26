/**
 * DataClient's run controls on a mapped task against the integration
 * cluster, through both of its nodes: a task mapped over a fetch's three
 * items runs as three instances; one instance is marked and cleared by its
 * mapIndex. Run through core's make test-localitas-js, which names the
 * cluster's nodes.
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

async function finished(node, runId, try_) {
  for (;;) {
    const done = await node._do('GET', '/apps/automation/api/runs/' + runId + '/wait?timeout=25s');
    if (done.finished && done.run.try_number >= try_) return done.run;
  }
}

function instance(run, task, index) {
  return (run.steps || []).filter((s) => s.node_id === task && s.map_index === index).sort((a, b) => b.try_number - a.try_number)[0];
}

describe('DataClient: a mapped task\'s instances', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  const calls = {};
  let server;
  let auto;

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      calls[req.url] = (calls[req.url] || 0) + 1;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(req.url === '/items' ? JSON.stringify({ items: [{ id: 'a' }, { id: 'b' }, { id: 'c' }] }) : '{}');
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    const url = 'http://' + lanIP() + ':' + server.address().port;
    const name = 'js_mapping_' + process.hrtime.bigint();
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js mapping test', trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'fetch', node_type: 'http-api', execution_strategy: 'any_node', metadata: { url: url + '/items', method: 'GET', max_retries: 0 } },
        { node_id: 'process', node_type: 'http-api', execution_strategy: 'any_node', dependencies: ['fetch'], expand: { over: '{{fetch.response.items}}' },
          metadata: { url: url + '/item/{{map.item.id}}', method: 'POST', max_retries: 0 } },
      ] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('marks and clears one instance by its mapIndex', async () => {
    const run = await node2._do('POST', '/apps/automation/api/automations/' + auto.id + '/trigger');
    const done = await finished(node1, run.id, 1);
    assert.strictEqual(done.status, 'completed');
    assert.deepStrictEqual([0, 1, 2].map((i) => instance(done, 'process', i).status), ['success', 'success', 'success']);
    assert.deepStrictEqual([calls['/item/a'], calls['/item/b'], calls['/item/c']], [1, 1, 1]);

    const marked = await node2.setTaskState(run.id, 'process', 'failed', { mapIndex: 1, reason: 'bad item' });
    assert.strictEqual(marked.status, 'failed');
    const afterMark = await node1.getRun(run.id);
    assert.deepStrictEqual([0, 1, 2].map((i) => instance(afterMark, 'process', i).status), ['success', 'failed', 'success']);

    const cleared = await node1.clearRun(run.id, { tasks: ['process'], mapIndex: 1, reason: 'again' });
    assert.deepStrictEqual(cleared.cleared, ['process[1]']);
    const again = await finished(node2, run.id, 2);
    assert.strictEqual(again.status, 'completed');
    assert.deepStrictEqual([calls['/item/a'], calls['/item/b'], calls['/item/c']], [1, 2, 1]);
    await assert.rejects(node1.clearRun(run.id, { tasks: ['process'], mapIndex: -1 }), RangeError);
  });
});
