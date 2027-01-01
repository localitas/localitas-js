/**
 * DataClient's automation run controls against the integration cluster,
 * through both of its nodes: a run held mid-call marked failed, cleared,
 * its task marked, rerun, listed. Run through core's make
 * test-localitas-js, which names the cluster's nodes.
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

function signal() {
  const waiters = [];
  let pending = 0;
  return {
    fire() { if (waiters.length) waiters.shift()(); else pending++; },
    wait(what) {
      if (pending > 0) { pending--; return Promise.resolve(); }
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('never: ' + what)), 120000);
        waiters.push(() => { clearTimeout(timer); resolve(); });
      });
    },
  };
}

function latest(run, task) {
  return (run.steps || []).filter((s) => s.node_id === task).sort((a, b) => b.try_number - a.try_number)[0];
}

describe('DataClient: automation run controls', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  const calls = signal();
  const gone = signal();
  const holding = new Set();
  let released = false;
  let server;
  let url;
  let auto;

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      calls.fire();
      const answer = () => { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end('{}'); };
      if (released) return answer();
      holding.add(answer);
      res.on('close', () => { if (holding.delete(answer)) gone.fire(); });
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    url = 'http://' + lanIP() + ':' + server.address().port;
    const name = 'js_controls_' + process.hrtime.bigint();
    const call = (path, ms) => ({ url: url + path, method: 'POST', max_retries: 0, timeout_ms: ms });
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js controls test', trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node', metadata: call('/work', 600000) },
        { node_id: 'after', node_type: 'http-api', execution_strategy: 'any_node', dependencies: ['work'], metadata: call('/after', 30000) },
      ] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('marks a run failed, clears it, marks a task and reruns it', async () => {
    const run = await node2._do('POST', '/apps/automation/api/automations/' + auto.id + '/trigger');
    await calls.wait("work's call");
    const marked = await node2.setRunState(run.id, 'failed', 'stuck');
    assert.deepStrictEqual([marked.status, marked.try_number], ['failed', 1]);
    assert.ok(marked.error.endsWith(': stuck'), marked.error);
    await gone.wait('the held call given up');
    const got = await node1.getRun(run.id);
    assert.deepStrictEqual([latest(got, 'work').status, latest(got, 'after').status], ['failed', 'skipped']);
    await assert.rejects(node1.setRunState(run.id, 'failed'), (e) => e.status === 409 || e.statusCode === 409);

    released = true;
    for (const answer of holding) { holding.delete(answer); answer(); }
    const cleared = await node1.clearRun(run.id, { tasks: ['work'], downstream: true, reason: 'by hand' });
    assert.deepStrictEqual(cleared.cleared, ['work', 'after']);
    assert.strictEqual(cleared.run.try_number, 2);
    await calls.wait('work again');
    await calls.wait('after');

    const done = await node2._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    assert.ok(done.finished);
    assert.deepStrictEqual([done.run.status, done.run.try_number], ['completed', 2]);
    const failed = await node2.setTaskState(run.id, 'after', 'failed', { reason: 'bad output' });
    assert.deepStrictEqual([failed.status, failed.try_number], ['failed', 2]);
    const rerun = await node1.rerunRun(run.id, 'failed');
    assert.strictEqual(rerun.try_number, 3);
    const runs = await node2.listRuns(auto.id, { limit: 10 });
    assert.deepStrictEqual(runs.map((r) => r.id), [run.id]);
  });

  it('lists the versions an edit makes and clears a run onto the latest', async () => {
    const [run] = await node2.listRuns(auto.id, { limit: 1 });
    let done = await node1._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    while (!done.finished) done = await node1._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    const v1 = (await node2.listVersions(auto.id)).versions[0];
    const stored = await node1._do('GET', '/apps/automation/api/automations/' + auto.id);
    stored.dag_config.description = 'edited by the js test';
    stored.dag_config.nodes[1].metadata.timeout_ms = 20000;
    const edited = await node1._do('PUT', '/apps/automation/api/automations/' + auto.id, {
      name: stored.name, description: stored.description, dag_config: stored.dag_config, trigger_config: stored.trigger_config, is_enabled: true,
    });
    assert.strictEqual(edited.version, v1.version + 1);
    const listing = await node2.listVersions(auto.id);
    assert.strictEqual(listing.current, edited.version);
    assert.deepStrictEqual(listing.versions.map((v) => v.version), [edited.version, v1.version]);
    assert.strictEqual((await node2.getVersion(auto.id, v1.version)).dag_config.nodes[1].metadata.timeout_ms, 30000);
    assert.strictEqual((await node1.getRun(run.id)).version, v1.version);

    const cleared = await node2.clearRun(run.id, { tasks: ['after'], runOnLatest: true, reason: 'take the edit' });
    assert.deepStrictEqual(cleared.cleared, ['after']);
    assert.strictEqual(cleared.run.version_id, edited.version_id);
    done = await node1._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    while (!done.finished) done = await node1._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    assert.strictEqual(done.run.status, 'completed');
    assert.strictEqual((await node1.getRun(run.id)).version, edited.version);
  });
});

describe('DataClient: triggerAutomation with params', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  const bodies = [];
  let server;
  let auto;
  let name;

  before(async () => {
    server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (c) => { body += c; });
      req.on('end', () => {
        bodies.push(JSON.parse(body));
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":true}');
      });
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    const url = 'http://' + lanIP() + ':' + server.address().port;
    name = 'js_params_' + process.hrtime.bigint();
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js params test', trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, description: '',
        params: { city: { type: 'string', default: 'Paris' }, days: { type: 'integer', default: 7, minimum: 1, maximum: 30 } },
        nodes: [{ node_id: 'forecast', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: url + '/forecast', method: 'POST', max_retries: 0, timeout_ms: 30000,
            body: { city: '{{params.city}}', days: '{{params.days}}', by: '{{run.triggered_by}}' } } }] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('makes one run for a key sent through both nodes, its task given the params', async () => {
    const run = await node1.triggerAutomation(auto.id, { conf: { city: 'Lyon' }, idempotencyKey: name });
    assert.deepStrictEqual(run.event_data, { city: 'Lyon', days: 7 });
    const again = await node2.triggerAutomation(auto.id, { conf: { city: 'Lyon' }, idempotencyKey: name });
    assert.strictEqual(again.id, run.id);
    await assert.rejects(node2.triggerAutomation(auto.id, { conf: { city: 'Nice' }, idempotencyKey: name }), (e) => e.status === 409 || e.statusCode === 409);
    await assert.rejects(node1.triggerAutomation(auto.id, { conf: { days: 99 } }), (e) => (e.status === 400 || e.statusCode === 400) && /over maximum 30/.test(e.message));
    const done = await node2._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
    assert.ok(done.finished);
    assert.strictEqual(done.run.status, 'completed');
    assert.deepStrictEqual(bodies, [{ city: 'Lyon', days: 7, by: 'manual' }]);
  });
});

describe('DataClient: automation variables', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  const bodies = [];
  let server;
  let auto;
  let name;
  let cluster;

  before(async () => {
    server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (c) => { body += c; });
      req.on('end', () => {
        bodies.push(JSON.parse(body));
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":true}');
      });
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    name = 'js_city_' + process.hrtime.bigint();
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js variables test', trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, description: '',
        nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: 'http://' + lanIP() + ':' + server.address().port + '/call', method: 'POST', max_retries: 0, timeout_ms: 30000,
            body: { city: '{{var.' + name + '}}' } } }] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    if (cluster) await node1.deleteVariable(cluster.id, { cluster: true });
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('a task reads the owner\'s variable over the cluster\'s, each change at its next run', async () => {
    cluster = await node1.setVariable(name, 'Paris', { cluster: true });
    const mine = await node1.setVariable(name, 'Lyon', { description: 'where' });
    const listed = await node2.listVariables();
    assert.ok(listed.variables.some((v) => v.name === name && v.value === 'Lyon'));
    assert.ok(listed.cluster.some((v) => v.name === name && v.value === 'Paris'));
    await assert.rejects(node2.setVariable(name, 'x'), (e) => e.status === 409 || e.statusCode === 409);
    const runOnce = async (want) => {
      const run = await node2.triggerAutomation(auto.id, {});
      const done = await node1._do('GET', '/apps/automation/api/runs/' + run.id + '/wait?timeout=25s');
      assert.ok(done.finished);
      assert.strictEqual(done.run.status, 'completed');
      assert.deepStrictEqual(bodies[bodies.length - 1], want);
    };
    await runOnce({ city: 'Lyon' });
    await node2.updateVariable(mine.id, name, 'Nice');
    await runOnce({ city: 'Nice' });
    await node2.deleteVariable(mine.id);
    await runOnce({ city: 'Paris' });
  });
});

describe('DataClient: automation backfills', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  const calls = signal();
  const holding = new Set();
  let released = false;
  let server;
  let auto;

  // ended waits on core's run wait (a long poll answered at the end's commit).
  async function ended(runId) {
    for (;;) {
      const ans = await node2._do('GET', '/apps/automation/api/runs/' + runId + '/wait?timeout=25s');
      if (ans.finished) return ans.run;
    }
  }

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      calls.fire();
      const answer = () => { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end('{}'); };
      if (released) return answer();
      holding.add(answer);
      res.on('close', () => holding.delete(answer));
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    const name = 'js_backfill_' + process.hrtime.bigint();
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js backfill test', trigger_type: 'periodic', is_enabled: true,
      trigger_config: { periodic: { schedule: '0 * * * *', timezone: 'UTC' } },
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: 'http://' + lanIP() + ':' + server.address().port + '/work', method: 'POST', max_retries: 0, timeout_ms: 600000 } },
      ] },
    });
  });
  after(async () => {
    released = true;
    for (const answer of holding) { holding.delete(answer); answer(); }
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('backfills a range one at a time, reads it through the other node, and cancels the rest', async () => {
    const hour = new Date();
    hour.setUTCMinutes(0, 0, 0);
    const ago = (n) => new Date(hour.getTime() - n * 3600000).toISOString().replace('.000Z', 'Z');
    const plan = await node2.dryRunBackfill(auto.id, ago(4), ago(1), { maxActiveRuns: 1 });
    assert.deepStrictEqual([plan.total, plan.skipped, plan.slots[0].action], [4, 0, 'create']);
    assert.deepStrictEqual(await node1.listBackfills(auto.id), []);
    const b = await node1.createBackfill(auto.id, ago(4), ago(1), { maxActiveRuns: 1 });
    assert.deepStrictEqual([b.state, b.progress.slots, b.max_active_runs], ['running', 4, 1]);
    await calls.wait("the first run's call");
    assert.deepStrictEqual((await node2.listBackfills(auto.id)).map((x) => x.id), [b.id]);
    assert.strictEqual((await node2.controlBackfill(b.id, 'pause')).state, 'paused');
    assert.strictEqual((await node2.controlBackfill(b.id, 'unpause')).state, 'running');
    const cancelled = await node2.controlBackfill(b.id, 'cancel');
    assert.deepStrictEqual([cancelled.state, cancelled.progress.failed], ['cancelled', 3]);
    released = true;
    for (const answer of holding) { holding.delete(answer); answer(); }
    const runs = (await node2.listRuns(auto.id, { limit: 50 })).filter((r) => r.triggered_by === 'backfill');
    const ends = [];
    for (const r of runs) ends.push((await ended(r.id)).status);
    assert.deepStrictEqual(ends.sort(), ['completed', 'failed', 'failed', 'failed']);
    assert.strictEqual((await node1.getBackfill(b.id)).progress.completed, 1);
  });
});

describe('DataClient: a backfill with params', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  let server;
  let auto;

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{}');
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    const name = 'js_backfill_conf_' + process.hrtime.bigint();
    auto = await node1._do('POST', '/apps/automation/api/automations', {
      name, description: 'js backfill conf test', trigger_type: 'periodic', is_enabled: true,
      trigger_config: { periodic: { schedule: '0 * * * *', timezone: 'UTC' } },
      dag_config: { dag_id: name, name, description: '',
        params: { city: { type: 'string', default: 'Paris' }, days: { type: 'integer', default: 7, maximum: 30 } },
        nodes: [
          { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node',
            metadata: { url: 'http://' + lanIP() + ':' + server.address().port + '/work', method: 'POST', max_retries: 0, timeout_ms: 600000,
              body: { city: '{{params.city}}', days: '{{params.days}}' } } },
        ] },
    });
  });
  after(async () => {
    await node1._do('DELETE', '/apps/automation/api/automations/' + auto.id);
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('refuses a conf its params refuse and stores one they take on every run', async () => {
    const hour = new Date();
    hour.setUTCMinutes(0, 0, 0);
    const ago = (n) => new Date(hour.getTime() - n * 3600000).toISOString().replace('.000Z', 'Z');
    await assert.rejects(node2.createBackfill(auto.id, ago(2), ago(1), { conf: { days: 99 } }), (e) => (e.status === 400 || e.statusCode === 400) && /over maximum 30/.test(e.message));
    assert.deepStrictEqual(await node1.listBackfills(auto.id), []);
    const b = await node1.createBackfill(auto.id, ago(2), ago(1), { conf: { city: 'Lyon' } });
    assert.deepStrictEqual(b.conf, { city: 'Lyon' });
    const runs = (await node2.listRuns(auto.id, { limit: 50 })).filter((r) => r.triggered_by === 'backfill');
    assert.strictEqual(runs.length, 2);
    for (const r of runs) {
      let ans;
      do {
        ans = await node2._do('GET', '/apps/automation/api/runs/' + r.id + '/wait?timeout=25s');
      } while (!ans.finished);
      assert.deepStrictEqual([ans.run.status, ans.run.event_data], ['completed', { city: 'Lyon', days: 7 }]);
    }
    assert.deepStrictEqual((await node2.getBackfill(b.id)).conf, { city: 'Lyon' });
  });
});
