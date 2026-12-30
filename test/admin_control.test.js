/**
 * DataClient's Everyone's and audit log against the integration cluster,
 * through both of its nodes: bob makes an automation through one node;
 * through the other alice, an admin, finds it with bob as its owner and
 * opens it (one view in the audit log, which bob reads as his own); bob
 * may not read the whole log. Run through core's make test-localitas-js.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { DataClient } = require('../src/index.js');

const NODE1_URL = process.env.INTEG_NODE1_URL;
const NODE2_URL = process.env.INTEG_NODE2_URL;
if (!NODE1_URL || !NODE2_URL) {
  throw new Error("INTEG_NODE1_URL and INTEG_NODE2_URL are not set: run the suite through core's make test-localitas-js");
}
const ALICE = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';

let token = ALICE;
const pageFetch = global.fetch;
global.fetch = (url, init) => pageFetch(url, { ...init, headers: { ...(init && init.headers), Authorization: 'Bearer ' + token } });

async function as(who, fn) {
  token = who;
  try {
    return await fn();
  } finally {
    token = ALICE;
  }
}

describe('DataClient: an admin controls a person\'s automation', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  let auto;

  before(async () => {
    const name = 'js_admin_control_' + Date.now();
    const res = await pageFetch(NODE1_URL + '/apps/automation/api/automations', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + BOB },
      body: JSON.stringify({ name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
        dag_config: { dag_id: name, name, nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: '/apps/automation/api/scheduler', method: 'GET', max_retries: 0, timeout_ms: 30000 } }] } }),
    });
    assert.strictEqual(res.status, 201);
    auto = await res.json();
  });
  after(async () => {
    if (auto) await pageFetch(NODE1_URL + '/apps/automation/api/automations/' + auto.id, { method: 'DELETE', headers: { Authorization: 'Bearer ' + BOB } });
  });

  it('lists bob\'s automation for alice, and records her opening it', async () => {
    const found = (await node2.listEveryonesAutomations()).find((a) => a.id === auto.id);
    assert.ok(found, 'bob\'s automation is in Everyone\'s');
    assert.strictEqual(found.owner.id, BOB_ID);
    assert.ok(!(await node2.listEveryonesAutomations(true)).some((a) => a.id === auto.id));

    const res = await global.fetch(NODE2_URL + '/apps/automation/api/automations/' + auto.id, {});
    assert.strictEqual(res.status, 200);
    assert.strictEqual((await res.json()).admin_control, true);

    const page = await node2.listAudit({ app: 'automation', resourceId: auto.id });
    assert.deepStrictEqual(page.entries.map((e) => e.action), ['automation.view']);
    const mine = await as(BOB, () => node1.listAudit({ resourceId: auto.id }, true));
    assert.strictEqual(mine.entries.length, 1);
    await as(BOB, () => assert.rejects(node1.listAudit({}), (err) => err.statusCode === 403));
  });

  // Disabling a person end to end is the Go SDK's suite, which runs alone.
  it('refuses a disable by a non-admin, of oneself and of no one', async () => {
    await as(BOB, () => assert.rejects(node1.disableUser('01KCN0000000000000000000A1'), (err) => err.statusCode === 403));
    await assert.rejects(node2.disableUser('01KCN0000000000000000000A1'), (err) => err.statusCode === 409);
    await assert.rejects(node2.enableUser(BOB_ID), (err) => err.statusCode === 409);
  });
});
