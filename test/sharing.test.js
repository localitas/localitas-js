/**
 * DataClient's automation sharing against the integration cluster, through
 * both of its nodes: alice shares her automation with bob at read through
 * one node; through the other bob lists it shared with him and is refused a
 * trigger; given write, his trigger runs; the grant removed, nothing is
 * shared with him. Run through core's make test-localitas-js, which names
 * the cluster's nodes.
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

// The page's session is one person's: here, the token of whoever acts.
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

describe('DataClient: automation sharing', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  let auto;

  before(async () => {
    const name = 'js_shared_' + Date.now();
    const res = await pageFetch(NODE1_URL + '/apps/automation/api/automations', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + ALICE },
      body: JSON.stringify({ name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
        dag_config: { dag_id: name, name, nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: '/apps/automation/api/scheduler', method: 'GET', max_retries: 0, timeout_ms: 30000 } }] } }),
    });
    assert.strictEqual(res.status, 201);
    auto = await res.json();
  });
  after(async () => {
    if (auto) await pageFetch(NODE1_URL + '/apps/automation/api/automations/' + auto.id, { method: 'DELETE', headers: { Authorization: 'Bearer ' + ALICE } });
  });

  const sharedLevel = () => as(BOB, async () => {
    const found = (await node2.listSharedAutomations()).find((a) => a.id === auto.id);
    return found ? found.access : null;
  });

  it('read, then write, then unshared', async () => {
    await node1.shareAutomation(auto.id, BOB_ID, 'read');
    assert.strictEqual(await sharedLevel(), 'read');
    await assert.rejects(as(BOB, () => node2.triggerAutomation(auto.id)), (err) => err.statusCode === 403);

    await node1.shareAutomation(auto.id, BOB_ID, 'write');
    const run = await as(BOB, () => node2.triggerAutomation(auto.id));
    assert.ok(run.id);
    const grants = await node1.listShares(auto.id);
    assert.deepStrictEqual(grants.shares.map((s) => [s.user_id, s.level]), [[BOB_ID, 'write']]);

    await node1.unshareAutomation(auto.id, BOB_ID);
    assert.strictEqual(await sharedLevel(), null);
    await assert.rejects(node1.shareAutomation(auto.id, BOB_ID, 'owner'), /read, write or admin/);
    await assert.rejects(node1.shareAutomationWithGroup(auto.id, '', 'read'), /names the group/);
    await assert.rejects(node1.shareAutomationWithGroup(auto.id, 'no-such-group', 'read'), (err) => err.statusCode === 400);
  });

  it('handed to bob through one node, his through the other', async () => {
    const name = 'js_handed_' + Date.now();
    const res = await pageFetch(NODE1_URL + '/apps/automation/api/automations', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + ALICE },
      body: JSON.stringify({ name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
        dag_config: { dag_id: name, name, nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
          metadata: { url: '/apps/automation/api/scheduler', method: 'GET', max_retries: 0, timeout_ms: 30000 } }] } }),
    });
    assert.strictEqual(res.status, 201);
    const handed = await res.json();
    try {
      await assert.rejects(node1.transferAutomation(handed.id, ''), /names the person/);
      const moved = await node1.transferAutomation(handed.id, BOB_ID);
      assert.strictEqual(moved.owner_id, BOB_ID);
      const run = await as(BOB, () => node2.triggerAutomation(handed.id));
      assert.strictEqual(run.owner_id, BOB_ID);
      // Alice keeps nothing as its owner; an admin of the cluster, she may
      // still start it (recorded, bob told), and it runs as bob.
      const admins = await node2.triggerAutomation(handed.id);
      assert.strictEqual(admins.owner_id, BOB_ID);
      await assert.rejects(node2.transferAutomation(handed.id, BOB_ID), (err) => err.statusCode === 400);
    } finally {
      await pageFetch(NODE1_URL + '/apps/automation/api/automations/' + handed.id, { method: 'DELETE', headers: { Authorization: 'Bearer ' + BOB } });
    }
  });
});
