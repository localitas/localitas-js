/**
 * DataClient's approvals against the integration cluster: alice's
 * automation asks bob, who is told on his notification channel, lists it
 * through node 2 and answers it there. Run through core's make
 * test-localitas-js, which names the cluster's nodes.
 */

const { describe, it, after } = require('node:test');
const assert = require('node:assert');
const WebSocket = require('ws');
const { DataClient, PubSubWS } = require('../src/index.js');

const NODE1_URL = process.env.INTEG_NODE1_URL;
const NODE2_URL = process.env.INTEG_NODE2_URL;
if (!NODE1_URL || !NODE2_URL) {
  throw new Error("INTEG_NODE1_URL and INTEG_NODE2_URL are not set: run the suite through core's make test-localitas-js");
}
const ALICE = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';
const NOTIFICATIONS = 'localitas_global_notifications';

// The client is a browser one, signed in by its page's cookie. Here alice
// calls through node 1 and bob through node 2, each with their token.
const pageFetch = global.fetch;
global.fetch = (url, init) => pageFetch(url, { ...init, headers: { ...(init && init.headers), Authorization: 'Bearer ' + (String(url).startsWith(NODE2_URL) ? BOB : ALICE) } });
global.WebSocket = class extends WebSocket {
  constructor(url, protocols) {
    super(url, protocols, { headers: { Authorization: 'Bearer ' + BOB } });
  }
};

describe('DataClient: approvals', () => {
  const alice = new DataClient({ url: NODE1_URL });
  const bob = new DataClient({ url: NODE2_URL });
  const created = [];
  let ps;

  after(async () => {
    if (ps) ps.disconnect();
    for (const id of created) await alice._do('DELETE', '/apps/automation/api/automations/' + id);
  });

  it('bob is told, lists the approval and answers it; the run completes with his answer', async () => {
    const name = 'js_approval_' + process.hrtime.bigint();
    const auto = await alice._do('POST', '/apps/automation/api/automations', {
      name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, nodes: [
        { node_id: 'approve', node_type: 'approval', execution_strategy: 'any_node', metadata: {
          subject: 'Ship it?', options: ['Ship', 'Hold'], params: { reason: { type: 'string', min_length: 3, required: true } }, assigned_users: [BOB_ID] } },
      ] },
    });
    created.push(auto.id);

    const channel = 'user:' + BOB_ID;
    const info = await bob._do('GET', '/apps/cache/api/caches/' + NOTIFICATIONS + '/pubsub/' + encodeURIComponent(channel));
    const heard = new Set();
    let wake = () => {};
    ps = new PubSubWS({ url: 'ws' + NODE2_URL.slice('http'.length) + '/apps/cache/ws/' + NOTIFICATIONS });
    ps.watch(channel, (info && info.last_seq) || 0, (msg) => {
      let hint;
      try { hint = JSON.parse(msg.value); } catch { return; }
      if (hint.type !== 'approval') return;
      heard.add(hint.item_id);
      wake();
    });
    const run = await alice.triggerAutomation(auto.id);
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('bob was never told the approval waits for him')), 120000);
      wake = () => { if (heard.has(run.id)) { clearTimeout(timer); resolve(); } };
      wake();
    });

    const pending = (await bob.listPendingApprovals()).filter((p) => p.run_id === run.id);
    assert.deepStrictEqual(pending.map((p) => [p.task_id, p.subject]), [['approve', 'Ship it?']]);
    await assert.rejects(bob.respondApproval(run.id, 'approve', { chosen: ['Maybe'], params: { reason: 'why not' } }), (e) => e.status === 400 || e.statusCode === 400);
    await assert.rejects(bob.respondApproval(run.id, 'approve', {}), TypeError);
    const res = await bob.respondApproval(run.id, 'approve', { chosen: ['Ship'], params: { reason: 'tests pass' } });
    assert.deepStrictEqual([res.output.chosen, res.output.params, res.output.responded_by, res.output.timedout], [['Ship'], { reason: 'tests pass' }, BOB_ID, false]);
    await assert.rejects(bob.respondApproval(run.id, 'approve', { chosen: ['Hold'], params: { reason: 'again' } }), (e) => e.status === 409 || e.statusCode === 409);
    const runAfter = await alice.getRun(run.id);
    const approve = runAfter.steps.find((s) => s.node_id === 'approve');
    assert.strictEqual(approve.status, 'success');
  });
});
