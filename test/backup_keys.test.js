/**
 * DataClient's backup keys against the integration cluster, through both
 * of its nodes, as the Settings page would call them: alice, an admin,
 * issues the emergency kit (replacing the one a run before issued, as a lost
 * kit is replaced); a second kit that names none is refused, without the
 * key; the key is in no list; a passphrase slot is added and removed; bob,
 * who is not an admin, reaches none of it. Run through core's make
 * test-localitas-js.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert');
const { DataClient } = require('../src/index.js');

const NODE1_URL = process.env.INTEG_NODE1_URL;
const NODE2_URL = process.env.INTEG_NODE2_URL;
if (!NODE1_URL || !NODE2_URL) {
  throw new Error("INTEG_NODE1_URL and INTEG_NODE2_URL are not set: run the suite through core's make test-localitas-js");
}
const ALICE = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';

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

describe('DataClient: the backup keys', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });

  it('shows the kit once, and adds and removes a passphrase slot', async () => {
    const before = await node1.backupKeys();
    const old = before.slots.find((s) => s.kind === 'recovery');
    const issued = await node1.issueBackupKit(old ? old.id : '');
    const key = issued.kit.recovery_key;
    assert.strictEqual(key.split('-').length, 11);

    await assert.rejects(node2.issueBackupKit(), (err) => err.statusCode === 409 && !err.message.includes(key));
    const after = await node2.backupKeys();
    assert.ok(after.kit_issued);
    assert.ok(after.slots.some((s) => s.id === issued.kit.slot.id));
    if (old) assert.ok(!after.slots.some((s) => s.id === old.id), 'the replaced kit\'s slot is gone');
    assert.ok(!JSON.stringify(after).includes(key), 'the key is in no list');

    const added = await node2.addBackupPassphrase('a passphrase for the browser SDK');
    assert.strictEqual(added.slot.kind, 'passphrase');
    await assert.rejects(node1.addBackupPassphrase('too short'), (err) => err.statusCode === 400);
    await node1.removeBackupKey(added.slot.id);
    await assert.rejects(node1.removeBackupKey(added.slot.id), (err) => err.statusCode === 404);

    await as(BOB, () => assert.rejects(node1.backupKeys(), (err) => err.statusCode === 403));
    await as(BOB, () => assert.rejects(node1.issueBackupKit(issued.kit.slot.id), (err) => err.statusCode === 403));
  });
});
