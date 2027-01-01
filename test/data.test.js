/**
 * DataClient against the integration cluster, through both of its nodes:
 * databases, tables, rows, SQL and transactions, search, the vault and
 * time-series queries. Run through core's make test-localitas-js, which
 * names the cluster's nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { DataClient, APIError } = require('../src/index.js');

const NODE1_URL = process.env.INTEG_NODE1_URL;
const NODE2_URL = process.env.INTEG_NODE2_URL;
if (!NODE1_URL || !NODE2_URL) {
  throw new Error("INTEG_NODE1_URL and INTEG_NODE2_URL are not set: run the suite through core's make test-localitas-js");
}
// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

// The client is a browser one: in a page the session cookie signs its calls
// in. Under Node, fetch carries the API token in the Authorization header
// instead, which is what core reads.
const pageFetch = global.fetch;
global.fetch = (url, init) => pageFetch(url, { ...init, headers: { ...(init && init.headers), Authorization: 'Bearer ' + TOKEN } });

const unique = (prefix) => prefix + '_' + process.hrtime.bigint();
const MINUTE = 60 * 1000;

describe('DataClient: databases, rows, SQL', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });
  let db;

  before(async () => {
    db = await node1.createDatabase(unique('js_data'));
  });
  after(async () => {
    await node1.deleteDatabase(db.id);
  });

  it('writes through one node what the other reads', async () => {
    assert.strictEqual((await node2.getDatabase(db.id)).id, db.id);
    assert.ok((await node2.listDatabases()).some((d) => d.id === db.id));

    await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS note (id INTEGER PRIMARY KEY, body TEXT, raw BLOB, n REAL)');
    await node1.sqlExec(db.id, 'INSERT INTO note (id, body, raw, n) VALUES (?, ?, ?, ?)', 1, 'the quick brown fox', new Uint8Array([0, 1, 255]), 2.5);
    const read = await node2.sqlQuery(db.id, 'SELECT body, raw, n FROM note WHERE id = ?', 1);
    assert.deepStrictEqual(read.columns, ['body', 'raw', 'n']);
    assert.deepStrictEqual(read.rows, [['the quick brown fox', new Uint8Array([0, 1, 255]), 2.5]]);

    const table = (await node2.listTables(db.id)).find((t) => t.name === 'note');
    const row = await node2.insertRow(db.id, table.id, { id: 2, body: 'a lazy dog' });
    await node1.updateRow(db.id, table.id, row.id, { body: 'a sleeping dog' });
    assert.strictEqual((await node2.getRow(db.id, table.id, row.id)).values.body, 'a sleeping dog');
    assert.deepStrictEqual((await node2.listRows(db.id, table.id)).map((r) => r.values.body).sort(), ['a sleeping dog', 'the quick brown fox']);
    await node1.deleteRow(db.id, table.id, row.id);
    assert.deepStrictEqual((await node2.listRows(db.id, table.id)).map((r) => r.values.body), ['the quick brown fox']);
  });

  it('applies a write sent again under its Idempotency-Key once, through either node', async () => {
    await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, v TEXT)');
    const key = unique('order');
    const first = await node1.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'a');
    assert.strictEqual(first.rows_affected, 1);
    for (const node of [node1, node2]) {
      assert.deepStrictEqual(await node.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'a'), first);
    }
    assert.deepStrictEqual((await node2.sqlQuery(db.id, 'SELECT count(*) FROM orders')).rows, [[1]]);
    await assert.rejects(node2.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'b'),
      (e) => e instanceof APIError && e.statusCode === 422);
    const keyed = node1.withIdempotencyKey(unique('order'));
    assert.strictEqual(keyed.url, node1.url);
    assert.strictEqual(node1.idempotencyKey, '');
    await keyed.sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'b');
    assert.deepStrictEqual((await node1.sqlQuery(db.id, 'SELECT count(*) FROM orders')).rows, [[2]]);
  });

  it('applies a transaction once, unless its condition holds', async () => {
    await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS claim (k TEXT PRIMARY KEY)');
    const statements = [{ sql: 'INSERT INTO claim (k) VALUES (?)', args: ['x'] }];
    const unless = { sql: 'SELECT 1 FROM claim WHERE k = ?', args: ['x'] };
    assert.notStrictEqual((await node1.sqlTransaction(db.id, statements, unless)).skipped, true);
    assert.strictEqual((await node2.sqlTransaction(db.id, statements, unless)).skipped, true);
    assert.deepStrictEqual((await node2.sqlQuery(db.id, 'SELECT COUNT(*) FROM claim')).rows, [[1]]);
  });

  it('finds a row by its text', async () => {
    await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS doc (body TEXT)');
    const word = unique('zebra').replace(/_/g, '');
    await node1.sqlExec(db.id, 'INSERT INTO doc (body) VALUES (?)', 'a ' + word + ' crossed');
    const found = await node2.searchFts(word, 10, db.id);
    assert.ok(JSON.stringify(found).includes(word), 'search for ' + word + ' found ' + JSON.stringify(found));
  });
});

describe('DataClient: vault', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });

  it('creates, reads, changes and deletes a credential through both nodes', async () => {
    const cred = await node1.vaultCreateCredential(unique('js_cred'), { url: 'https://example.test', data: { password: 'one' } });
    try {
      assert.strictEqual((await node2.vaultGetCredential(cred.public_id)).name, cred.name);
      assert.ok((await node2.vaultListCredentials()).some((c) => c.public_id === cred.public_id));
      assert.deepStrictEqual(await node2.vaultGetSecrets(cred.public_id), { password: 'one' });
      await node2.vaultUpdateSecrets(cred.public_id, { password: 'two' });
      assert.deepStrictEqual(await node1.vaultGetSecrets(cred.public_id), { password: 'two' });
      await node1.vaultUpdateCredential(cred.public_id, cred.name + ' renamed', { data: { password: 'three' } });
      assert.strictEqual((await node2.vaultGetCredential(cred.public_id)).name, cred.name + ' renamed');
    } finally {
      await node1.vaultDeleteCredential(cred.public_id);
    }
    await assert.rejects(node2.vaultGetCredential(cred.public_id), APIError);
  });
});

describe('DataClient: queryMetrics', () => {
  it('reads through one node the points written through the other', async () => {
    const metric = unique('sdk.js.query');
    const at = new Date(Math.floor(Date.now() / 1000) * 1000 - MINUTE);
    const resp = await fetch(NODE1_URL + '/apps/tsdb/api/ingest', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ metrics: [
        { name: metric, value: 1.5, type: 'gauge', tags: { host: 'a' }, timestamp: at.toISOString() },
        { name: metric, value: 2.5, type: 'gauge', tags: { host: 'b' }, timestamp: at.toISOString() },
      ] }),
    });
    assert.strictEqual(resp.status, 200, await resp.text());

    const reader = new DataClient({ url: NODE2_URL });
    const from = new Date(at.getTime() - 5 * MINUTE);
    const series = await reader.queryMetrics(metric, { from, to: new Date(at.getTime() + 5 * MINUTE) });
    assert.deepStrictEqual(series.map((s) => [s.tags.host, s.points.map((p) => p.value)]).sort(), [['a', [1.5]], ['b', [2.5]]]);
    const onlyB = await reader.queryMetrics(metric, { from, tags: { host: 'b' } });
    assert.deepStrictEqual(onlyB.map((s) => [s.metric, s.tags, s.points.map((p) => p.value)]), [[metric, { host: 'b' }, [2.5]]]);
    assert.deepStrictEqual(await reader.queryMetrics(metric, { from: new Date(at.getTime() + MINUTE) }), []);
  });
});

describe('DataClient: files', () => {
  const BOB_ID = '01KCN0000000000000000000B2';

  async function upload(nodeURL, name, body) {
    const q = new URLSearchParams({ name, parent_id: 'root' });
    const resp = await fetch(nodeURL + '/apps/filesystem/api/nodes?' + q, { method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body });
    assert.strictEqual(resp.status, 201);
    return resp.json();
  }

  it('copies through one node a file written through the other', async () => {
    const stamp = process.hrtime.bigint();
    const src = await upload(NODE1_URL, 'sdk-js-copy-' + stamp + '.txt', 'the original bytes');
    const other = await upload(NODE1_URL, 'sdk-js-other-' + stamp + '.txt', 'other bytes');
    const node2 = new DataClient({ url: NODE2_URL });

    const cp = await node2.copyNode(src.id, { parentId: 'root', name: 'sdk-js-copy-' + stamp + '-2.txt' });
    assert.notStrictEqual(cp.id, src.id);
    assert.deepStrictEqual([cp.size, cp.kind], [src.size, src.kind]);
    assert.strictEqual(await (await fetch(NODE1_URL + '/apps/filesystem/api/nodes/' + cp.id + '/content')).text(), 'the original bytes');

    await assert.rejects(node2.copyNode(src.id, { parentId: 'root', name: other.name }), (e) => e instanceof APIError && e.statusCode === 409);
    assert.strictEqual((await node2.copyNode(src.id, { parentId: 'root', name: other.name, replace: true })).id, other.id);
  });

  it('reads the caller\'s quota, and an admin sets and reads another\'s', async () => {
    const node1 = new DataClient({ url: NODE1_URL });
    const node2 = new DataClient({ url: NODE2_URL });
    const own = await node2.quota();
    assert.strictEqual(typeof own.used_bytes, 'number');
    try {
      const set = await node1.setUserQuota(BOB_ID, 1 << 30);
      assert.deepStrictEqual([set.quota_bytes, set.quota_set], [1 << 30, true]);
      assert.deepStrictEqual(await node2.userQuota(BOB_ID), set);
    } finally {
      assert.strictEqual((await node1.setUserQuota(BOB_ID, null)).quota_set, false);
    }
  });
});

describe('DataClient: migrations and staleness', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });

  it('rolls a migration back once through the other node, and reads within a staleness', async () => {
    const db = await node1.createDatabase(unique('js_rollback'));
    try {
      const m = await node1.applyMigration(db.id, '20261224-000000-000', 'notes', 'CREATE TABLE IF NOT EXISTS notes (body TEXT)', 'DROP TABLE notes');
      const back = await node2.rollbackDatabaseMigration(db.id, m.id);
      assert.strictEqual(back.id, m.id);
      assert.ok(back.rolled_back_at);
      assert.deepStrictEqual((await node1.sqlQuery(db.id, "SELECT COUNT(*) FROM sqlite_master WHERE name = 'notes'")).rows, [[0]]);
      assert.ok((await node2.listMigrations(db.id)).some((x) => x.id === m.id && x.rolled_back_at));

      await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS kv (k TEXT)');
      await node1.sqlExec(db.id, 'INSERT INTO kv (k) VALUES (?)', 'a');
      assert.deepStrictEqual((await node2.sqlQueryWith(db.id, { maxStaleness: '1h' }, 'SELECT k FROM kv')).rows, [['a']]);
    } finally {
      await node1.deleteDatabase(db.id);
    }
  });
});

describe('DataClient: a whole database out and in', () => {
  const node1 = new DataClient({ url: NODE1_URL });
  const node2 = new DataClient({ url: NODE2_URL });

  it('exports through one node a file that imports through the other', async () => {
    const db = await node1.createDatabase(unique('js_export'));
    let imported;
    try {
      await node1.sqlExec(db.id, 'CREATE TABLE notes (body TEXT, photo BLOB)');
      await node1.sqlExec(db.id, "INSERT INTO notes (rowid, body, photo) VALUES (3, 'three', x'00ff'), (8, 'eight', NULL)");
      assert.strictEqual(node2.exportDatabaseURL(db.id), NODE2_URL + '/apps/data/api/databases/' + db.id + '/export');
      const file = await node2.exportDatabase(db.id);
      const head = new Uint8Array(await file.slice(0, 16).arrayBuffer());
      assert.strictEqual(Buffer.from(head).toString('latin1'), 'SQLite format 3\u0000');
      imported = await node1.importDatabase(unique('js_imported'), file);
      const read = await node2.sqlQuery(imported.id, 'SELECT rowid, body, photo FROM notes ORDER BY rowid');
      assert.deepStrictEqual(read.rows, [[3, 'three', new Uint8Array([0, 255])], [8, 'eight', null]]);
      await assert.rejects(node2.importDatabase('not_a_database', new Uint8Array([1, 2, 3])), (e) => e instanceof APIError && e.statusCode === 400);
      await assert.rejects(node2.exportDatabase('db_01NOSUCHDATABASE00000000'), (e) => e instanceof APIError && e.statusCode === 404);
    } finally {
      if (imported) await node1.deleteDatabase(imported.id);
      await node1.deleteDatabase(db.id);
    }
  });
});

describe('DataClient: resumable uploads', () => {
  // A TCP proxy to a node that cuts the first connection sending it more
  // than cutAfter bytes, as a dropped Wi-Fi cuts an upload mid-part.
  function cuttingProxy(nodeURL, cutAfter) {
    const net = require('net');
    const target = new URL(nodeURL);
    const state = { cuts: 0 };
    const server = net.createServer((client) => {
      const upstream = net.connect(Number(target.port), target.hostname);
      let sent = 0;
      client.on('data', (b) => {
        sent += b.length;
        if (sent > cutAfter && state.cuts === 0) {
          state.cuts += 1;
          upstream.write(b.subarray(0, b.length - (sent - cutAfter)));
          client.destroy();
          upstream.destroy();
          return;
        }
        upstream.write(b);
      });
      upstream.on('data', (b) => client.write(b));
      client.on('error', () => upstream.destroy());
      upstream.on('error', () => client.destroy());
      client.on('close', () => upstream.end());
      upstream.on('close', () => client.end());
    });
    return new Promise((resolve) => server.listen(0, '127.0.0.1', () => {
      state.url = 'http://127.0.0.1:' + server.address().port;
      state.close = () => server.close();
      resolve(state);
    }));
  }

  it('goes on from where core is after a part is cut off, and lands whole', async () => {
    const data = require('crypto').randomBytes(20 * 1024 * 1024);
    const name = unique('sdk-js-upload') + '.bin';
    const proxy = await cuttingProxy(NODE1_URL, 4 * 1024 * 1024);
    after(() => proxy.close());
    const seen = [];
    const node = await new DataClient({ url: proxy.url }).uploadFile('root', name, new Blob([data]), { onProgress: (o) => seen.push(o) });
    assert.strictEqual(proxy.cuts, 1);
    assert.deepStrictEqual([node.name, node.size], [name, data.length]);
    assert.strictEqual(seen[seen.length - 1], data.length);
    const got = Buffer.from(await (await fetch(NODE2_URL + '/apps/filesystem/api/nodes/' + node.id + '/content')).arrayBuffer());
    assert.ok(got.equals(data));
  });

  it('refuses a taken name unless renamed or replaced', async () => {
    const name = unique('sdk-js-upload-taken') + '.txt';
    const node2 = new DataClient({ url: NODE2_URL });
    const first = await node2.uploadFile('root', name, new TextEncoder().encode('first'));
    await assert.rejects(node2.uploadFile('root', name, new TextEncoder().encode('again')), (e) => e instanceof APIError && e.statusCode === 409);
    assert.notStrictEqual((await node2.uploadFile('root', name, new TextEncoder().encode('again'), { conflict: 'rename' })).name, name);
    assert.strictEqual((await node2.uploadFile('root', name, new TextEncoder().encode('replaced'), { conflict: 'replace' })).id, first.id);
    assert.strictEqual(await (await fetch(NODE1_URL + '/apps/filesystem/api/nodes/' + first.id + '/content')).text(), 'replaced');
  });
});

describe('DataClient: sharing several items', () => {
  const BOB_ID = '01KCN0000000000000000000B2';
  it('shares items together, and lists a nested group whole', async () => {
    const node1 = new DataClient({ url: NODE1_URL });
    const node2 = new DataClient({ url: NODE2_URL });
    const upload = async (name) => {
      const q = new URLSearchParams({ name, parent_id: 'root' });
      const resp = await fetch(NODE1_URL + '/apps/filesystem/api/nodes?' + q, { method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: name });
      assert.strictEqual(resp.status, 201);
      return resp.json();
    };
    const a = await upload(unique('sdk-js-share-a') + '.txt');
    const b = await upload(unique('sdk-js-share-b') + '.txt');
    assert.strictEqual(await node2.shareItems([a.id, b.id], 'read', { userId: BOB_ID }), 2);
    await assert.rejects(node2.shareItems([a.id, 'no-such-item'], 'read', { userId: BOB_ID }), (e) => e instanceof APIError && e.statusCode === 404);
    const link = await node1.addToMyFiles(a.id, { name: unique('sdk-js-own-link') });
    assert.deepStrictEqual([link.kind, link.link_target_id, link.target_kind], ['link', a.id, 'file']);
    const ids = await node1.groupMemberIds('01KCN0000000000000000000V5');
    assert.deepStrictEqual(ids.sort(), ['01KCN0000000000000000000A1', '01KCN0000000000000000000B2', '01KCN0000000000000000000C3']);
  });
});
