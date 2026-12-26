# @localitas/pubsub

Browser client for Localitas: DurablePubSub over WebSocket (`PubSubWS`), and the data API, vault and time-series queries over fetch (`DataClient`). Zero dependencies.

## Usage

`npm run build` bundles `src/index.js` into `dist/localitas-pubsub.min.js`, which exposes the module as the global `LocalitasPubSub`; the client class is `LocalitasPubSub.PubSubWS`. The package's `main` is `src/index.js`, so `require('@localitas/pubsub')` gives the `PubSubWS` export; the packed package carries both (`npm pack` builds the bundle first).

```html
<script src="localitas-pubsub.min.js"></script>
<script>
  // The socket is on the page's own origin: wss on an https page, ws otherwise
  var pubsub = new LocalitasPubSub.PubSubWS({ cache: 'my-cache' });

  // Subscribe to a channel (cursor-based, no missed messages)
  pubsub.subscribe('notifications', 'ui-session-123', function(msg) {
    console.log('New:', msg.value);
  });

  // Watch a channel: every message published after sequence 41
  pubsub.watch('orders', 41, function(msg) {
    console.log(msg.seq, msg.value);
  });

  // Watch from the channel's newest message when the watch starts
  pubsub.watchLatest('status', function(msg) {
    console.log('Live:', msg.value);
  });

  // Stop delivering a channel's messages
  pubsub.unsubscribe('status');

  // Publish a message, bounding the channel by count and by age
  pubsub.publish('events', '{"type":"click"}', { maxSize: 1000, maxAgeSeconds: 3600 });

  // Consumer group acknowledgment
  pubsub.ack('jobs', 'workers', 42);

  // Events
  pubsub.on('connected', function() { console.log('connected'); });
  pubsub.on('disconnected', function() { console.log('reconnecting...'); });
</script>
```

## API

- `new PubSubWS({ cache, batchSize })` — connects at once to the cache's socket on the page's own origin, `/apps/cache/ws/<cache>` (an absolute path, so it works on pages served under `/apps/ext/<name>/...`), over `wss` on an https page and `ws` otherwise. Outside a page (Node, tests) pass `url` (`ws://<host>/apps/cache/ws/<cache>`) instead; without either, or with `cache` but no page, it throws. Default `batchSize`: 50 messages per read.
- `socketUrl({ cache } | { url })` — the URL `new PubSubWS` connects to for those options.
- `subscribe(channel, consumer, callback)` — delivers the channel's messages from the consumer's cursor, so a reconnect misses nothing. The callback gets `{ seq, value, channel }`.
- `watch(channel, afterSeq, callback)` — delivers every message published after `afterSeq`, as the node the socket is on applies it. A watch keeps no cursor. To miss nothing a later action publishes, note the channel's `last_seq` (`GET .../pubsub/{channel}`) before the action and watch after it. A reconnect resumes after the last message delivered.
- `watchLatest(channel, callback)` — a watch that starts after the channel's newest message: a page showing live updates.
- `unsubscribe(channel)` — stops a subscription or watch.
- `publish(channel, value, { maxSize, maxAgeSeconds })` — `maxSize` bounds the channel by message count; `maxAgeSeconds` expires messages older than that.
- `ack(channel, group, seq)` — acknowledges a consumer group message.
- `on(event, callback)` / `off(event, callback)` — events: `connected`, `disconnected`, `reconnecting` (`{ attempt }`), `error`, `message`, `published`, `subscribed`, `unsubscribed`, `acked`. An `error` carrying an `Error` ends reconnecting: core, ready, refused the socket (an unknown cache, no access), or its readiness answer was not one.
- `disconnect()` — closes the socket without reconnecting.

`publish` and `ack` need write scope; the server answers an `error` event otherwise.

## DataClient

The data API, vault and time-series calls of the Go, Python and Node SDKs, by the same names. In a page served by Localitas the calls go to the page's own origin and the session cookie signs them in; outside a page pass `url` and send the `Authorization: Bearer` header with `fetch` (as `test/data.test.js` does). There is no `token` option; passing one throws.

```html
<script src="localitas-pubsub.min.js"></script>
<script>
  var data = new LocalitasPubSub.DataClient();
  data.createDatabase('notes').then(async function(db) {
    await data.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS note (body TEXT)');
    await data.sqlExec(db.id, 'INSERT INTO note (body) VALUES (?)', 'hello');
    var result = await data.sqlQuery(db.id, 'SELECT body FROM note');
    console.log(result.rows);
  });
</script>
```

- Databases: `listDatabases()`, `createDatabase(name)`, `getDatabase(id)`, `deleteDatabase(id)`.
- A whole database as a SQLite file: `exportDatabaseURL(id)` (for an `<a href download>`), `exportDatabase(id)` (a Blob), `importDatabase(name, file)` (a File, Blob or bytes; a new database).
- Tables and rows: `listTables(dbId)`, `listRows(dbId, tableId, limit, offset)`, `getRow`, `insertRow(dbId, tableId, values)`, `updateRow(dbId, tableId, rowId, values)`, `deleteRow`.
- Migrations: `listMigrations(dbId)`, `applyMigration(dbId, version, description, upSql, downSql)`, `rollbackDatabaseMigration(dbId, migrationId)`.
- SQL: `sqlExec(dbId, sql, ...args)`, `sqlQuery(dbId, sql, ...args)` (`{ columns, types, rows }`), `sqlQueryWith(dbId, { maxStaleness: '5s' }, sql, ...args)` (a read that may be stale by at most that), `sqlTransaction(dbId, statements, unlessExists)` (`skipped: true` when the condition held).
- Search: `searchFts(query, limit, databaseId)`.
- Vault: `vaultListCredentials()`, `vaultGetCredential(id)`, `vaultGetSecrets(id)`, `vaultCreateCredential(name, { url, keychainSync, data })`, `vaultUpdateCredential(id, name, {...})`, `vaultUpdateSecrets(id, data)`, `vaultDeleteCredential(id)`, `vaultRegenerateId(id)`, `vaultListMembers(id)`, `vaultAddMember(id, { userId | groupId, permission })`, `vaultRemoveMember(id, { userId | groupId })`.
- Files: `copyNode(id, { parentId, name, replace })`, `quota()`, `userQuota(userId)`, `setUserQuota(userId, bytes | 0 | null)` (admin).
- Time series: `queryMetrics(metric, { from, to, tags })`, one series per tag set, each `{ metric, tags, points: [{ timestamp, value }] }`.

A value of SQL or of a row is as JavaScript holds it: a Number, a string, `null`, a `Uint8Array` (a BLOB), and a BigInt for an integer beyond 2^53 where the browser has `JSON.rawJSON` and `JSON.parse`'s source text. A call core refuses rejects with `APIError` (`statusCode`, `body`).

## Features

- **Reconnect when core is ready** — a dropped socket waits on core's readiness long poll (`GET /api/system/ready?phase=ready&timeout=25s`, answered at the transition) and reconnects then; only while core is not listening at all does it dial again, after a backoff from 100 ms to 5 s
- **Cursor-based delivery** — no missed messages on reconnect
- **Watches** — follow a channel from a sequence number or from its newest message
- **Broadcast** — every subscriber sees every message
- **Consumer groups** — round-robin with acknowledgment
- **Zero dependencies** — pure browser WebSocket API

## Connection

Connect to any node: cache operations go through Raft from any node.

Core authenticates the socket the way it authenticates any request: by the `localitas_session` cookie or an `Authorization: Bearer <token>` header. It reads no token from the URL or the WebSocket subprotocol, and a browser cannot set headers on a WebSocket, so:

- In a page served by Localitas, the session cookie authenticates the socket; there is nothing to pass.
- Outside a browser, give the global `WebSocket` the header on the handshake. Under Node with `ws` (as `test/pubsub.test.js` does):

  ```js
  const WebSocket = require('ws');
  global.WebSocket = class extends WebSocket {
    constructor(url, protocols) {
      super(url, protocols, { headers: { Authorization: 'Bearer ' + process.env.LOCALITAS_API_TOKEN } });
    }
  };
  ```

There is no `token` option; passing one throws.

## Tests

```bash
npm run test:unit   # builds, then tests the package and the client against a local WebSocket server
npm test            # the unit tests, then the integration tests against the integration cluster (core's make test-localitas-js names its nodes)
```

## License

MIT
