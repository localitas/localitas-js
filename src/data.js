/**
 * Localitas data API, vault and time-series queries — browser client.
 *
 * The same calls as the Go, Python and Node SDKs, by the same names, over
 * fetch. In a page served by Localitas the calls go to the page's own origin
 * and core signs them in by the localitas_session cookie; outside a page
 * pass url, the core's address, and send the Authorization header with
 * fetch (core reads no token from the URL, and this client takes none).
 *
 * Usage, in a page served by Localitas:
 *   const data = new DataClient();
 *   const db = await data.createDatabase('notes');
 *   await data.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS note (body TEXT)');
 *   await data.sqlExec(db.id, 'INSERT INTO note (body) VALUES (?)', 'hello');
 *   const { rows } = await data.sqlQuery(db.id, 'SELECT body FROM note');
 *
 * A value of SQL, of a row, or of an argument is as JavaScript holds it: a
 * Number, a string, null, a Uint8Array (a BLOB), and a BigInt for an integer
 * beyond 2^53 where the browser can write and read one exactly
 * (JSON.rawJSON and JSON.parse's source text).
 */

/**
 * A call core answered with an error status.
 */
class APIError extends Error {
  constructor(method, path, statusCode, body) {
    super(method + ' ' + path + ': ' + statusCode + ' ' + body);
    this.name = 'APIError';
    this.method = method;
    this.path = path;
    this.statusCode = statusCode;
    this.body = body;
  }
}

function esc(s) {
  return encodeURIComponent(String(s));
}

/** Where the caller's variables are, or the cluster's. */
function variablesPath(cluster) {
  return cluster ? '/apps/automation/api/cluster-variables' : '/apps/automation/api/variables';
}

// mapIndex is a mapped task instance's index: an integer from 0.
function mapIndex(i) {
  if (!Number.isInteger(i) || i < 0) throw new RangeError('mapIndex must be an instance\'s index from 0, got ' + JSON.stringify(i));
  return i;
}

/**
 * Whether an upload's request answered status is tried again: 409, a wrong
 * offset or the upload still held by an earlier request that has not let go
 * (a dropped PATCH), or core failing.
 */
function tusRetryable(status) {
  return status === 409 || status >= 500;
}

function toBase64(bytes) {
  var s = '';
  for (var i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
  return btoa(s);
}

function fromBase64(text) {
  var s = atob(text);
  var bytes = new Uint8Array(s.length);
  for (var i = 0; i < s.length; i++) bytes[i] = s.charCodeAt(i);
  return bytes;
}

var NON_FINITE = { Infinity: Infinity, '-Infinity': -Infinity, NaN: NaN };
var INTEGER_LITERAL = /^-?\d+$/;

// A Uint8Array is written as a BLOB, {"base64": ...}, as the data API binds
// one, and a number JSON has none for as {"real": "Infinity"}, which core
// refuses as an argument where JSON.stringify would bind NULL.
function stringifyJSON(body) {
  return JSON.stringify(body, function replace(key, value) {
    var raw = this[key];
    if (raw instanceof Uint8Array) return { base64: toBase64(raw) };
    if (typeof value === 'bigint') {
      if (typeof JSON.rawJSON !== 'function') {
        throw new TypeError('DataClient: this browser cannot write the integer ' + value + ' exactly (no JSON.rawJSON)');
      }
      return JSON.rawJSON(value.toString());
    }
    if (typeof value === 'number' && !Number.isFinite(value)) {
      return { real: Number.isNaN(value) ? 'NaN' : (value > 0 ? 'Infinity' : '-Infinity') };
    }
    return value;
  });
}

function parseJSON(text) {
  return JSON.parse(text, function revive(key, value, context) {
    if (typeof value === 'number' && !Number.isSafeInteger(value) && context && INTEGER_LITERAL.test(context.source)) {
      return BigInt(context.source);
    }
    return value;
  });
}

/** A value as the data API writes it, as JavaScript holds it. */
function sqlValue(value) {
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    var keys = Object.keys(value);
    if (keys.length === 1 && keys[0] === 'base64' && typeof value.base64 === 'string') return fromBase64(value.base64);
    if (keys.length === 1 && keys[0] === 'real' && value.real in NON_FINITE) return NON_FINITE[value.real];
  }
  return value;
}

/** A row the data API answers ({values: {...}}) with its values as
 *  JavaScript holds them. */
function withSQLValues(row) {
  if (row && typeof row.values === 'object' && row.values !== null) {
    var values = {};
    for (var k in row.values) values[k] = sqlValue(row.values[k]);
    return Object.assign({}, row, { values: values });
  }
  return row;
}

class DataClient {
  /**
   * @param {Object} [opts]
   * @param {string} [opts.url] - The core's address (http://host:port), outside a page; in a page, its own origin.
   */
  constructor(opts) {
    opts = opts || {};
    if (opts.token !== undefined) {
      throw new Error('DataClient: no token option; core signs a page\'s calls in by the session cookie, and elsewhere by an Authorization header sent with fetch');
    }
    if (!opts.url && (typeof location === 'undefined' || !location.host)) {
      throw new Error('DataClient: no page location to call core on; outside a browser pass url');
    }
    this.url = (opts.url || '').replace(/\/+$/, '');
    this.idempotencyKey = '';
  }

  /**
   * This client with its writes (every call but GET and HEAD) sent with key
   * as their Idempotency-Key: core applies each at most once, answering the
   * same write sent again with its first answer (Idempotent-Replayed: true),
   * 409 while the first still runs and 422 for the key with another write.
   * Use one key per write, and the same key for every attempt of it:
   *
   *   var keyed = data.withIdempotencyKey(crypto.randomUUID());
   *   await keyed.sqlExec(db, 'INSERT INTO orders (id) VALUES (?)', 42);
   *   // on a failure that may have applied, send it again through keyed
   *
   * Uploads resume by offset and carry none.
   * @param {string} key
   * @returns {DataClient}
   */
  withIdempotencyKey(key) {
    var c = Object.assign(Object.create(Object.getPrototypeOf(this)), this);
    c.idempotencyKey = key || '';
    return c;
  }

  /** headers with this client's Idempotency-Key when method writes and
   *  headers name none. */
  _keyed(method, headers) {
    var out = Object.assign({}, headers || {});
    var named = Object.keys(out).some(function (k) { return k.toLowerCase() === 'idempotency-key'; });
    if (this.idempotencyKey && method !== 'GET' && method !== 'HEAD' && !named) out['Idempotency-Key'] = this.idempotencyKey;
    return out;
  }

  async _do(method, path, body, headers) {
    var init = { method: method, headers: this._keyed(method, headers), credentials: 'same-origin' };
    if (body !== undefined) {
      init.headers['Content-Type'] = 'application/json';
      init.body = stringifyJSON(body);
    }
    var resp = await fetch(this.url + path, init);
    var text = await resp.text();
    if (!resp.ok) throw new APIError(method, path, resp.status, text);
    return text ? parseJSON(text) : null;
  }

  // --- Databases ---

  async listDatabases() {
    return this._do('GET', '/apps/data/api/databases');
  }

  async createDatabase(name) {
    return this._do('POST', '/apps/data/api/databases', { name: name });
  }

  async getDatabase(dbId) {
    return this._do('GET', '/apps/data/api/databases/' + esc(dbId));
  }

  async deleteDatabase(dbId) {
    return this._do('DELETE', '/apps/data/api/databases/' + esc(dbId));
  }

  /**
   * The URL a page links to for database dbId as a SQLite file: an
   * <a href download> of it saves the file without holding it in memory.
   * @param {string} dbId
   * @returns {string}
   */
  exportDatabaseURL(dbId) {
    return this.url + '/apps/data/api/databases/' + esc(dbId) + '/export';
  }

  /**
   * Database dbId, whole, as a SQLite file (a Blob): one point in time, the
   * person's tables without Localitas's own, which any sqlite3 opens. A
   * system database is refused (403), as is an export the node has no room
   * to copy (507).
   * @param {string} dbId
   * @returns {Promise<Blob>}
   */
  async exportDatabase(dbId) {
    var path = '/apps/data/api/databases/' + esc(dbId) + '/export';
    var resp = await fetch(this.url + path, { method: 'GET', headers: {}, credentials: 'same-origin' });
    if (!resp.ok) throw new APIError('GET', path, resp.status, await resp.text());
    return resp.blob();
  }

  /**
   * Make a new database named name ('' for the server's default) from a
   * SQLite file: a File or Blob from an <input type=file>, or its bytes.
   * Nothing is kept unless all of it is. A file that is not SQLite, is in
   * WAL mode, damaged, a node's own copy or holds virtual tables is refused
   * (400); one past core.apps.data.import_max_bytes is 413; no room on the
   * node is 507.
   * @param {string} name
   * @param {Blob|ArrayBuffer|Uint8Array} file
   * @returns {Promise<Object>} the new database
   */
  async importDatabase(name, file) {
    var path = '/apps/data/api/databases/import' + (name ? '?name=' + encodeURIComponent(name) : '');
    var resp = await fetch(this.url + path, {
      method: 'POST',
      headers: this._keyed('POST', { 'Content-Type': 'application/vnd.sqlite3' }),
      credentials: 'same-origin',
      body: file,
    });
    var text = await resp.text();
    if (!resp.ok) throw new APIError('POST', path, resp.status, text);
    return parseJSON(text);
  }

  // --- Migrations ---

  async listMigrations(dbId) {
    return this._do('GET', '/apps/data/api/databases/' + esc(dbId) + '/migrations');
  }

  async applyMigration(dbId, version, description, upSql, downSql) {
    return this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/migrations', {
      version: version, description: description, up_sql: upSql, down_sql: downSql || '',
    });
  }

  /**
   * Run migration migrationId's down SQL in one replicated transaction and
   * record it rolled back; one already rolled back answers its record, one
   * with no down SQL is a 409.
   */
  async rollbackDatabaseMigration(dbId, migrationId) {
    return this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/migrations/' + esc(migrationId) + '/rollback');
  }

  // --- Tables and rows ---

  async listTables(dbId) {
    return this._do('GET', '/apps/data/api/databases/' + esc(dbId) + '/tables');
  }

  async insertRow(dbId, tableId, values) {
    return withSQLValues(await this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/tables/' + esc(tableId) + '/rows', { values: values }));
  }

  async updateRow(dbId, tableId, rowId, values) {
    return this._do('PUT', '/apps/data/api/databases/' + esc(dbId) + '/tables/' + esc(tableId) + '/rows/' + esc(rowId), { values: values });
  }

  async deleteRow(dbId, tableId, rowId) {
    return this._do('DELETE', '/apps/data/api/databases/' + esc(dbId) + '/tables/' + esc(tableId) + '/rows/' + esc(rowId));
  }

  async listRows(dbId, tableId, limit, offset) {
    var rows = await this._do('GET', '/apps/data/api/databases/' + esc(dbId) + '/tables/' + esc(tableId) +
      '/rows?limit=' + (limit === undefined ? 100 : limit) + '&offset=' + (offset || 0));
    return (rows || []).map(withSQLValues);
  }

  async getRow(dbId, tableId, rowId) {
    return withSQLValues(await this._do('GET', '/apps/data/api/databases/' + esc(dbId) + '/tables/' + esc(tableId) + '/rows/' + esc(rowId)));
  }

  // --- SQL ---

  async sqlExec(dbId, sql) {
    var args = Array.prototype.slice.call(arguments, 2);
    return this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/exec', { sql: sql, args: args });
  }

  /** A read: {columns, types (each column's declared type), rows}. */
  async sqlQuery(dbId, sql) {
    var args = Array.prototype.slice.call(arguments, 2);
    var result = await this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/query', { sql: sql, args: args });
    if (result && Array.isArray(result.rows)) {
      result.rows = result.rows.map(function(row) { return row.map(sqlValue); });
    }
    return result;
  }

  /**
   * sqlQuery with options: opts.maxStaleness, a duration as Go writes one
   * ('500ms', '5s', '1h'), lets the node reached answer from its own copy
   * when that copy was confirmed current within it; past it the read is a
   * 503 to try again. Without it, a linearizable read.
   */
  async sqlQueryWith(dbId, opts, sql) {
    var args = Array.prototype.slice.call(arguments, 3);
    var body = { sql: sql, args: args };
    if (opts && opts.maxStaleness) body.max_staleness = opts.maxStaleness;
    var result = await this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/query', body);
    if (result && Array.isArray(result.rows)) {
      result.rows = result.rows.map(function(row) { return row.map(sqlValue); });
    }
    return result;
  }

  /**
   * Apply statements ({sql, args}) as one atomic transaction. unlessExists
   * ({sql, args}), a read-only query, makes it conditional: core runs it
   * inside the replicated transaction and applies nothing when it returns a
   * row, answering skipped: true.
   */
  async sqlTransaction(dbId, statements, unlessExists) {
    var body = { statements: statements };
    if (unlessExists) body.unless_exists = unlessExists;
    return this._do('POST', '/apps/data/api/databases/' + esc(dbId) + '/exec', body);
  }

  // --- Search ---

  async searchFts(query, limit, databaseId) {
    var path = '/apps/data/api/search?q=' + esc(query) + '&limit=' + (limit === undefined ? 100 : limit);
    if (databaseId) path += '&database_id=' + esc(databaseId);
    return this._do('GET', path);
  }

  // --- Vault ---

  async vaultListCredentials() {
    var result = await this._do('GET', '/apps/vault/api/credentials');
    return (result && result.credentials) || [];
  }

  /** Credential publicId's metadata, never its secrets. */
  async vaultGetCredential(publicId) {
    return this._do('GET', '/apps/vault/api/credentials/' + esc(publicId));
  }

  async vaultGetSecrets(publicId) {
    return this._do('GET', '/apps/vault/api/credentials/' + esc(publicId) + '/secrets');
  }

  async vaultCreateCredential(name, opts) {
    opts = opts || {};
    return this._do('POST', '/apps/vault/api/credentials', {
      name: name, url: opts.url || '', keychain_sync: !!opts.keychainSync, data: opts.data || {},
    });
  }

  async vaultUpdateCredential(publicId, name, opts) {
    opts = opts || {};
    return this._do('PUT', '/apps/vault/api/credentials/' + esc(publicId), {
      name: name, url: opts.url || '', keychain_sync: !!opts.keychainSync, data: opts.data || {},
    });
  }

  /** Replace credential publicId's secret data, keeping its name and address. */
  async vaultUpdateSecrets(publicId, data) {
    return this._do('PUT', '/apps/vault/api/credentials/' + esc(publicId) + '/secrets', { data: data });
  }

  async vaultDeleteCredential(publicId) {
    return this._do('DELETE', '/apps/vault/api/credentials/' + esc(publicId));
  }

  /** Give credential publicId a new public ID and return it; its secrets are unchanged. */
  async vaultRegenerateId(publicId) {
    var result = await this._do('POST', '/apps/vault/api/credentials/' + esc(publicId) + '/regenerate-id');
    return (result && result.public_id) || '';
  }

  async vaultListMembers(publicId) {
    var result = await this._do('GET', '/apps/vault/api/credentials/' + esc(publicId) + '/members');
    return (result && result.members) || [];
  }

  async vaultAddMember(publicId, opts) {
    opts = opts || {};
    return this._do('POST', '/apps/vault/api/credentials/' + esc(publicId) + '/members', {
      user_id: opts.userId || '', group_id: opts.groupId || '', permission: opts.permission || 'read',
    });
  }

  async vaultRemoveMember(publicId, opts) {
    opts = opts || {};
    return this._do('DELETE', '/apps/vault/api/credentials/' + esc(publicId) + '/members', {
      user_id: opts.userId || '', group_id: opts.groupId || '',
    });
  }

  // --- Files ---

  /**
   * Copy node id, a folder with what is in it, into folder opts.parentId
   * ('' or 'root' for the root) as opts.name: the new node, or with
   * opts.replace the node whose content it replaced. The copy counts toward
   * the quota (507 when it does not fit); a taken name without replace is a
   * 409.
   */
  async copyNode(id, opts) {
    opts = opts || {};
    return this._do('POST', '/apps/filesystem/api/nodes/' + esc(id) + '/copy', {
      parent_id: opts.parentId || '', name: opts.name || '', replace: !!opts.replace,
    });
  }

  /**
   * Upload file (a File or Blob, or its bytes) into folder parentId ('root'
   * for the root) as name, as a resumable upload (tus 1.0,
   * /apps/filesystem/api/uploads): opts.chunkBytes (8 MiB) a request, and
   * after a part that failed (a dropped connection, a node restarting) from
   * where core says the upload is, up to opts.retries (5) times a part; a
   * request answered 409 while an earlier request (a dropped part) still
   * holds the upload is tried again the same way. A HEAD's 404 or 410 is
   * the upload lost. opts.onProgress(offset) hears each part land. Resolves to the file's
   * node. opts.conflict is what a taken name does: 'fail' (the default, a
   * 409), 'rename' or 'replace'. Refusals reject with APIError: 413 past
   * core.apps.filesystem.upload.max_bytes, 507 past the quota or a full
   * disk, 409 a taken name, 404 a folder the caller cannot see or an upload
   * whose node is gone.
   * @param {string} parentId
   * @param {string} name
   * @param {Blob|ArrayBuffer|Uint8Array} file
   * @param {{conflict?: string, chunkBytes?: number, retries?: number, onProgress?: function(number)}} [opts]
   * @returns {Promise<Object>}
   */
  async uploadFile(parentId, name, file, opts) {
    opts = opts || {};
    var blob = file instanceof Blob ? file : new Blob([file]);
    var chunk = opts.chunkBytes || 8 * 1024 * 1024;
    var retries = opts.retries || 5;
    var b64 = function (v) { return btoa(String.fromCharCode.apply(null, new TextEncoder().encode(v))); };
    var meta = ['parent_id ' + b64(parentId), 'name ' + b64(name)];
    if (opts.conflict) meta.push('conflict ' + b64(opts.conflict));
    var base = '/apps/filesystem/api/uploads';
    var self = this;
    var tus = async function (method, path, headers, body) {
      var init = { method: method, headers: Object.assign({ 'Tus-Resumable': '1.0.0' }, headers), credentials: 'same-origin' };
      if (body !== undefined) init.body = body;
      var resp = await fetch(self.url + path, init);
      return { status: resp.status, headers: resp.headers, text: await resp.text() };
    };
    var r = await tus('POST', base, { 'Upload-Length': String(blob.size), 'Upload-Metadata': meta.join(',') });
    if (r.status !== 201) throw new APIError('POST', base, r.status, r.text);
    var at = (r.headers.get('Location') || '').replace(/^https?:\/\/[^/]+/, '');
    if (at.indexOf(base + '/') !== 0) throw new Error('upload ' + name + ': core named the upload ' + JSON.stringify(at));
    var offset = 0;
    var failed = 0;
    var retry = async function (method, status) {
      failed += 1;
      if (failed > retries) throw new APIError(method, at, status, 'the request kept failing (' + failed + ' times)');
      await new Promise(function (resolve) { setTimeout(resolve, 500 * failed); });
    };
    for (;;) {
      r = null;
      try {
        r = await tus('PATCH', at, { 'Content-Type': 'application/offset+octet-stream', 'Upload-Offset': String(offset) },
          blob.slice(offset, Math.min(offset + chunk, blob.size)));
      } catch (networkError) {
        r = null;
      }
      if (r && r.status === 204) {
        offset = Number(r.headers.get('Upload-Offset'));
        failed = 0;
        if (opts.onProgress) opts.onProgress(offset);
        if (offset >= blob.size) return this._do('GET', '/apps/filesystem/api/nodes/' + esc(r.headers.get('Localitas-Node-Id') || ''));
        continue;
      }
      if (r && !tusRetryable(r.status)) throw new APIError('PATCH', at, r.status, r.text);
      await retry('PATCH', r ? r.status : 0);
      // The next part goes from where core says the upload is, read again
      // until core tells it.
      for (;;) {
        var head = null;
        try {
          head = await tus('HEAD', at, {});
        } catch (networkError) {
          head = null;
        }
        if (head && head.status === 200) {
          offset = Number(head.headers.get('Upload-Offset'));
          break;
        }
        if (head && (head.status === 404 || head.status === 410)) throw new APIError('HEAD', at, head.status, 'the upload is gone; start it again');
        if (head && !tusRetryable(head.status)) throw new APIError('HEAD', at, head.status, head.text);
        await retry('HEAD', head ? head.status : 0);
      }
    }
  }

  /**
   * Share every item of itemIds with opts.userId or opts.groupId (one of
   * them) at level ('read', 'write' or 'admin'), all or nothing: one the
   * caller may not manage refuses them all (403, naming it), as do the
   * grantee's own item or one in the trash (400). opts.notify (true) tells
   * the people a share is newly made with. Resolves to how many were shared.
   */
  async shareItems(itemIds, level, opts) {
    opts = opts || {};
    var body = { item_ids: itemIds, level: level, notify: opts.notify !== false };
    if (opts.userId) body.user_id = opts.userId;
    if (opts.groupId) body.group_id = opts.groupId;
    var out = await this._do('POST', '/apps/filesystem/api/shares', body);
    return (out && out.shared) || 0;
  }

  /**
   * Add item itemId, a file or folder shared with the caller, to their own
   * files: a link in folder opts.parentId ('root'), named opts.name (the
   * item's own name when none), named apart where the name is taken. The
   * link grants nothing: it leads only as far as the share does, and is not
   * listed once the share ends. Resolves to the link.
   */
  async addToMyFiles(itemId, opts) {
    opts = opts || {};
    var name = opts.name || (await this._do('GET', '/apps/filesystem/api/nodes/' + esc(itemId))).name;
    return this._do('POST', '/apps/filesystem/api/nodes', {
      kind: 'link', parent_id: opts.parentId || 'root', name: name, target_id: itemId, conflict: 'rename',
    });
  }

  /** The ID of every user in group groupId, those of the groups it holds too, however deep. */
  async groupMemberIds(groupId) {
    var out = await this._do('GET', '/api/groups/' + esc(groupId) + '/members');
    return (out && out.user_ids) || [];
  }

  /** The caller's storage use and quota: {used_bytes, quota_bytes (0 unlimited), quota_set (false: the default)}. */
  async quota() {
    return this._do('GET', '/apps/filesystem/api/quota');
  }

  /** User userId's storage use and quota (admin). */
  async userQuota(userId) {
    return this._do('GET', '/apps/filesystem/api/users/' + esc(userId) + '/quota');
  }

  /** Set user userId's quota: bytes, 0 for unlimited, null for the default (admin). */
  async setUserQuota(userId, quotaBytes) {
    return this._do('PUT', '/apps/filesystem/api/users/' + esc(userId) + '/quota', { quota_bytes: quotaBytes === undefined ? null : quotaBytes });
  }

  /**
   * Disable user userId (admin): they sign in through no door and their
   * automations do not run until enableUser; core's 409 for yourself, the
   * last enabled admin, no such person or one disabled already. Returns
   * {id, email, name, disabled_at}.
   */
  async disableUser(userId) {
    return this._do('POST', '/api/users/' + esc(userId) + '/disable');
  }

  /** Enable user userId again (admin); core's 409 for one not disabled. */
  async enableUser(userId) {
    return this._do('POST', '/api/users/' + esc(userId) + '/enable');
  }

  // --- Backup keys (admin) ---
  // The key slots every S3 backup drive's bucket holds, each the backup
  // master key wrapped by a key a person keeps. A slot is {id, kind
  // ('recovery' or 'passphrase'), created_at, created_by}; a repository
  // written is {drive_id, name, location, error}, error empty when written.

  /** {slots, kit_issued}: nothing that opens a slot. */
  async backupKeys() {
    return this._do('GET', '/api/cluster/backup/keys');
  }

  /**
   * Issue the emergency kit: {kit: {recovery_key, repository_id, slot},
   * repositories}. The recovery key is in this answer alone: core keeps no
   * copy. A later kit names the recovery slot it replaces; one that names
   * none is refused (409).
   */
  async issueBackupKit(replaces) {
    return this._do('POST', '/api/cluster/backup/kit', replaces ? { replaces: replaces } : undefined);
  }

  /** Add a passphrase slot (at least 12 characters): {slot, repositories}. */
  async addBackupPassphrase(passphrase) {
    return this._do('POST', '/api/cluster/backup/keys', { passphrase: passphrase });
  }

  /** Remove a key slot from the cluster and every repository; the last one is refused (409). */
  async removeBackupKey(slotId) {
    return this._do('DELETE', '/api/cluster/backup/keys/' + esc(slotId));
  }

  // --- Time series ---

  /**
   * The points of metric from opts.from to opts.to (Dates; core's default:
   * the last hour), one series per tag set: each {metric, tags, points:
   * [{timestamp, value}]}. opts.tags keeps the series that carry every one
   * of them; a tag value holds no comma.
   */
  async queryMetrics(metric, opts) {
    opts = opts || {};
    var q = new URLSearchParams({ metric: metric });
    if (opts.from) q.set('from', opts.from.toISOString());
    if (opts.to) q.set('to', opts.to.toISOString());
    if (opts.tags && Object.keys(opts.tags).length) {
      q.set('tags', Object.keys(opts.tags).map(function(k) { return k + ':' + opts.tags[k]; }).join(','));
    }
    return (await this._do('GET', '/apps/tsdb/api/query?' + q.toString())) || [];
  }

  // --- Automation runs ---

  /**
   * Run an automation now and return the run. opts.conf sets some of its
   * params (an object); core checks it against them (APIError 400 naming
   * what is wrong) and the run stores the params with their defaults under
   * it, as its event_data. opts.idempotencyKey names the run: the same
   * trigger sent again makes no second run and returns the run the key
   * made; the key with another conf is APIError 409.
   */
  async triggerAutomation(automationId, opts) {
    opts = opts || {};
    var body;
    if (opts.conf !== undefined || opts.triggerInfo) {
      body = {};
      if (opts.triggerInfo) body.trigger_info = opts.triggerInfo;
      if (opts.conf !== undefined) body.conf = opts.conf;
    }
    var headers = opts.idempotencyKey ? { 'Idempotency-Key': opts.idempotencyKey } : undefined;
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/trigger', body, headers);
  }

  /** A run, with every try of its tasks (steps). */
  async getRun(runId) {
    return this._do('GET', '/apps/automation/api/runs/' + esc(runId));
  }

  /** The automation's newest runs; opts.limit and opts.offset page them. */
  async listRuns(automationId, opts) {
    opts = opts || {};
    var q = new URLSearchParams();
    if (opts.limit > 0) q.set('limit', String(opts.limit));
    if (opts.offset > 0) q.set('offset', String(opts.offset));
    var query = q.toString();
    var out = await this._do('GET', '/apps/automation/api/automations/' + esc(automationId) + '/runs' + (query ? '?' + query : ''));
    return (out && out.runs) || [];
  }

  /**
   * End a run still going as state ('failed', to cancel it, or 'success'):
   * a running task ends in it, a task waiting to start is skipped; the
   * timeline records who and why. A finished run is core's 409.
   */
  async setRunState(runId, state, reason) {
    return this._do('POST', '/apps/automation/api/runs/' + esc(runId) + '/state', { state: state, reason: reason || '' });
  }

  /**
   * Mark task of the run 'success', 'failed' or 'skipped'; opts.downstream
   * and opts.upstream mark the tasks after or before it too; opts.mapIndex
   * marks the one instance of a mapped task, else every instance.
   */
  async setTaskState(runId, task, state, opts) {
    opts = opts || {};
    var body = { state: state, downstream: !!opts.downstream, upstream: !!opts.upstream, reason: opts.reason || '' };
    if (opts.mapIndex !== undefined && opts.mapIndex !== null) body.map_index = mapIndex(opts.mapIndex);
    return this._do('POST', '/apps/automation/api/runs/' + esc(runId) + '/tasks/' + esc(task) + '/state', body);
  }

  /**
   * Give each task selected its next try: opts.tasks (every task when
   * empty), with opts.downstream / opts.upstream, opts.onlyFailed, and with
   * opts.past / opts.future the automation's other runs (within RFC 3339
   * opts.start and opts.end). A cleared run keeps the version it ran;
   * opts.runOnLatest moves it onto the automation's current version.
   * Returns {run, cleared, other_runs, truncated}.
   */
  async clearRun(runId, opts) {
    opts = opts || {};
    var body = { tasks: opts.tasks || [], downstream: !!opts.downstream, upstream: !!opts.upstream, only_failed: !!opts.onlyFailed,
      past: !!opts.past, future: !!opts.future, reason: opts.reason || '', run_on_latest: !!opts.runOnLatest };
    if (opts.start) body.start = opts.start;
    if (opts.end) body.end = opts.end;
    // opts.mapIndex: one instance of the one mapped task in opts.tasks.
    if (opts.mapIndex !== undefined && opts.mapIndex !== null) body.map_index = mapIndex(opts.mapIndex);
    return this._do('POST', '/apps/automation/api/runs/' + esc(runId) + '/clear', body);
  }

  /** Run a finished run again as its next try, from 'start' or 'failed'. */
  async rerunRun(runId, from) {
    return this._do('POST', '/apps/automation/api/runs/' + esc(runId) + '/rerun', { from: from || 'start' });
  }

  // --- Automation variables ---

  /**
   * The caller's variables and the cluster's: { variables, cluster }. A
   * task's settings read one as {{var.<name>}}: its automation's owner's,
   * else the cluster's of that name, when each try starts.
   */
  async listVariables() {
    return this._do('GET', '/apps/automation/api/variables');
  }

  /**
   * Make a variable of the caller's, or with opts.cluster the cluster's
   * (admins); opts.description says what it is. A name they have is core's
   * 409; a name that names a secret its 400: secrets go in the vault.
   */
  async setVariable(name, value, opts) {
    opts = opts || {};
    return this._do('POST', variablesPath(opts.cluster), { name: name, value: value, description: opts.description || '' });
  }

  /** Rename a variable or change its value or description. */
  async updateVariable(variableId, name, value, opts) {
    opts = opts || {};
    return this._do('PUT', variablesPath(opts.cluster) + '/' + esc(variableId), { name: name, value: value, description: opts.description || '' });
  }

  /** Delete a variable of the caller's, or with opts.cluster the cluster's. */
  async deleteVariable(variableId, opts) {
    opts = opts || {};
    await this._do('DELETE', variablesPath(opts.cluster) + '/' + esc(variableId));
  }

  // --- Automation assets ---

  /** The caller's assets: data automations run on (Airflow's assets). */
  async listAssets() {
    var out = await this._do('GET', '/apps/automation/api/assets');
    return (out && out.assets) || [];
  }

  /**
   * Make an asset: opts.kind 'data' (the default), or 'file'/'folder' with
   * opts.refId the managed file's or folder's ID; opts.uri says where the
   * data is. A name the caller has is core's 409.
   */
  async createAsset(name, opts) {
    opts = opts || {};
    var body = { name: name };
    if (opts.uri) body.uri = opts.uri;
    if (opts.kind) body.kind = opts.kind;
    if (opts.refId) body.ref_id = opts.refId;
    return this._do('POST', '/apps/automation/api/assets', body);
  }

  /** The caller's asset with its producers and consumers. */
  async getAsset(assetId) {
    return this._do('GET', '/apps/automation/api/assets/' + esc(assetId));
  }

  /** Delete the asset and its events; one an automation names is core's 409. */
  async deleteAsset(assetId) {
    await this._do('DELETE', '/apps/automation/api/assets/' + esc(assetId));
  }

  /**
   * Record an update of the asset with data (a JSON object), keyed by
   * opts.idempotencyKey when given: the same key again returns the event it
   * made, the key with other data is core's 409.
   */
  async emitAssetEvent(assetId, data, opts) {
    opts = opts || {};
    var headers = opts.idempotencyKey ? { 'Idempotency-Key': opts.idempotencyKey } : undefined;
    return this._do('POST', '/apps/automation/api/assets/' + esc(assetId) + '/events', data == null ? {} : { data: data }, headers);
  }

  /** The asset's events, newest first; opts.before and opts.limit page them. */
  async listAssetEvents(assetId, opts) {
    opts = opts || {};
    var q = new URLSearchParams();
    if (opts.before > 0) q.set('before', String(opts.before));
    if (opts.limit > 0) q.set('limit', String(opts.limit));
    var query = q.toString();
    var out = await this._do('GET', '/apps/automation/api/assets/' + esc(assetId) + '/events' + (query ? '?' + query : ''));
    return (out && out.events) || [];
  }

  /**
   * The automation's versions, newest first: {current, versions: [{id,
   * version, created_by, created_at, runs}]}. A run runs the version it was
   * created on for its whole life.
   */
  async listVersions(automationId) {
    return this._do('GET', '/apps/automation/api/automations/' + esc(automationId) + '/versions');
  }

  /** One version with its dag_config and trigger_config: the code its runs ran. */
  async getVersion(automationId, version) {
    return this._do('GET', '/apps/automation/api/automations/' + esc(automationId) + '/versions/' + Number(version));
  }

  // --- Automation backfills ---

  /**
   * Backfill a range of a periodic automation's schedule: every slot from
   * `from` to `to` (RFC 3339, both included) with no run gets one.
   * opts.reprocess 'failed' or 'completed' runs again the runs of the range
   * that failed or ended; opts.maxActiveRuns bounds how many run at once
   * (unset: core's 10; 0: no bound of its own); opts.reverse runs the newest
   * slot first; opts.conf is some of the automation's params, checked
   * against them (core's 400 naming what is wrong), stored on every run the
   * backfill makes and on each run it reprocesses (none: new runs take the
   * defaults, reprocessed ones keep theirs). Returns the backfill with its
   * progress.
   */
  async createBackfill(automationId, from, to, opts) {
    opts = opts || {};
    var body = { from: from, to: to, reverse: !!opts.reverse };
    if (opts.reprocess) body.reprocess = opts.reprocess;
    if (opts.maxActiveRuns !== undefined) body.max_active_runs = opts.maxActiveRuns;
    if (opts.conf !== undefined) body.conf = opts.conf;
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/backfills', body);
  }

  /**
   * What createBackfill with these arguments would do, making nothing
   * (Airflow's backfill dry run): { slots: [{ logical_time, node, action:
   * 'create' | 'reprocess', run_id }], total, skipped }, in the order its
   * runs would be made.
   */
  async dryRunBackfill(automationId, from, to, opts) {
    opts = opts || {};
    var body = { from: from, to: to, reverse: !!opts.reverse };
    if (opts.reprocess) body.reprocess = opts.reprocess;
    if (opts.maxActiveRuns !== undefined) body.max_active_runs = opts.maxActiveRuns;
    if (opts.conf !== undefined) body.conf = opts.conf;
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/backfills/dry_run', body);
  }

  /** The automation's newest backfills, each with its state and progress. */
  async listBackfills(automationId) {
    return (await this._do('GET', '/apps/automation/api/automations/' + esc(automationId) + '/backfills')) || [];
  }

  /** A backfill with its state and progress. */
  async getBackfill(backfillId) {
    return this._do('GET', '/apps/automation/api/backfills/' + esc(backfillId));
  }

  /**
   * Cancel ('cancel'), pause ('pause') or unpause ('unpause') a backfill: a
   * cancel ends its runs not started, those started finish.
   */
  async controlBackfill(backfillId, action) {
    return this._do('POST', '/apps/automation/api/backfills/' + esc(backfillId) + '/' + esc(action));
  }

  // --- Automation sharing ---

  /**
   * Share the automation with userId at level: 'read' sees it, its
   * versions and its runs; 'write' also runs, edits, clears and backfills
   * it; 'admin' also shares and deletes it (its owner is admin). A run of a
   * shared automation acts as its owner, whoever starts it. Returns
   * {automation_id, owner_id, shares}. Takes admin on the automation.
   */
  async shareAutomation(automationId, userId, level) {
    level = level || 'read';
    if (['read', 'write', 'admin'].indexOf(level) < 0) {
      throw new TypeError("a share's level is read, write or admin, not " + JSON.stringify(level));
    }
    if (!userId) throw new TypeError('a share names the person it is for');
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/shares', { user_id: userId, level: level });
  }

  /**
   * Share the automation with the group groupId at level: everyone in it,
   * however deep, for as long as they are in it. A person's own grant and
   * their groups' add up (the strongest is theirs). Returns the grants, as
   * shareAutomation does.
   */
  async shareAutomationWithGroup(automationId, groupId, level) {
    level = level || 'read';
    if (['read', 'write', 'admin'].indexOf(level) < 0) {
      throw new TypeError("a share's level is read, write or admin, not " + JSON.stringify(level));
    }
    if (!groupId) throw new TypeError('a group share names the group it is for');
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/shares', { group_id: groupId, level: level });
  }

  /** Stop sharing the automation with userId; none is no error. */
  async unshareAutomation(automationId, userId) {
    await this._do('DELETE', '/apps/automation/api/automations/' + esc(automationId) + '/shares/' + esc(userId));
  }

  /** Stop sharing the automation with the group groupId; none is no error. */
  async unshareAutomationGroup(automationId, groupId) {
    await this._do('DELETE', '/apps/automation/api/automations/' + esc(automationId) + '/shares/groups/' + esc(groupId));
  }

  /**
   * The automation's owner_id and its shares: each a person's (user_id,
   * email) or a group's (group_id), with its level, name, created_by and
   * created_at.
   */
  async listShares(automationId) {
    return this._do('GET', '/apps/automation/api/automations/' + esc(automationId) + '/shares');
  }

  /**
   * Hand the automation to userId, who owns it from then on: its runs act
   * as them, its grants stay, its webhook is turned off, and its previous
   * owner keeps no access unless a grant gives it. Returns {automation_id,
   * owner_id, previous_owner_id}. Its owner transfers it, or an admin of
   * the cluster (recorded in the audit log, its owner told); anyone else is
   * refused (core's 403). Refused too are a
   * person who makes no automations or could not save it (400), and a
   * transfer while a run or backfill goes or onto a name they have (409).
   */
  async transferAutomation(automationId, userId) {
    if (!userId) throw new TypeError('a transfer names the person it goes to');
    return this._do('POST', '/apps/automation/api/automations/' + esc(automationId) + '/transfer', { user_id: userId });
  }

  /** The automations other people shared with you, each with your level on it (access). */
  async listSharedAutomations() {
    var r = await this._do('GET', '/apps/automation/api/automations?source=shared');
    return (r && r.automations) || [];
  }

  /**
   * Other people's automations you may read, each with its owner (id, name,
   * email, state: active, disabled or gone): every person's for an admin of
   * the cluster, what is shared with anyone else. awayOnly keeps those
   * whose owner is disabled or gone.
   */
  async listEveryonesAutomations(awayOnly) {
    var r = await this._do('GET', '/apps/automation/api/automations?source=everyone' + (awayOnly ? '&owner=away' : ''));
    return (r && r.automations) || [];
  }

  /**
   * The cluster's audit log, newest first: {entries, next}. filter narrows
   * it (actorId, ownerId, app, resourceType, resourceId, action, since,
   * before, limit); mine lists what was done to your things and to you
   * instead of the whole log, which is admins' only (core's 403).
   */
  async listAudit(filter, mine) {
    filter = filter || {};
    var names = { actorId: 'actor_id', ownerId: 'owner_id', app: 'app', resourceType: 'resource_type', resourceId: 'resource_id', action: 'action', since: 'since', before: 'before', limit: 'limit' };
    var q = [];
    Object.keys(names).forEach(function (k) {
      if (filter[k]) q.push(names[k] + '=' + esc(filter[k]));
    });
    return this._do('GET', '/api/audit' + (mine ? '/mine' : '') + (q.length ? '?' + q.join('&') : ''));
  }

  // --- Automation approvals ---

  /**
   * Answer task's approval in the run: answer.chosen, the options chosen
   * (one unless it is multiple), and answer.params, its form's values.
   * Returns {run_id, task_id, try, output: {chosen, params, responded_by,
   * responded_at, timedout, follow}}. Only a user it is assigned to, or the
   * run's owner, may answer (core's 403); an answer it refuses is its 400;
   * one already answered (the first answer wins) its 409.
   */
  async respondApproval(runId, task, answer) {
    answer = answer || {};
    if (!Array.isArray(answer.chosen) || answer.chosen.length === 0) {
      throw new TypeError('respondApproval needs answer.chosen: the options you choose');
    }
    var body = { chosen: answer.chosen };
    if (answer.params !== undefined) body.params = answer.params;
    return this._do('POST', '/apps/automation/api/runs/' + esc(runId) + '/tasks/' + esc(task) + '/respond', body);
  }

  /** The approvals waiting for your answer, across automations, oldest first. */
  async listPendingApprovals() {
    var out = await this._do('GET', '/apps/automation/api/approvals');
    return (out && out.approvals) || [];
  }
}

module.exports = { DataClient, APIError };
