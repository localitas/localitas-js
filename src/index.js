/**
 * Localitas DurablePubSub — Browser WebSocket client.
 *
 * Provides real-time pub/sub with automatic reconnection, cursor-based
 * message delivery (no missed messages), and consumer group support.
 *
 * Connect to any node: cache operations go through Raft from any node. When
 * the socket drops, the client waits until core is ready (its readiness long
 * poll, answered at the transition) and reconnects, resuming from its last
 * cursor position. A socket core refuses while it is ready (an unknown cache,
 * no access) is not tried again: the client emits an Error on 'error'.
 *
 * Core authenticates the socket by the localitas_session cookie (a page
 * served by Localitas) or an Authorization: Bearer header on the handshake
 * (outside a browser). It reads no token from the URL.
 *
 * Usage, in a page served by Localitas (the socket is on the page's own
 * origin: wss on an https page, ws otherwise):
 *   const pubsub = new PubSubWS({ cache: 'my-cache' });
 *
 *   pubsub.subscribe('notifications', 'ui-session-123', (msg) => {
 *     console.log('New notification:', msg.value);
 *   });
 *
 *   pubsub.publish('events', '{"type":"click"}');
 *
 *   pubsub.on('connected', () => console.log('connected'));
 *   pubsub.on('disconnected', () => console.log('disconnected'));
 */

/**
 * The socket URL of a PubSubWS: opts.url as given, else the cache's socket
 * on the page's own origin, /apps/cache/ws/<cache> (wss on an https page,
 * ws otherwise).
 *
 * @param {Object} opts - { cache } or { url }.
 * @returns {string}
 */
function socketUrl(opts) {
  if (opts.url) return opts.url;
  if (!opts.cache) {
    throw new Error('PubSubWS: pass cache, the name of the cache to connect to (the page\'s own origin is used), or url');
  }
  var page = typeof location !== 'undefined' ? location : null;
  if (!page || !page.host) {
    throw new Error('PubSubWS: no page location to take the origin of cache ' + opts.cache + ' from; outside a browser pass url');
  }
  var scheme = page.protocol === 'https:' ? 'wss://' : 'ws://';
  return scheme + page.host + '/apps/cache/ws/' + encodeURIComponent(opts.cache);
}

// How long core holds one readiness question before answering that the node
// is not there yet: under core's shortest HTTP write timeout (30 s), which
// would cut a longer one.
var READY_POLL_TIMEOUT_S = 25;
var REDIAL_FIRST_MS = 100;
var REDIAL_MAX_MS = 5000;

/**
 * The readiness long poll of the core serving the socket at url.
 *
 * @param {string} url - The socket URL.
 * @returns {string}
 */
function readyUrl(url) {
  var u = new URL(url);
  u.protocol = u.protocol === 'wss:' ? 'https:' : 'http:';
  u.pathname = '/api/system/ready';
  u.search = '?phase=ready&timeout=' + READY_POLL_TIMEOUT_S + 's';
  u.hash = '';
  return u.toString();
}

function delay(ms, signal) {
  return new Promise(function(resolve, reject) {
    var timer = setTimeout(function() {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      reject(signal.reason);
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Wait until the core serving the socket at url is ready, asking its
 * readiness long poll again while core answers that it is not there yet (the
 * poll's timeout passed, or it drains: its next boot follows). Rejects when
 * signal aborts, and when core's answer is not a readiness answer.
 *
 * @param {string} url - The socket URL.
 * @param {AbortSignal} signal - Ends the wait.
 * @returns {Promise<void>}
 */
async function waitReady(url, signal) {
  var target = readyUrl(url);
  var redial = REDIAL_FIRST_MS;
  for (;;) {
    var resp;
    try {
      resp = await fetch(target, { signal: signal, credentials: 'same-origin' });
    } catch (e) {
      if (signal.aborted) throw e;
      // Core is not listening: the one case with no event to wait on (a
      // page cannot tell a refused connection from other network failures),
      // so dial again after a bounded backoff.
      await delay(redial, signal);
      redial = Math.min(2 * redial, REDIAL_MAX_MS);
      continue;
    }
    redial = REDIAL_FIRST_MS;
    var text = await resp.text();
    var answer = null;
    try {
      answer = JSON.parse(text);
    } catch (e) {
      answer = null;
    }
    if ((resp.status !== 200 && resp.status !== 503) || !answer || answer.ready !== (resp.status === 200)) {
      throw new Error('PubSubWS: GET ' + target + ': ' + resp.status + ' is not core\'s readiness answer: ' + text);
    }
    if (answer.ready) return;
    if (answer.phase === 'draining' || answer.phase === 'stopped') {
      // A draining node answers at once until its HTTP stops; core says when
      // to ask again.
      var retryAfter = Number(resp.headers.get('Retry-After') || '1');
      await delay((retryAfter >= 0 ? retryAfter : 1) * 1000, signal);
    }
  }
}

/**
 * The close code of a socket core closed because the session or token it was
 * opened with has ended (signed out, revoked, its person disabled): sign in
 * again rather than connect again.
 */
var CLOSE_SIGNED_OUT = 4401;

class PubSubWS {
  /**
   * Create a new DurablePubSub client.
   *
   * @param {Object} opts - Connection options.
   * @param {string} [opts.cache] - Cache to connect to, on the page's own origin.
   * @param {string} [opts.url] - WebSocket URL instead (ws://host/apps/cache/ws/{cache}), outside a page.
   * @param {number} [opts.batchSize=50] - Default number of messages to fetch per read.
   */
  constructor(opts) {
    if (opts.token !== undefined) {
      throw new Error('PubSubWS: no token option; core authenticates the socket by the session cookie in a browser, or an Authorization: Bearer header on the handshake elsewhere');
    }
    this.url = socketUrl(opts);
    this.batchSize = opts.batchSize || 50;

    this._ws = null;
    this._subscriptions = {};  // channel -> { consumer, callback }
    this._listeners = {};      // event -> [callbacks]
    this._reconnectAttempts = 0;
    this._intentionalClose = false;
    this._waiting = null;

    this.connect();
  }

  // --- Connection management ---

  /**
   * Connect to the WebSocket server. Called automatically on construction.
   */
  connect() {
    this._open(false);
  }

  /**
   * Open the socket. One opened right after core answered it is ready that
   * core then refuses is a fault no waiting mends.
   *
   * @param {boolean} afterReady - Core has just answered it is ready.
   */
  _open(afterReady) {
    var opened = false;
    this._ws = new WebSocket(this.url);

    this._ws.onopen = () => {
      opened = true;
      this._reconnectAttempts = 0;
      this._emit('connected');

      // Re-subscribe to all channels after reconnect; a watch resumes after
      // the last message it delivered.
      for (var channel in this._subscriptions) {
        this._send(this._request(channel, this._subscriptions[channel]));
      }
    };

    this._ws.onclose = (event) => {
      if (event && event.code === CLOSE_SIGNED_OUT) {
        // The session or token it was opened with has ended: connecting
        // again would be refused; the page signs in again.
        this._intentionalClose = true;
        this._emit('signed_out', { code: event.code, reason: event.reason || '' });
      }
      this._emit('disconnected');
      if (this._intentionalClose) return;
      if (afterReady && !opened) {
        this._emit('error', new Error('PubSubWS: core is ready but refused the socket at ' + this.url));
        return;
      }
      this._reconnect();
    };

    this._ws.onerror = (err) => {
      this._emit('error', err);
    };

    this._ws.onmessage = (event) => {
      var msg;
      try {
        msg = JSON.parse(event.data);
      } catch (e) {
        return;
      }
      this._handleMessage(msg);
    };
  }

  /**
   * Disconnect from the server. Does not auto-reconnect.
   */
  disconnect() {
    this._intentionalClose = true;
    if (this._waiting) {
      this._waiting.abort();
      this._waiting = null;
    }
    if (this._ws) {
      this._ws.close();
      this._ws = null;
    }
  }

  // --- Pub/Sub operations ---

  /**
   * Subscribe to a channel. The callback is called for each new message.
   * On reconnect, messages are delivered from the last cursor position —
   * no messages are missed.
   *
   * @param {string} channel - Channel name to subscribe to.
   * @param {string} consumer - Consumer ID for cursor tracking.
   * @param {Function} callback - Called with each message: { seq, value, created_at }.
   */
  subscribe(channel, consumer, callback) {
    this._start(channel, { consumer: consumer, callback: callback });
  }

  /**
   * Watch a channel: the callback fires for each message published after
   * afterSeq, as the server's node applies it. A watch keeps no cursor and
   * asks the cluster for nothing. To miss nothing a later action publishes,
   * note the channel's last_seq (GET .../pubsub/{channel}) before the action
   * and watch after it. A reconnect resumes after the last message delivered.
   *
   * @param {string} channel - Channel name to watch.
   * @param {number} afterSeq - Deliver messages after this sequence number.
   * @param {Function} callback - Called with each message: { seq, value, channel }.
   */
  watch(channel, afterSeq, callback) {
    this._start(channel, { callback: callback, watch: true, after: afterSeq, fromLatest: false });
  }

  /**
   * watch from the channel's newest message when the watch starts: a page
   * showing live updates.
   *
   * @param {string} channel - Channel name to watch.
   * @param {Function} callback - Called with each message: { seq, value, channel }.
   */
  watchLatest(channel, callback) {
    this._start(channel, { callback: callback, watch: true, after: 0, fromLatest: true });
  }

  _start(channel, sub) {
    this._subscriptions[channel] = sub;
    if (this._isConnected()) {
      this._send(this._request(channel, sub));
    }
  }

  _request(channel, sub) {
    if (!sub.watch) {
      return { action: 'subscribe', channel: channel, consumer: sub.consumer, count: this.batchSize };
    }
    if (sub.fromLatest) {
      return { action: 'watch', channel: channel, from_latest: true, count: this.batchSize };
    }
    return { action: 'watch', channel: channel, seq: sub.after, count: this.batchSize };
  }

  /**
   * Unsubscribe from a channel.
   *
   * @param {string} channel - Channel name to unsubscribe from.
   */
  unsubscribe(channel) {
    delete this._subscriptions[channel];
    if (this._isConnected()) {
      this._send({ action: 'unsubscribe', channel: channel });
    }
  }

  /**
   * Publish a message to a channel.
   *
   * @param {string} channel - Channel to publish to.
   * @param {string} value - Message value (typically JSON string).
   * @param {Object} [opts] - Publish options.
   * @param {number} [opts.maxSize] - Bound channel by message count.
   * @param {number} [opts.maxAgeSeconds] - Auto-expire messages older than this.
   */
  publish(channel, value, opts) {
    var msg = { action: 'publish', channel: channel, value: value };
    if (opts) {
      if (opts.maxSize) msg.max_size = opts.maxSize;
      if (opts.maxAgeSeconds) msg.max_age_seconds = opts.maxAgeSeconds;
    }
    this._send(msg);
  }

  /**
   * Acknowledge a consumer group message.
   *
   * @param {string} channel - Channel name.
   * @param {string} group - Consumer group name.
   * @param {number} seq - Sequence number to acknowledge.
   */
  ack(channel, group, seq) {
    this._send({ action: 'ack', channel: channel, group: group, seq: seq });
  }

  // --- Event handling ---

  /**
   * Register an event listener.
   *
   * Events: 'connected', 'disconnected', 'error', 'message', 'published',
   *         'subscribed', 'unsubscribed', 'acked', and 'signed_out'
   *         ({code, reason}) when core closes the socket because the session
   *         or token it was opened with has ended (CLOSE_SIGNED_OUT): the
   *         client does not connect again.
   *
   * @param {string} event - Event name.
   * @param {Function} callback - Event handler.
   */
  on(event, callback) {
    if (!this._listeners[event]) {
      this._listeners[event] = [];
    }
    this._listeners[event].push(callback);
  }

  /**
   * Remove an event listener.
   *
   * @param {string} event - Event name.
   * @param {Function} callback - Handler to remove.
   */
  off(event, callback) {
    if (this._listeners[event]) {
      this._listeners[event] = this._listeners[event].filter(function(cb) {
        return cb !== callback;
      });
    }
  }

  // --- Internal ---

  _handleMessage(msg) {
    // The server's greeting is the socket opening, already emitted as
    // 'connected': a second one would run connect handlers twice.
    if (msg.type !== 'connected') this._emit(msg.type, msg);

    if (msg.type === 'subscribed' && msg.channel) {
      var started = this._subscriptions[msg.channel];
      if (started && started.watch && started.fromLatest) {
        started.after = msg.seq || 0;
        started.fromLatest = false;
      }
    }

    if (msg.type === 'message' && msg.channel) {
      var sub = this._subscriptions[msg.channel];
      if (sub && sub.watch) {
        // A resumed watch may resend what came before the drop.
        if ((msg.seq || 0) <= sub.after) return;
        sub.after = msg.seq || 0;
      }
      if (sub && sub.callback) {
        sub.callback({
          seq: msg.seq,
          value: msg.value,
          channel: msg.channel,
        });
      }
    }
  }

  _send(data) {
    if (this._isConnected()) {
      this._ws.send(JSON.stringify(data));
    }
  }

  _isConnected() {
    return this._ws && this._ws.readyState === WebSocket.OPEN;
  }

  _reconnect() {
    this._reconnectAttempts++;
    this._emit('reconnecting', { attempt: this._reconnectAttempts });
    var waiting = new AbortController();
    this._waiting = waiting;
    waitReady(this.url, waiting.signal).then(() => {
      if (waiting.signal.aborted) return;
      this._waiting = null;
      this._open(true);
    }, (err) => {
      if (!waiting.signal.aborted) this._emit('error', err);
    });
  }

  _emit(event, data) {
    if (this._listeners[event]) {
      this._listeners[event].forEach(function(cb) { cb(data); });
    }
  }
}

// Export for both CommonJS and browser global
if (typeof module !== 'undefined' && module.exports) {
  var data = require('./data.js');
  module.exports = { PubSubWS, CLOSE_SIGNED_OUT, socketUrl, DataClient: data.DataClient, APIError: data.APIError };
} else if (typeof window !== 'undefined') {
  window.PubSubWS = PubSubWS;
  window.PubSubWS.CLOSE_SIGNED_OUT = CLOSE_SIGNED_OUT;
}
