/**
 * Localitas DurablePubSub — Browser WebSocket client.
 *
 * Provides real-time pub/sub with automatic reconnection, cursor-based
 * message delivery (no missed messages), and consumer group support.
 *
 * Connect to any node: cache operations go through Raft from any node. The
 * client auto-reconnects on disconnect, resuming from its last cursor
 * position.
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

class PubSubWS {
  /**
   * Create a new DurablePubSub client.
   *
   * @param {Object} opts - Connection options.
   * @param {string} [opts.cache] - Cache to connect to, on the page's own origin.
   * @param {string} [opts.url] - WebSocket URL instead (ws://host/apps/cache/ws/{cache}), outside a page.
   * @param {number} [opts.reconnectInterval=2000] - Milliseconds between reconnect attempts.
   * @param {number} [opts.maxReconnectInterval=30000] - Maximum reconnect interval (exponential backoff cap).
   * @param {number} [opts.batchSize=50] - Default number of messages to fetch per read.
   */
  constructor(opts) {
    if (opts.token !== undefined) {
      throw new Error('PubSubWS: no token option; core authenticates the socket by the session cookie in a browser, or an Authorization: Bearer header on the handshake elsewhere');
    }
    this.url = socketUrl(opts);
    this.reconnectInterval = opts.reconnectInterval || 2000;
    this.maxReconnectInterval = opts.maxReconnectInterval || 30000;
    this.batchSize = opts.batchSize || 50;

    this._ws = null;
    this._subscriptions = {};  // channel -> { consumer, callback }
    this._listeners = {};      // event -> [callbacks]
    this._reconnectAttempts = 0;
    this._intentionalClose = false;

    this.connect();
  }

  // --- Connection management ---

  /**
   * Connect to the WebSocket server. Called automatically on construction.
   */
  connect() {
    this._ws = new WebSocket(this.url);

    this._ws.onopen = () => {
      this._reconnectAttempts = 0;
      this._emit('connected');

      // Re-subscribe to all channels after reconnect; a watch resumes after
      // the last message it delivered.
      for (var channel in this._subscriptions) {
        this._send(this._request(channel, this._subscriptions[channel]));
      }
    };

    this._ws.onclose = () => {
      this._emit('disconnected');
      if (!this._intentionalClose) {
        this._reconnect();
      }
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
   *         'subscribed', 'unsubscribed', 'acked'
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
    var delay = Math.min(
      this.reconnectInterval * Math.pow(1.5, this._reconnectAttempts - 1),
      this.maxReconnectInterval
    );
    if (delay >= this.maxReconnectInterval) {
      this._reconnectAttempts = 0;
    }
    this._emit('reconnecting', { attempt: this._reconnectAttempts, delay: delay });
    setTimeout(() => this.connect(), delay);
  }

  _emit(event, data) {
    if (this._listeners[event]) {
      this._listeners[event].forEach(function(cb) { cb(data); });
    }
  }
}

// Export for both CommonJS and browser global
if (typeof module !== 'undefined' && module.exports) {
  module.exports = { PubSubWS, socketUrl };
} else if (typeof window !== 'undefined') {
  window.PubSubWS = PubSubWS;
}
