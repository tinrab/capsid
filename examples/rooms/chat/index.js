// A chat room per key of the class `rooms`, reached through an edge route
// with `--durable rooms`, which takes the room from the first path segment:
//
//   GET  /ROOM?name=ana            with a WebSocket upgrade, joins the room
//   POST /ROOM/messages?name=ana   sends the body as a message
//   GET  /ROOM/history             lists the messages the room still keeps
//
// Each room keeps its messages in its own SQLite database. Its alarm deletes
// those older than KEEP_SECONDS. Every message first takes a token from the
// `limits` object of the API key that sent it.

export class Room {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.keepMs = Number(env.KEEP_SECONDS) * 1000;
    ctx.storage.sql(
      `CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        text TEXT NOT NULL,
        at INTEGER NOT NULL
      )`,
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    const name = url.searchParams.get('name') ?? 'anonymous';
    // The edge names the API key that let the request in, as `key=NAME`.
    const caller = request.headers.get('capsid-caller')?.replace(/^key=/, '') ?? 'public';

    if (request.headers.get('upgrade') === 'websocket') {
      const { response } = this.ctx.sockets.accept(request, {
        attachment: { name, caller },
      });
      this.#broadcast({ joined: name });
      return response;
    }
    if (request.method === 'GET' && url.pathname.endsWith('/history')) {
      return Response.json(this.history());
    }
    if (request.method === 'POST' && url.pathname.endsWith('/messages')) {
      const posted = await this.#post(name, caller, (await request.text()).trim());
      return Response.json(posted, { status: posted.error ? 429 : 200 });
    }
    return new Response('not found\n', { status: 404 });
  }

  async socketMessage(socket, data) {
    const { name, caller } = socket.attachment;
    const posted = await this.#post(name, caller, String(data).trim());
    if (posted.error) socket.send(JSON.stringify(posted));
  }

  socketClose(socket) {
    this.#broadcast({ left: socket.attachment.name });
  }

  // Callers reach this by name, as `env.ROOMS.get(room).history()` or
  // `capsidpy.Durable("rooms", room).history.remote()` from Python.
  history() {
    return this.ctx.storage.sql('SELECT id, name, text, at FROM messages ORDER BY id');
  }

  async alarm() {
    this.ctx.storage.sql('DELETE FROM messages WHERE at < ?', Date.now() - this.keepMs);
    const [oldest] = this.ctx.storage.sql('SELECT min(at) AS at FROM messages');
    if (oldest.at !== null) this.ctx.alarm.set(oldest.at + this.keepMs);
  }

  async #post(name, caller, text) {
    const limit = await this.env.LIMITS.get(caller).take();
    if (!limit.allowed) return { error: 'too many messages', retry_ms: limit.retryMs };

    const at = Date.now();
    const [{ id }] = this.ctx.storage.sql(
      'INSERT INTO messages (name, text, at) VALUES (?, ?, ?) RETURNING id',
      name,
      text,
      at,
    );
    if (this.ctx.alarm.get() === null) this.ctx.alarm.set(at + this.keepMs);
    const message = { id, name, text, at };
    this.#broadcast(message);
    return message;
  }

  #broadcast(message) {
    const text = JSON.stringify(message);
    for (const socket of this.ctx.sockets.list()) socket.send(text);
  }
}

// A token bucket per API key: MESSAGES_PER_MINUTE tokens, refilled evenly
// over a minute.
export class RateLimit {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.perMinute = Number(env.MESSAGES_PER_MINUTE);
  }

  take() {
    const now = Date.now();
    const bucket = this.ctx.storage.get('bucket') ?? { tokens: this.perMinute, at: now };
    const refilled = ((now - bucket.at) * this.perMinute) / 60_000;
    const tokens = Math.min(this.perMinute, bucket.tokens + refilled);
    if (tokens < 1) {
      return { allowed: false, retryMs: Math.ceil(((1 - tokens) * 60_000) / this.perMinute) };
    }
    this.ctx.storage.put('bucket', { tokens: tokens - 1, at: now });
    return { allowed: true };
  }
}
