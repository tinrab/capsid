const event = (name, value) => `event: ${name}\ndata: ${JSON.stringify(value)}\n\n`;

// Turns the pieces of an answer into server-sent events, and passes the whole
// answer to `keep` after the last one.
const events = (id, keep) => {
  let answer = '';
  return new TransformStream({
    start(controller) {
      controller.enqueue(event('start', { id }));
    },
    transform(text, controller) {
      answer += text;
      controller.enqueue(event('text', text));
    },
    flush(controller) {
      controller.enqueue(event('end', { id }));
      keep(answer);
    },
  });
};

export default {
  async fetch(request, env, ctx) {
    if (request.method === 'GET') {
      const kept = await env.ANSWERS.get(new URL(request.url).pathname.slice(1) || 'none');
      if (kept === null) return new Response('no such answer\n', { status: 404 });
      return new Response(kept.body, { headers: { 'content-type': 'text/plain; charset=utf-8' } });
    }

    const { question } = await request.json();
    if (typeof question !== 'string') {
      return new Response('send a question\n', { status: 400 });
    }
    const id = crypto.randomUUID();
    const keep = (answer) => ctx.waitUntil(env.ANSWERS.put(id, answer));
    // The stream is cancelled when the client leaves, which cancels the call.
    const answer = env.CHAT.method('tell')
      .stream(question)
      .pipeThrough(events(id, keep))
      .pipeThrough(new TextEncoderStream());
    return new Response(answer, {
      headers: { 'content-type': 'text/event-stream', 'cache-control': 'no-store' },
    });
  },
};
