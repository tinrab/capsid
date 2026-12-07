import { render } from "./render.js";
import languages from "./languages.json";

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/upstream") {
      const target = url.searchParams.get("url");
      if (!target) return new Response("pass ?url=\n", { status: 400 });
      const response = await fetch(target);
      return new Response(`${target} answered ${response.status}\n`);
    }

    const name = url.searchParams.get("name") ?? "world";
    const language = url.searchParams.get("lang") ?? "en";
    const greeting = languages[language] ?? env.GREETING;
    ctx.waitUntil(Promise.resolve().then(() => console.log("greeted", name, "in", language)));
    return render(greeting, name);
  },

  async scheduled(event) {
    console.log("cron", event.cron, "for", new Date(event.scheduledTime).toISOString());
  },
};
