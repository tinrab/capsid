import type { CapsidEnv, Script } from "@capsidjs/script";

interface Env extends CapsidEnv {
  GREETING: string;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const whoami = await env.CAPSID.fetch("/v1/whoami");
    const { principal } = (await whoami.json()) as { principal: { kind: string; name: string } };
    return Response.json({
      message: `${env.GREETING}, ${url.searchParams.get("name") ?? "world"}!`,
      script: `${principal.kind}/${principal.name}`,
    });
  },
} satisfies Script<Env>;
