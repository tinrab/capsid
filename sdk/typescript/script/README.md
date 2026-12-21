# @capsidjs/script

The types of a [Capsid script](https://capsid.rabzelj.com/docs/reference/script)'s handlers, `env`, and `ctx`, for scripts written in TypeScript.
The package has only types, so a compiled script imports nothing of it.

```ts
import type { CapsidEnv, Script } from '@capsidjs/script';

interface Env extends CapsidEnv {
  GREETING: string;
}

export default {
  async fetch(request, env) {
    return new Response(`${env.GREETING}, ${new URL(request.url).pathname}`);
  },
} satisfies Script<Env>;
```
