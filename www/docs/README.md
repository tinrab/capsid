# Capsid docs

The Capsid documentation site, built with [Fumadocs](https://fumadocs.dev) on TanStack Start and served from a Cloudflare Worker at https://capsid.rabzelj.com.
It is the `@capsid/docs` package of the pnpm and Turborepo workspace in `www`; run the commands below from `www`.

```sh
pnpm install
pnpm dev
```

The site serves at `http://localhost:3000`, with the docs under `/docs`.
Pages are MDX files in `content/docs`, and each folder's `meta.json` sets the sidebar order.
`pnpm build` prerenders the pages into `dist`.

`pnpm lint` runs Oxlint and `pnpm format` runs Oxfmt, configured in `.oxlintrc.json` and `.oxfmtrc.json`.
`pnpm format:check` and `pnpm typecheck` check without changing files.

## Deploying

`alchemy.run.ts` deploys the site with [Alchemy](https://alchemy.run) as a Worker that serves the prerendered pages as static assets and renders search and Open Graph images on request.
Log in to Cloudflare once with `pnpm alchemy login`, then:

```sh
pnpm plan:production
pnpm deploy:production
```

Alchemy keeps the stack's state in the Cloudflare account, so a deploy from another machine with the same login updates the same Worker.
