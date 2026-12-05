# Capsid docs

The Capsid documentation site, built with [Fumadocs](https://fumadocs.dev) on TanStack Start.

```sh
pnpm install
pnpm dev
```

The site serves at `http://localhost:3000`, with the docs under `/docs`.
Pages are MDX files in `content/docs`, and each folder's `meta.json` sets the sidebar order.
`pnpm build` prerenders the site into `.output`.

`pnpm lint` runs Oxlint and `pnpm format` runs Oxfmt, configured in `.oxlintrc.json` and `.oxfmtrc.json`.
`pnpm format:check` and `pnpm types:check` check without changing files.
