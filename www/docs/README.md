# Capsid docs

The Capsid documentation site, built with [Fumadocs](https://fumadocs.dev) on TanStack Start and served from a Cloudflare Worker at https://capsid.rabzelj.com.
It is the `@capsidjs/docs` package of the pnpm and Turborepo workspace at the repository's root.
Install from the root, then run the commands below from `www/docs`:

```sh
pnpm install
cd www/docs
pnpm dev
```

The site serves at `http://localhost:3000`, with the docs under `/docs`.
Pages are MDX files in `content/docs`, and each folder's `meta.json` sets the sidebar order.
`pnpm build` prerenders the pages into `dist`, following links, so a page that nothing links to is missing from the site.

## Writing pages

The site has four tabs, each a folder in `content/docs` with `"root": true` in its `meta.json`:

| Folder         | Kind of page                                                                                     |
| -------------- | ------------------------------------------------------------------------------------------------ |
| `(start)`      | Getting started, and a short concept page for each idea: what it is, when to use it, one example |
| `guides`       | One result each, with commands that work in order and the output to expect                       |
| `reference`    | Every field, default, range, and limit, in tables                                                |
| `architecture` | How a part works and why, from the code, naming crates but not functions or line numbers         |

[assets/DOCS_STYLE_GUIDE.md](../../assets/DOCS_STYLE_GUIDE.md) says how to write each kind of page, with an example of each.
`python3 scripts/check_docs.py`, from the repository's root, checks what a script can check of it, and the links between pages; with a path, it prints only the problems there.
`just lint` runs it.

## Logos and favicons

The logos come from the repository's `assets`, which pages import as `@assets/...`.
The site shows `logo-text-dark.svg` or `logo-text-light.svg` by the theme the reader picked, which is the system's until they switch it.
`pnpm favicons` writes `favicon.svg`, `favicon.ico`, and `apple-touch-icon.png` into `public` from `assets/logo-dark.svg`, and `assets/logo-text.svg`, the repository README's logo, from `assets/logo-text-dark.svg`; run it after the logo changes and commit the result.
The README picks `logo-text-light.svg` or `logo-text-dark.svg` by the system's color scheme, and falls back to `logo-text.svg`, which, like `favicon.svg`, takes its color from the scheme itself.

## Checking and formatting

`pnpm lint` runs Oxlint and `pnpm format` runs Oxfmt, configured in `.oxlintrc.json` and `.oxfmtrc.json`.
`pnpm format:check` and `pnpm typecheck` check without changing files.

## Deploying

`alchemy.run.ts` deploys the site with [Alchemy](https://alchemy.run) as a Worker that serves the prerendered pages as static assets and renders search and Open Graph images on request.
Log in to Cloudflare once with `pnpm alchemy login`, then, from the root:

```sh
pnpm plan:production
pnpm deploy:production
```

Alchemy keeps the stack's state in the Cloudflare account, so a deploy from another machine with the same login updates the same Worker.
