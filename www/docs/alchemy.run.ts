import * as Cloudflare from '@alchemy.run/cloudflare';
import * as Alchemy from 'alchemy';
import * as Effect from 'effect/Effect';

const DOMAIN = 'capsid.rabzelj.com';

export default Alchemy.Stack(
  'CapsidDocs',
  {
    providers: Cloudflare.providers(),
    state: Cloudflare.state(),
  },
  Effect.gen(function* () {
    const stage = yield* Alchemy.Stage;
    if (stage !== 'production') {
      return yield* Effect.die(
        new Error(`unsupported stage ${stage}; the docs deploy only to production`),
      );
    }

    const docs = yield* Cloudflare.Website.Vite('Docs', {
      domain: DOMAIN,
      workersDev: false,
      // Prerendered pages are stored as `page/index.html`; serve them at the
      // `page` URLs the site links to instead of redirecting to `page/`.
      assets: { htmlHandling: 'drop-trailing-slash' },
      compatibility: {
        date: '2026-12-01',
        flags: ['nodejs_compat'],
      },
    });
    return { url: docs.url };
  }),
);
