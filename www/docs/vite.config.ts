import path from 'node:path';

import tailwindcss from '@tailwindcss/vite';
import { tanstackStart } from '@tanstack/react-start/plugin/vite';
import react from '@vitejs/plugin-react';
import { fumadocsMdx } from 'fumadocs-mdx/vite';
import { defineConfig, searchForWorkspaceRoot } from 'vite';

// The logos live in the repository's `assets`, outside the workspace.
const ASSETS = path.resolve(import.meta.dirname, '../../assets');

export default defineConfig({
  server: {
    port: 3000,
    fs: {
      allow: [searchForWorkspaceRoot(process.cwd()), ASSETS],
    },
  },
  plugins: [
    fumadocsMdx(),
    tailwindcss(),
    tanstackStart({
      prerender: {
        enabled: true,
      },
    }),
    react(),
  ],
  resolve: {
    tsconfigPaths: true,
    alias: {
      tslib: 'tslib/tslib.es6.js',
    },
  },
});
