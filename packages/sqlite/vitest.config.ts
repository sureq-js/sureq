import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

const src = (path: string) => fileURLToPath(new URL(path, import.meta.url));

export default defineConfig({
  resolve: {
    // all from source, so the store, the builder and the suite share one copy of core
    alias: {
      '@sureq/core': src('../core/src/index.ts'),
      '@sureq/store-builder': src('../store-builder/src/index.ts'),
      '@sureq/store-test': src('../store-test/src/index.ts'),
    },
  },
  test: { include: ['tests/**/*.test.ts'], exclude: ['tests/dist/**', '**/node_modules/**'], testTimeout: 30_000 },
});
