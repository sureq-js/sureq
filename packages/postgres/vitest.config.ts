import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

export default defineConfig({
  resolve: {
    alias: {
      '@sureq/core': fileURLToPath(new URL('../core/src/index.ts', import.meta.url)),
      // the suite from source, so it and the store share one copy of core
      '@sureq/store-builder': fileURLToPath(new URL('../store-builder/src/index.ts', import.meta.url)),
      '@sureq/store-test': fileURLToPath(new URL('../store-test/src/index.ts', import.meta.url)),
    },
  },
  test: {
    include: ['tests/**/*.test.ts'],
    globalSetup: ['tests/setup/postgres.ts'],
    exclude: ['tests/dist/**', '**/node_modules/**'],
    testTimeout: 30_000,
    hookTimeout: 120_000,
  },
});
