import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

const src = (path: string) => fileURLToPath(new URL(path, import.meta.url));

export default defineConfig({
  resolve: {
    alias: {
      '@sureq/core': src('../core/src/index.ts'),
      '@sureq/store-test': src('../store-test/src/index.ts'),
    },
  },
  // globals: the conformance suite finds the runner through them. Its raised timeouts are set in its own file.
  test: {
    include: ['tests/**/*.test.ts'],
    exclude: ['tests/dist/**', '**/node_modules/**'],
    globals: true,
    coverage: { provider: 'v8', include: ['src/**'], thresholds: { lines: 90, functions: 90, branches: 90, statements: 90 } },
  },
});
