import { defineConfig } from 'vitest/config';

// Runs the built-package tests; fails if none are found. No database: nothing here connects.
export default defineConfig({ test: { include: ['tests/dist/**/*.test.ts'] } });
