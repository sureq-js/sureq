import { defineConfig } from 'tsdown';

const shared = {
  tsconfig: 'tsconfig.build.json',
  platform: 'node',
  target: 'node22',
  // "type": "module" package: ESM → .js/.d.ts, CJS → .cjs/.d.cts, matching the exports map.
  fixedExtension: false,
  sourcemap: true,
} as const;

// The library: ESM + CJS with declarations. The bin: ESM only, with the shebang from its source.
export default defineConfig([
  { ...shared, entry: ['src/index.ts'], format: ['esm', 'cjs'], dts: true, clean: true },
  { ...shared, entry: ['src/bin.ts'], format: ['esm'], dts: false, clean: false },
]);
