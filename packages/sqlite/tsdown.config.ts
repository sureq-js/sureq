import { defineConfig } from 'tsdown';

// One entry, ESM + CJS with declarations. The store builder is a dev dependency, so its code is bundled into dist and a
// user installs only this package and the driver.
export default defineConfig({
  entry: ['src/index.ts'],
  tsconfig: 'tsconfig.build.json',
  format: ['esm', 'cjs'],
  platform: 'node',
  target: 'node22',
  // "type": "module" package: ESM → .js/.d.ts, CJS → .cjs/.d.cts, matching the exports map.
  fixedExtension: false,
  dts: true,
  sourcemap: true,
  clean: true,
});
