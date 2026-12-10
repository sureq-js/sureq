import { readFileSync, readdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { buildMigrations, type Migration } from '../../src/migrations/files.js';

/** A fixture migration set from tests/fixtures/migrations/<name>. */
export function fixtureSet(name: string): readonly Migration[] {
  const dir = fileURLToPath(new URL(`../fixtures/migrations/${name}/`, import.meta.url));
  const files = readdirSync(dir)
    .filter((f) => f.endsWith('.sql'))
    .map((fileName) => ({ fileName, text: readFileSync(dir + fileName, 'utf8') }));
  return buildMigrations(files);
}
