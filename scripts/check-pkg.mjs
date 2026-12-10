// Package-shape checks: publint, then "are the types wrong" on the packed tarball, then the
// tarball's file list. Exits non-zero on any problem.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const ALLOWED = new Set(['package.json', 'README.md', 'LICENSE', 'CHANGELOG.md']);

/**
 * The problems with a tarball's file list: a file outside `dist/` and the allowed top-level
 * files, a missing package.json, README.md or LICENSE, or a `bin` target that is not packed.
 */
export function packProblems(paths, pkg) {
  const problems = paths.filter((p) => !ALLOWED.has(p) && !p.startsWith('dist/')).map((p) => `unexpected file in tarball: ${p}`);
  for (const p of ['package.json', 'README.md', 'LICENSE']) if (!paths.includes(p)) problems.push(`missing from tarball: ${p}`);
  const bins = typeof pkg.bin === 'string' ? [pkg.bin] : Object.values(pkg.bin ?? {});
  for (const b of bins) {
    const p = b.replace(/^\.\//, '');
    if (!paths.includes(p)) problems.push(`bin not in tarball: ${p}`);
  }
  return problems;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const bin = (name) => new URL(`../node_modules/.bin/${name}`, import.meta.url).pathname;
  const run = (cmd, args) => execFileSync(cmd, args, { stdio: 'inherit' });

  run(bin('publint'), ['--strict']);
  run(bin('attw'), ['--pack', '.', '--profile', 'node16']);

  const [report] = JSON.parse(execFileSync('npm', ['pack', '--dry-run', '--json'], { encoding: 'utf8' }));
  const pkg = JSON.parse(readFileSync('package.json', 'utf8'));
  const problems = packProblems(report.files.map((f) => f.path), pkg);
  if (problems.length > 0) {
    for (const p of problems) console.error(`${pkg.name}: ${p}`);
    process.exit(1);
  }
}
