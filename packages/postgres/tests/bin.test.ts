import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

const BIN = fileURLToPath(new URL('../dist/bin.js', import.meta.url));

let url: string;
const made: string[] = [];

interface Run {
  code: number | null;
  stdout: string;
  stderr: string;
}

function run(args: string[], env: Record<string, string | undefined> = {}): Promise<Run> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [BIN, ...args], {
      env: { ...process.env, DATABASE_URL: undefined, ...env },
    });
    let stdout = '';
    let stderr = '';
    const killer = setTimeout(() => child.kill('SIGKILL'), 20_000);
    child.stdout.on('data', (d) => (stdout += d));
    child.stderr.on('data', (d) => (stderr += d));
    child.on('error', reject);
    child.on('close', (code) => {
      clearTimeout(killer);
      resolve({ code, stdout, stderr });
    });
  });
}

function schemaName(): string {
  const name = freshSchema('bin');
  made.push(name);
  return name;
}

async function schemaExists(schema: string): Promise<boolean> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    const r = await client.query(`SELECT 1 FROM information_schema.schemata WHERE schema_name = $1`, [schema]);
    return r.rowCount === 1;
  } finally {
    await client.end();
  }
}

beforeAll(async () => {
  url = await pgUrl();
});

afterAll(async () => {
  for (const s of made) await dropSchema(url, s);
});

describe('bin', () => {
  it('bin: migrate brings a fresh schema to the latest version', async () => {
    const schema = schemaName();
    const first = await run(['migrate', '--url', url, '--schema', schema]);
    expect(first.code).toBe(0);
    expect(first.stdout).toMatch(/applied/i);
    expect(first.stdout).toMatch(/current/i);
    const again = await run(['migrate', '--url', url, '--schema', schema]);
    expect(again.code).toBe(0);
    expect(again.stdout).toMatch(/applied: none/i);
  });

  it('bin: status exits 1 while migrations are pending and 0 after', async () => {
    const schema = schemaName();
    const before = await run(['status', '--url', url, '--schema', schema]);
    expect(before.code).toBe(1);
    expect(before.stdout).toMatch(/pending/i);
    expect((await run(['migrate', '--url', url, '--schema', schema])).code).toBe(0);
    const after = await run(['status', '--url', url, '--schema', schema]);
    expect(after.code).toBe(0);
    expect(after.stdout).toMatch(/checksums?: ok/i);
  });

  it('bin: print emits SQL and changes nothing', async () => {
    const schema = schemaName();
    const out = await run(['print', '--schema', schema, '--url', url]);
    expect(out.code).toBe(0);
    expect(out.stdout).toContain('CREATE TABLE');
    expect(out.stdout).toContain('sureq_migrations');
    expect(out.stdout).toContain('INSERT INTO');
    expect(await schemaExists(schema)).toBe(false);
  });

  it('bin: print needs no database', async () => {
    const out = await run(['print', '--target', '1']);
    expect(out.code).toBe(0);
    expect(out.stdout).toContain('INSERT INTO');
  });

  it('bin: an unknown command prints usage and exits 2', async () => {
    const r = await run(['frobnicate']);
    expect(r.code).toBe(2);
    expect(r.stderr).toMatch(/usage/i);
    const flag = await run(['status', '--nope']);
    expect(flag.code).toBe(2);
    expect(flag.stderr).toMatch(/usage/i);
  });

  it('bin: a missing url prints an error and exits 1', async () => {
    const r = await run(['migrate']);
    expect(r.code).toBe(1);
    expect(r.stderr).toMatch(/url/i);
    expect(r.stderr).not.toMatch(/\n\s+at /);
  });

  it('bin: an unreachable database prints code and message without a stack', async () => {
    const r = await run(['status', '--url', 'postgres://127.0.0.1:1/nope']);
    expect(r.code).toBe(1);
    expect(r.stderr).not.toMatch(/\n\s+at /);
  });

  it('bin: flags a command does not take are usage errors', async () => {
    for (const args of [['status', '--dry-run'], ['print', '--dry-run'], ['status', '--target', '1']]) {
      const r = await run(args);
      expect(r.code, args.join(' ')).toBe(2);
      expect(r.stderr).toMatch(/usage/i);
    }
  });

  it('bin: print equals a connected migrate --dry-run on a fresh schema', async () => {
    const schema = schemaName();
    for (const extra of [[], ['--target', '1']]) {
      const printed = await run(['print', '--schema', schema, ...extra]);
      const dry = await run(['migrate', '--dry-run', '--schema', schema, '--url', url, ...extra]);
      expect(printed.code).toBe(0);
      expect(dry.code).toBe(0);
      expect(printed.stdout).toBe(dry.stdout);
    }
    expect(await schemaExists(schema)).toBe(false);
  });

  it('bin: the process exits promptly on success and on connection errors', async () => {
    const schema = schemaName();
    for (const args of [
      ['status', '--url', url, '--schema', schema],
      ['status', '--url', 'postgres://127.0.0.1:1/nope'],
      ['migrate', '--url', 'postgres://127.0.0.1:1/nope'],
    ]) {
      const started = Date.now();
      const r = await run(args);
      expect(r.code, args.join(' ')).toBe(1);
      expect(Date.now() - started).toBeLessThan(5_000);
    }
  });
});
