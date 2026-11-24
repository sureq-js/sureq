#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { isSureQError } from '@sureq/core';
import { migrate, printSql, status } from './migrations/runner.js';

const USAGE = `Usage: sureq-postgres <migrate|status|print> [options]

Commands:
  migrate   apply pending migrations (with --dry-run, print the SQL instead)
  status    show the current and latest version; exits 1 when anything is pending or a checksum differs
  print     print the SQL of every migration from version 0, with the bookkeeping inserts; needs no database

Options:
  --url <url>      connection string (default: $DATABASE_URL)
  --schema <name>  schema (default: sureq)
  --target <n>     stop at version n (default: the latest)
  --dry-run        migrate only: print the SQL and run nothing
  --help           show this text
`;

class UsageError extends Error {}

function list(values: readonly number[]): string {
  return values.length > 0 ? values.join(', ') : 'none';
}

function parseTarget(text: string | undefined): number | undefined {
  if (text === undefined) return undefined;
  if (!/^\d+$/.test(text)) throw new UsageError(`--target must be a non-negative integer, got ${JSON.stringify(text)}`);
  return Number(text);
}

async function main(argv: string[]): Promise<number> {
  let parsed;
  try {
    parsed = parseArgs({
      args: argv,
      allowPositionals: true,
      options: {
        url: { type: 'string' },
        schema: { type: 'string' },
        target: { type: 'string' },
        'dry-run': { type: 'boolean' },
        help: { type: 'boolean' },
      },
    });
  } catch (error) {
    process.stderr.write(`${(error as Error).message}\n\n${USAGE}`);
    return 2;
  }
  const { values, positionals } = parsed;
  if (values.help) {
    process.stdout.write(USAGE);
    return 0;
  }
  const command = positionals[0];
  if (positionals.length !== 1 || (command !== 'migrate' && command !== 'status' && command !== 'print')) {
    process.stderr.write(`${command === undefined ? 'Missing command' : `Unknown command: ${positionals.join(' ')}`}\n\n${USAGE}`);
    return 2;
  }
  const misplaced =
    values['dry-run'] && command !== 'migrate' ? '--dry-run' : values.target !== undefined && command === 'status' ? '--target' : undefined;
  if (misplaced !== undefined) {
    process.stderr.write(`${misplaced} does not apply to ${command}\n\n${USAGE}`);
    return 2;
  }
  let target: number | undefined;
  try {
    target = parseTarget(values.target);
  } catch (error) {
    process.stderr.write(`${(error as Error).message}\n\n${USAGE}`);
    return 2;
  }
  const common = {
    ...(values.schema === undefined ? {} : { schema: values.schema }),
    ...(target === undefined ? {} : { target }),
  };

  try {
    if (command === 'print') {
      process.stdout.write(`${printSql(common).join('\n\n')}\n`);
      return 0;
    }
    const connectionString = values.url ?? process.env['DATABASE_URL'];
    if (connectionString === undefined || connectionString === '') {
      process.stderr.write('A connection string is required: pass --url or set DATABASE_URL\n');
      return 1;
    }
    if (command === 'status') {
      const s = await status({ connectionString, ...(values.schema === undefined ? {} : { schema: values.schema }) });
      process.stdout.write(
        `current: ${s.current}\nlatest: ${s.latest}\npending: ${list(s.pending)}\nchecksums: ${s.checksumOk ? 'ok' : 'MISMATCH'}\n`,
      );
      return s.pending.length > 0 || !s.checksumOk ? 1 : 0;
    }
    const report = await migrate({ connectionString, ...common, dryRun: values['dry-run'] === true });
    if (report.sql) {
      process.stdout.write(`${report.sql.join('\n\n')}\n`);
      return 0;
    }
    process.stdout.write(`applied: ${list(report.applied)}\nskipped: ${list(report.skipped)}\ncurrent: ${report.current}\n`);
    return 0;
  } catch (error) {
    // Code and message only: no stack, and the driver's detail may quote SQL parameters.
    const code = isSureQError(error) ? error.code : 'ERROR';
    const message = isSureQError(error) ? error.message : 'The command failed';
    process.stderr.write(`${code}: ${message}\n`);
    return 1;
  }
}

// Set the exit code and let the event loop drain: every connection is already ended, so the process stops by itself.
process.exitCode = await main(process.argv.slice(2));
